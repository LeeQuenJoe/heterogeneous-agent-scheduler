# 跟着 T4 读懂一次任务

一份文档先交给 CPU 解析，再由 GPU 分段处理，最后发出一条汇总请求。假设并发上限已经调到 3，为什么四段内容仍可能逐一处理？我们可以先在本地把这笔资源账算清楚。

本例使用 `templates` 命令的默认清单。第一步只生成声明，后面的实机记录需要另行取得。模板预先给定提示词，分支输出不会写入汇总请求。它能检验依赖与资源约束，无法评估摘要质量。

## 1. 在本地生成清单

在仓库根目录使用 [Python 3.12 和 uv](../development.md)。下面的命令不会启动 vLLM，也不会创建 CPU 工具进程。

```sh
uv run --locked --no-dev python - <<'PY'
from agent_scheduler.measurement.template_collection import four_tasks
from agent_scheduler.measurement.owned_gpu_smoke import kv_reservation

task = next(t for t in four_tasks() if t["template"] == "T4")
print(task["task_id"], task["seed"])
for row in task["calls"]:
    need = "-"
    if row["kind"] == "gpu":
        need = kv_reservation(row["input_tokens"], row["output_tokens"], 16)
    print(row["call_id"], row["kind"], ",".join(row["deps"]) or "-", need)
PY
```

第一行是任务编号和种子。后面四列依次为调用编号、执行目标、必须先成功的父调用、预留的 KV token 数。短横线表示该列不适用。

```text
t3 20261206
t3.0 cpu - -
t3.1 gpu t3.0 1472
t3.2 gpu t3.0 1472
t3.3 gpu t3.0 1472
t3.4 gpu t3.0 1472
t3.5 gpu t3.1,t3.2,t3.3,t3.4 880
```

`T4` 是模板类型，`t3` 是本批从零编号的第四个任务。[模板生成器](../../src/agent_scheduler/measurement/templates.py)根据种子选出 2–4 个分支。本次有 4 个。另一个[混合负载协议](../complex-templates-protocol.md)使用不同种子和输入长度，不能套用本例的数值。

## 2. 沿着依赖找到第一个等待点

[静态运行器](../../src/agent_scheduler/measurement/template_collection.py)先让 `t3.0` 等待 CPU 串行槽位。工具完成解析并成功返回后，四个分支才可以分别申请 GPU 资源。它们可以同时就绪，实际放行顺序还受同批其他任务影响。

对 `t3.5` 而言，四个分支都必须成功。查看 [T4 时序图](../architecture.md#t4-调用时序)时，图中的一个 GPU 分支对应这里的 `t3.1` 至 `t3.4` 中的任意一个。如果某个分支超时且后端终态未知，当前模板停止继续放行，保留那次预留，汇总不会启动。

## 3. 算一算为什么有空槽仍会等待

KV 缓存保存推理过程中需要复用的键和值。调度器按输入和输出上限预留预算，再向上取整到整块。这里每块容纳 16 个 token。

| 调用 | 输入 | 输出上限 | 最坏需求 | 按块预留 |
|---|---:|---:|---:|---:|
| 每个分支 | 1,433 | 32 | 1,465 | 92 × 16 = 1,472 |
| 汇总 | 819 | 48 | 867 | 55 × 16 = 880 |

默认模板运行的调度预算为 2,048 个 token，在途上限默认为 1。现在只把上限假设为 3。即使没有其他任务，第一个分支获准后也只剩 576 个 token，装不下第二个分支。因此这四个分支无法同时持有两份预留。实际 GPU 内核并行度和引擎 KV 使用率都不能从这笔账推算。

## 4. 有运行目录时，核对原始事件

使用同一份默认声明、开启采集的 `templates` 运行目录。用实际路径设置 `RUN`，确认其中有 `manifest.json` 和 `events.jsonl`。如果只有 [README 的单调用模拟](../../README.md#首次运行一个离线示例)，可以练习下面的导出命令，但不会看到 `t3`。

```sh
: "${RUN:?请先设置已有运行目录 RUN}"
out=$(mktemp -d)
uv run --locked --no-dev python -m agent_scheduler.measurement validate "$RUN" &&
uv run --locked --no-dev python -m agent_scheduler.measurement project "$RUN" "$out/tables" &&
uv run --locked --no-dev python -m agent_scheduler.measurement replay "$RUN" "$out/replay" &&
echo "$out"
```

先检查验证报告的 `status`、`scope` 和 `not_checked`，再按下表从七表回到原始事件。始终限定同一个 `run_id`，定位单次尝试时同时核对 `call_id` 和 `attempt_id`。

| 问题 | 从哪些表查 | 如何核对 |
|---|---|---|
| 取对了任务吗 | `runs`、`tasks` | 对照清单、部署、模板和种子 |
| 汇总为何还没开始 | `edges`、`calls` | 查 `to_call=t3.5` 的四条父边，逐个核对成功证据 |
| 等的是依赖还是资源 | `events` | `parent_success_confirmation` 表示等待父调用，`gpu_capacity` 表示等待 GPU 准入。按 `wait_event_id` 配对唤醒，检查触发事件 |
| 放行时还有多少预算 | `events`、`controls` | 结合生效版本、`reserve.payload.ledger_before` 和本次 `resources`。当前需求尚未计入这份快照 |
| 引擎当时报告了什么 | `samples`、`events` | 从 `admitted` 的 `admission_snapshot.engine.sample_event_id` 回查样本，核对实例、采集时间和年龄 |

`gpu_capacity` 这一项本身不能区分队首顺序、槽位和 KV 限制。要解释整段等待，按事件顺序核对能够还原的排队、预留和控制变化。只看获准时刻的快照可能错过之前的瓶颈。假如缺少可确定队列顺序的证据，就把具体原因留为未知。

## 5. 把等待放回时间轴

用 Perfetto 打开 `$out/replay/trace.json`，从汇总向前追四条依赖，再用 `summary.json` 中的事件编号查原始日志。若四个分支都等了同一个解析任务，把四段重叠的等待相加会高估整条任务的耗时。

想验证记录能否解释一次真实等待，请继续读[回放说明](../replay.md)。想比较另一种放行顺序，需要在[离线模拟设计](../architecture.md#离线研究)中重新计算资源竞争，原始回放只展示已发生的执行。
