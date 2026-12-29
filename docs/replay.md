# 离线回放一次运行

先用 [README 的离线示例](../README.md#首次运行一个离线示例)生成回放，或使用已有运行目录。目录至少包含 `manifest.json` 和 `events.jsonl`。在仓库根目录设置 `RUN` 指向该目录，使用新的输出路径。

```sh
: "${RUN:?请先设置已有运行目录 RUN}"
out=$(mktemp -d)
uv run --locked --no-dev python -m agent_scheduler.measurement replay "$RUN" "$out/replay"
echo "$out/replay"
```

也可调用 [replay.export_run(input_dir, output_dir)](../src/agent_scheduler/measurement/replay.py)。导出器只读取以换行符结尾的完整事件。最后一行被截断时会记录缺口，完整行格式损坏则报错。

## 先查记录是否完整

打开 `summary.json`，先看 `coverage_gaps`、运行状态和验证结果。摘要包含清单依赖、就绪证据、等待、唤醒、账本变化、控制和样本。按事件 ID 查原日志，投影行还保留文件与行号。

没有配对唤醒的等待，持续时间为 `null`。没有释放事件的预留继续占账。客户端结束、后端实际结束、终态确认和事后核销分别记录。实际结束时刻未知就保持为空。

## 在 Perfetto 中读时间轴

将 `trace.json` 导入 Perfetto。建议从 [T4 的汇总请求](tutorials/walkthrough-t4.md)开始，沿依赖向前找最晚确认的分支。

| 轨道或标记 | 如何解读 |
|---|---|
| 任务与调用区间 | 任务从到达到记录的任务结束。调用从 `sent` 到客户端 `end`，包括客户端超时 |
| 依赖与等待 | 连线从成功父尝试指向子调用就绪。等待条由配对的 `wait` 和 `wake` 组成，另有连线标明唤醒来源 |
| 事件标记 | 选择标记可查事件 ID 和载荷。引擎追踪标记位于读取摘要的采集结束时刻，可附请求身份和原始文件 |
| 计数器 | GPU 槽位来自调度预留，CPU 观测来自 cgroup。引擎运行数、等待数与 KV 使用率是采样读数，可能漏掉整个短请求 |

时间轴只画所选单调时钟域内的时刻，其他时钟域的记录仍在摘要中。OTLP 的排队、预填充和解码数据给出期间耗时，无法据此画出精确的引擎阶段起点。导出成功和 Perfetto 界面验收分别记录在[项目进度](roadmap.md)。
