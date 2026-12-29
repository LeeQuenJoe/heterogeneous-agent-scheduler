# 运行记录基础设施

文档工作流分为单篇 langgraph_document_v1 和多篇 langgraph_document_batch_v1，分别验证。实验编排层先用 T1–T4 静态模板验证硬件层和记录链路。运行前固定依赖，定时器模拟 IO。静态模板中的模型输出不会驱动下一步。正式采集条件见[数据集与评估草案](research/dataset-evaluation.md)。

## 包与命令

src/agent_scheduler/measurement 提供可安装的采集、模拟、主机采样和离线验收模块。原有 agent-scheduler --config 配置校验入口继续保留。

在仓库根目录使用现有开发环境运行：

```sh
.venv/bin/python -m agent_scheduler.measurement simulate runs/normal-new
.venv/bin/python -m agent_scheduler.measurement simulate runs/unknown-new --unknown
.venv/bin/python -m agent_scheduler.measurement probe runs/host-new --count 10 --interval 0.2
.venv/bin/python -m agent_scheduler.measurement validate runs/host-new
```

每次采集使用新的输出目录。simulate 产生模拟后端记录；probe 在 Linux 读取真实主机 CPU 累计计数和内存。probe 尚未采集 GPU 引擎指标或 CPU 工具池 cgroup 指标。

## 模块职责

collector 保存事件对象快照，分配序号并送入有界队列，由单写入协程写入 JSONL。队列满和写入失败会向调用者传播；flush 回执只确认操作系统写出范围。文件序列化、批量写入、flush 和可选 fsync 由工作线程执行，单写入协程按顺序等待完成。flushed_seq 在实际完成后更新。队列与批次各自有界；对象快照仍在 emit 内完成。入队回执、flush 回执和启用 fsync 后的保证分别保留。

contracts 按随包分发的 JSON Schema 检查事件公共字段和样本，并检查同一时钟域内的时间关系。validate_events 重放调用终态和预留收支；validate_run 将该检查与运行清单、事件契约、采样完整性合并。passed_checks 的范围以报告 scope 为准，not_checked 保留未实现的验收项目。

simulate 验证正常与未知终态流程。未知终态保留预留，reconcile 提供新证据后才释放，同次尝试只记录一次客户端 end。resource_probe 在工作线程中读取 /proc，记录采集起止时间、指标有效性和错误；未知指标保存 null。

## 运行器与适配器

cpu_runtime 使用独立的用户 systemd 服务执行有界 CPU 工作，验证 cgroup 成员、半核配额和 128 MiB 内存限额，并记录冻结、恢复与取消确认。joint_runner 通过同一个采集器记录预先声明的 CPU→GPU 依赖链，等待 CPU 成功 end 后才唤醒 GPU。共享预留账本在未知终态时保留未决项。

owned_gpu_metrics 读取设备和引擎样本；GPU 准入快照引用已收到的样本，并保存采集时间和观测年龄。owned_gpu_trace 保存原始 OTLP 数据并按 trace ID 与父 span 关联请求。queue、prefill 和 decode 是引擎阶段经过时间，实际后端结束时间无法从 HTTP 回复推得，因此保留 null。

projection 将原始清单与事件投影为七表，附带来源和缺失原因，并用 tables-v1.schema.json 验证。原始事件继续保存。validate_run 只验证已记录的信息，缺失的运行器观测和后端实现正确性不由离线校验器证明。T1–T4 的实机功能覆盖见下节；完整负载扫描尚待开展。

原始运行产物放在已忽略的 runs/ 或 artifacts/，机器配置放 configs/local/。部署或负载变更后，应建立匹配条件的独跑基准。

## 集成验收命令

```sh
.venv/bin/python -m agent_scheduler.measurement cpu-smoke runs/cpu-new --mode freeze
.venv/bin/python -m agent_scheduler.measurement project runs/joint-new artifacts/joint-tables-new
.venv/bin/python -m agent_scheduler.measurement collector-overhead runs/overhead-new
```

joint-smoke 使用与 gpu-smoke 相同的身份、模型和工具链参数；增加 --request-tracing 可接收请求追踪。可通过 VLLM_USE_FLASHINFER_SAMPLER=0 选择已安装的原生采样实现；该设置进入部署配置指纹。每次运行都保存独立证据。

## 样本来源与追踪关联

默认的 `legacy` 模式启用采集时，运行器先读取一次引擎指标，再启动后台循环。每轮等待 200 ms 后刷新 CPU 观测并读取引擎指标。GPU 准入通过 `visible_engine` 取得当时已发布的样本。相邻请求可能引用同一条样本，短请求也可能完全落在两次采样之间。详见[四层采样设计](architecture.md#采样与资源观测)和[单请求运行证据](owned-gpu-smoke.md#采样与清理证据)。

样本序列在各采样来源内计数，因此 samples 的键为 run_id、scope、pool_id、instance_id、collection_seq。scope 区分设备、引擎和请求阶段计时，避免独立采样器从 1 开始编号时发生冲突。投影同时保留 task_id、call_id、attempt_id 与可空的 trace_id、request_id、raw_file、timing_semantics。旧记录没有这些字段时，投影填 null 并写入缺失原因。

请求追踪在运行结束前以 engine_request_timing 样本保存。其 collect_start_ns/collect_end_ns 是本地读取追踪摘要的时间；source_observed_ns 为 null。三段引擎耗时保留秒单位，不能替代单调时钟上的绝对阶段边界。该样本在请求完成后才可见，离线决策校验要求引用样本的接收时间不晚于决策发生时间，禁止把结束后的追踪用于准入快照。


## T1–T4 实机执行与回放

templates.py 生成静态清单，template_collection.py 等待所有父调用确认成功。T4 分支可同时就绪。InflightControl 检查在途上限和最坏情况 KV 预算，默认一个在途请求。运行时限制以本次配置及生效事件为准。

CPU 工具在独立 systemd 服务的 cgroup 内运行。模板实验使用一核配额和 128 MiB 内存上限；compile_test 编译 C 程序并执行三个断言，parse 解析 1,500 页并核对 36,000 次匹配。cpu_runtime 原有冒烟测试的默认配额仍为半核。采集器所在父进程不进入工具 cgroup，因此工具 cpu.stat 不包含采集器自身消耗。宿主机上的 CPU、内存和 IO 竞争仍可能影响任务耗时，完整 ON/OFF 实验记录这种影响。

工具完成计算后等待退出指令。父进程在此期间读取 cpu.stat 和 memory.peak。调用表的 cpu_usage_us 含启动成本，backend_end 事件中的 cpu_accounting.go_to_pre_exit_delta 提供开始采样后的增量。节流时长单列，不能计为 CPU 用量。

replay.py 从原始事件重建任务区间、调用区间、依赖边、等待与唤醒，以及预留账本和资源样本。它生成 summary.json 和 Perfetto 格式的 trace.json。客户端结束时间、终态确认和资源释放分别保留；无法观测的后端实际结束时间为空值。请求追踪提供 queue、prefill、decode 的经过时间，但没有可对齐到本地单调时钟的绝对阶段边界。

```sh
.venv/bin/python -m agent_scheduler.measurement templates --help
.venv/bin/python -m agent_scheduler.measurement replay runs/templates-new artifacts/replay-new
.venv/bin/python -m agent_scheduler.measurement project runs/templates-new artifacts/tables-new
```

benchmark_pipeline.py 将事件记录、周期资源采样和请求追踪共同作为 ON 条件。预先固定的十二对实验使用相同任务、模型、资源上限和安全监控，每个条件重新启动引擎并预热一次。主指标从工作负载开始计时，到所有任务终止；最终 flush、追踪排空和关闭耗时单列。实验设计、每次请求响应和统计结果保存在独立目录中，计算方法见[完整开销协议](measurement-pipeline-overhead.md)。完成这些功能验证后，性能门槛和 Perfetto 界面验收仍按各自证据判定。

## 硬件向上接口与实时看板

hardware/contracts.py 定义可序列化的资源、操作和执行回执，hardware/schema.py 从同一组类型生成 JSON Schema。Catalog 维护当前实例与只读快照；更新动态指标时替换整组观测，仅保留启动容量，防止旧指标被赋予新样本的时间。ExecutionPort 在发送前核对实例、健康、时钟域、新鲜度和上下文。调度准入及预留账本继续由运行器维护。

hardware_runtime.py 将这些接口接到已有 HTTP 和 CPU cgroup 执行机制。CPU 池实例标识对应本次执行器进程；每个工具的 systemd 单元、PID 和 cgroup 路径另存执行证据。GPU 容量来自本次服务启动日志，KV 块大小进入显式启动配置；策略预算与实际容量分别记录。准入按块预留后提交，端口不会再次改写冻结参数。

每轮引擎采样先记录事件，再把读数和事件编号发布到资源目录。指标进程不修改账本、控制版本或七表。刷新协程与运行器共享事件循环。引擎 HTTP 读取由独立子进程执行，采集器的批量文件写入与刷写由工作线程执行。

运行中原子更新 live-state.json，另保存 hardware-execution-records.json。看板默认只读，直接读取快照。

```sh
.venv/bin/python -m agent_scheduler.measurement.dashboard \
  --source /absolute/path/to/run/live-state.json --port 18760
```

看板只监听 127.0.0.1。远程使用 SSH 本地转发后打开 http://localhost:18760/；本地转发的监听地址由 SSH 环境决定。页面区分实时、过期、断连与已结束的最终快照。任务依赖、等待、资源实测、预留账本和控制上限分别展示，原始标识放在可展开详情中。

独立服务启动前要求温度低于 80°C，运行中采样的默认停止阈值为 90°C，可通过 --temperature-stop-c 降低，参数必须处于 (0,90]，实际值进入运行清单。直接调用 Python 函数时，请按[完整开销协议](measurement-pipeline-overhead.md)显式传入阈值并核对设计清单。停止线不同的运行不能混入同一配对实验。完整采集开销尚待正式配对验收。

运行器与看板同时开启控制时，可调整 gpu.max_inflight，详见[运行时控制](runtime-controls.md)。

复杂模板的小规模实验协议见 [complex-templates-protocol.md](complex-templates-protocol.md)。其任务级隔离基准与相同在途上限下的混合负载配对，结果用于描述静态合成任务的结构和排队行为。真实应用拟合程度需要另采参考轨迹。

## 离线投影的证据来源

七表结构仍为 1.0.0，来源中的转换版本为 1.0.1。使用目录入口 project_run、validate_run 和 export_run 时，转换器会读取同目录下可选的 deployment.json 和 hardware-execution-records.json。仅传入清单和事件的内存接口无法取得这些外部证据。历史目录没有证据文件时保留原有空值。证据冲突会中止转换。

执行记录按运行、时钟、任务、操作、尝试、资源池和实例核对。GPU 逻辑池和引擎采样使用不同的名称，回放在核对硬件目录、设备 UUID 和实例后关联同一客户端时间区间内的样本。CPU 槽位不推算核数，周期内存观测不推算峰值。定时 IO 的 sent 表示运行器提交操作，不表示真实网络发送。

## OBS-01 指标进程对照

仅在启用采集的 `templates` 命令上选择 `--metrics-mode`。每次实验使用新目录。清单记录所选模式，运行中不能切换。未修改推理提交、健康探测或完整开销基准的 HTTP 路径。

| 模式 | 采样节奏 | 进程范围 |
|---|---|---|
| `legacy`（默认） | 每次刷新后等 200 ms | 原 `exchange` 每次使用 multiprocessing 的 spawn |
| `oneshot` | 从固定起点每 200 ms 计划一次 | 每次启动同一个新指标模块，收到响应就关闭并回收 |
| `persistent` | 与 oneshot 相同 | 首次请求时启动一个专用进程，同一次运行复用，收尾时回收 |

`legacy` 保留原采样循环作为参考。两种新模式共用相同的传输、解析、计时与身份核对，用它们比较进程复用的影响。新进程只读固定的本机端口，禁用代理与重定向，响应体上限 1 MiB。采样和准入都在父进程核验服务归属。指标无效保留空值与错误，校验报告会标出无效样本。

每次只允许一条指标请求在途。错过的时点记为跳过，不追赶。阻塞超时、异常退出、身份变化或过期响应会触发停止。运行器拒绝把这些结果写成新样本。退出时先关闭私有通道，未及时退出再依次终止与强制回收该子进程。原始引擎响应保存在 `engine-metrics-*.json`。两种新模式另存 `metrics-sampling.json`，包含每个计划时点、状态、成功关联的事件 ID、前台计数和指标进程退出记录。

### 先用本机回环分离客户端成本

使用既有运行目录中一份含三个有效指标的原始响应。命令会在本机启动临时回环服务器并核对每次响应的字节与指标。每组一次冷启动加十二次定时读取，顺序为逐次、常驻、常驻、逐次。CPU 时间包含冷启动和收尾。父进程计数也包含临时服务器。这项诊断不启动 GPU 或 vLLM。

```sh
uv run --locked python scripts/obs01_loopback.py "$FIXTURE" "$NEW_OUTPUT"
```

### 在独占实验窗口运行小规模对照

[试跑脚本](../scripts/obs01_pilot.py)要求 Linux 或 WSL 实验机、可用的用户级 systemd、已核对的 GPU 和模型，以及连续五个可用端口。使用运行器计算的模型目录指纹，不能用单个权重文件的哈希代替。下列变量由本轮核验提供。先检查参数，确认实验窗口和停止条件后再执行第二条命令。

```sh
uv run --locked python scripts/obs01_pilot.py --help
VLLM_USE_FLASHINFER_SAMPLER=0 uv run --locked python scripts/obs01_pilot.py "$NEW_OUTPUT" \
  --vllm "$VLLM" --model "$MODEL" --cuda-home "$CUDA_HOME" \
  --expected-boot "$BOOT_ID" --gpu-uuid "$GPU_UUID" --model-sha256 "$MODEL_SHA256" --port "$PORT"
```

先写入 `design.json`。原循环运行一次，再按逐次、常驻、常驻、逐次运行两对。每臂独立启动引擎、预热一次并执行默认 T1–T4，开启请求追踪。180 秒内入口温度须降到 60 °C 或以下，运行中采样达到 90 °C 即停止。无效、输出不一致或未达质量门槛时停止整批，保留中断文件，不补臂。

- 每臂的 `arm-*.json` 分开报告前台耗时、样本间隔和准入年龄。计划有效率按前台窗口内到期的时点计算，包括忙时跳过。允许在收尾期收到这些请求的响应。准入年龄只用当时已经收到的样本。区间列表还包含初始与收尾观测。
- 运行器 CPU 秒取进程计时差。指标进程按 PID 用 `wait4` 取得用户态与内核态之和，前台边界仍存活的进程从 Linux `/proc/PID/stat` 取计数，精度受时钟滴答限制。常驻进程的首次启动在前台之前。缺失计数不判优。两项相加不含 CPU 工具、推理服务及其他子进程，也不能分离引擎处理指标请求的成本。
- 逐调用对照 token 用量、文本摘要、结束原因、CPU 结果和 IO 声明。成功后在 `summary.json` 汇总两对 CPU 秒差值。小规模结果用于选择后续验证方案。[完整开销验收](measurement-pipeline-overhead.md)另做 12 对实验。
