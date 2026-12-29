# 完整采集对前台耗时的影响

本实验回答开启整个采集链路后，同一批 T1–T4 任务需要多花多少时间。[OBS-01](roadmap.md#obs-01) 单独比较两种指标读取方式的 CPU 成本。即便一种读取方式节省了 CPU，也不能据此判定本实验通过。

## 启动条件

使用独占 GPU 窗口、独立服务环境和全新的输出目录。按照功能运行核验部署参数，设置 `VLLM_USE_FLASHINFER_SAMPLER=0`。命令参数见 `uv run --locked --no-dev python -m agent_scheduler.measurement pipeline-overhead --help`。脚本调用入口为 [benchmark_pipeline.run(output, engine_options)](../src/agent_scheduler/measurement/benchmark_pipeline.py)，在异步函数中使用 `await`。

**请同时明确起始端口和停止温度。** 需要连续 24 个非特权端口，每臂启动前单独核验。命令行默认从 18081 起，直接调用 Python 函数省略 `port` 时从 18200 起。

直接调用函数时应在 `engine_options` 传入 `temperature_stop_c`。当前实现省略此项时，`design.json` 中的备用值为 85 °C，而[运行器](../src/agent_scheduler/measurement/owned_gpu_smoke.py)默认按 90 °C 执行。命令行会显式传递该参数。复核时对照设计清单与每臂的 `manifest.json`，有出入时不能把它当作条件一致的批次。

## 配对方法

1. 首次启动服务前写入 `design.json`。固定种子打乱 12 对实验的先后顺序，6 对先开采集，6 对先关采集。
2. 每臂新建服务、预热一次、运行相同声明并清理。两侧都保留安全监控。ON 启用事件记录、资源样本与请求追踪，OFF 关闭这组采集。运行中不调整控制参数。
3. 逐调用核对实际请求、token 用量、文本摘要和结束原因。允许模型提前生成结束符。CPU 工具结果和 IO 定时声明也必须相同。
4. 每臂保存标准输出、标准错误、运行结果、计时与引擎原始证据。遇到无效臂、源码或输出不一致就停止，保留异常和已完成的配对结果。不重试、不补臂、不按性能提前结束。

## 怎样判定

前台耗时从负载开始计到最后一个任务终止。整臂墙钟时间还包括引擎启动与清理。最终事件刷写、追踪排空和采集器关闭时间分别列出。

对每一对计算 `foreground_ns(ON) / foreground_ns(OFF) - 1`，取 12 对增幅的中位数。用固定种子对完整配对做 5,000 次有放回重采样，每次重算中位数，取最近秩的 2.5% 和 97.5% 分位数构造双侧区间。

只有 12 对均有效且区间上界**严格小于 1%**，该负载的前台开销才通过。上界等于 1% 也不达标。实际验收状态见[路线图](roadmap.md)。
