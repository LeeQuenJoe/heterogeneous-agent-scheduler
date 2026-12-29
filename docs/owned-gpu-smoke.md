# 单 GPU 验证与独立服务的生命周期

`python -m agent_scheduler.measurement gpu-smoke OUTPUT` 启动一套独立的 vLLM 服务，发送一次非流式合成请求。提示词为 `Count: 1`，`max_tokens=8`。单次成功只能验证这条实机路径，不能用作调度或性能基线。

[模板入口](../src/agent_scheduler/measurement/template_collection.py)每批调用一次 [owned_gpu_smoke.run](../src/agent_scheduler/measurement/owned_gpu_smoke.py)，预热一次后执行传入的工作负载，跳过默认单请求。两条路径共用启动、身份核验、监控和清理逻辑。判断负载类型时查 `manifest.json` 的 `scope` 和 `calls`，仅凭 `gpu-smoke-` 开头的运行编号无法区分。

## 单请求配置

- 必填 `--vllm`、`--model`、`--expected-boot-id`、`--gpu-uuid`。输出目录必须尚不存在。默认端口为 18081，运行器不接管已有服务。
- 模型离线加载。运行器核对启动域、GPU UUID、端口和温度，计算模型文件哈希。子进程通过 `CUDA_VISIBLE_DEVICES` 绑定 GPU，使用本轮随机的服务模型名。
- 单请求路径的上下文上限和批处理 token 上限均为 1,024，序列上限为 1。KV 缓存为 192 MiB，每块 16 个 token，GPU 显存利用率参数为 0.80。禁用前缀缓存，启用分块预填充。模板路径把上下文上限改为 2,048。
- 启动超时默认为 180 秒，HTTP 推理请求超时默认为 30 秒。启动失败、显存不足或请求失败后不自动重试或调参。

## 实例归属与就绪检查

1. 服务在新会话和进程组内等待管道放行。父进程先保存主进程 PID、Linux 启动时间、进程组和会话。身份采集失败就关闭管道，阻止启动 vLLM 及其子进程。
2. 部署指纹覆盖启动域、GPU UUID、驱动、vLLM 版本、模型内容和引擎配置。版本 2 对每轮变化的模型别名、端口和私有 OTLP 地址做归一化，保留追踪开关和引擎参数。部署和实例回执都保存原始命令，实例身份另含主进程身份。
3. 就绪检查同时核对监听套接字的 inode 是否归属本组、HTTP 健康响应和随机模型名。提交前再核对监听归属。独立的 [preflight](preflight.md) 无法单凭健康响应证明归属。
4. 初始温度须低于 80 °C。启动、执行与清理期间，监控协程按轮次查询 GPU，轮间等待约一秒。读数达到停止阈值（默认 90 °C）或读取失败会进入停止处理。采样无法覆盖间隔内的峰值。日志故障下的保护行为见[采样风险](architecture.md#采样与资源观测)。

## 单次尝试的证据

清单预存 `scope=single_call_smoke`、`scheduler_policy=null`、`admission_mode=conservative_budget` 和 `performance_evidence=false`。正常提交依次记录 `ready`、`reserve`、`admitted`、`sent`。单请求预留整个 1,024 token 上下文，其中 `input_tokens_declared=1016` 是保守上界，另留 8 个输出 token。实际用量取自 HTTP 响应。

**成功。** 运行器要求完整的 HTTP 200 响应、对应的服务模型名、唯一候选、`stop` 或 `length` 结束原因，以及相互一致且未超界的整数用量。后端确认引用已保存的响应。客户端只记一次 `end`，释放引用终态确认。响应无法给出实际后端结束时间，故 `backend_actual_end_ns=null`。非流式响应也没有首个输出的时间戳。

**未知。** 已提交的请求若超时、因保护中止或响应无法核验，运行器记录 `unknown` 和一次客户端结束，保留预留。即使随后清理了服务，也不能补写成功或释放。若在预留后、请求文件保存前失败，账本依然保留该项。最终余额按真实的预留与释放计算。

## 采样与清理证据

启用采集时，初次读取和后台刷新通过 `/metrics` 获取运行数、等待数和 KV 使用率。每轮等待 200 ms 后依次刷新 CPU 和引擎。准入引用最近可见的样本事件，年龄从该次读取结束算起。请求前后没有各触发一次固定抓取。指标源的原始观测时间未知，缺失、歧义或无效读数记为 `null` 并标明样本无效。

父进程在发完清理信号前保留主进程身份，避免 PID 复用。清理前复核启动域、主进程启动时间、组和会话。只向归属已确认的进程组发送 TERM，最多等待 5 秒，必要时发送 KILL 再等 3 秒。有活动成员残留或清理出错都不能判定完整完成。

| 在输出目录查什么 | 证据 |
|---|---|
| 本次运行及服务 | 清单、模型文件哈希、部署与实例回执、就绪探测、服务标准输出和错误输出 |
| 设备与引擎 | `gpu-status.jsonl`、`engine-metrics-*.json`、`events.jsonl` 中的设备显存、温度和引擎样本 |
| 请求与结局 | 已生成的请求和响应文件、原始事件、`cleanup.json`、验证报告的 `not_checked` 与单请求结果 `single_call_smoke_complete` |

保留启动失败和中断证据。单元测试使用合成 HTTP 响应和普通 Python 进程，覆盖释放、未知保留、写入失败、归属不符及清理隔离。测试不会启动 vLLM。

## 可选 CUDA 工具链

`--cuda-home PATH` 指向已安装的工具链。运行器在启动前核对可执行的 `bin/nvcc`、`include` 和 `lib`，以 10 秒为限读取 `nvcc --version`。无效路径或命令失败会阻止启动。

运行器复制环境，把服务可执行文件所在目录加入子进程 PATH。指定工具链时还会设置子进程的 `CUDA_HOME`、调整 PATH、查找 ninja 并记录版本。父进程环境和系统安装保持不变。省略参数时沿用原有 CUDA 发现方式。

`toolchain.json` 保存解析路径、nvcc 版本、二进制 SHA-256 和部分子进程环境，相关信息进入部署指纹。哈希只覆盖 nvcc，不能证明所有头文件、库和即时编译依赖均已就绪。后续编译失败仍按启动失败保留。

## 请求追踪

启用 `--request-tracing` 和采集后，运行器在本机临时端口启动 OTLP HTTP/protobuf 接收器，配置 vLLM 端点，随请求发送随机、启用采样的 W3C `traceparent`。[接收器](../src/agent_scheduler/measurement/owned_gpu_trace.py)每轮最多接收 512 批，每批最多 1 MiB。运行器借用 vLLM 环境的解释器解码，OpenTelemetry 和 protobuf 依赖安装在该环境。

单请求检查 `request-trace.json`，模板检查逐调用的 `request-trace-*.json`。按 trace ID 和父 span ID 查找唯一的 `llm_request`，核对原始文件、引擎请求 ID 和以秒为单位的 `queue_s`、`prefill_s`、`decode_s`。在项目所用的 vLLM 0.31.0 中，三段分别从入队到调度、调度到首 token、首 token 到末 token。缺失或歧义不补零。启用追踪时，运行器还会检查唯一匹配和三段耗时的有效性。解释这些观测时请区分[引擎阶段与客户端时间](replay.md)。
