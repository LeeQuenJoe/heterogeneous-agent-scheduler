# 只读部署预检

`python -m agent_scheduler.measurement preflight OUTPUT` 在 Linux 上读取主机、GPU 和本机 HTTP 服务的状态，并写出核查材料。该命令不会启动 vLLM、提交推理、修改 cgroup 或释放预留。即使所有声明都匹配，单靠这些信息也不能确定哪个进程在使用哪张卡。实机执行另有[实例归属与就绪检查](owned-gpu-smoke.md#实例归属与就绪检查)。

## 输入与观测

- 必填 `--expected-boot-id`、`--expected-gpu-uuid`、`--expected-model`。输出目录须尚不存在。
- `--base-url` 默认 `http://127.0.0.1:8000`，只接受明确使用 `127.0.0.1` 或 `::1` 的 HTTP 源。禁用主机名解析、代理和重定向，拒绝凭据与非根路径。
- `--engine-config PATH` 可提供 JSON 对象，声明 `max_num_seqs`、`max_num_batched_tokens` 和 KV 池等启动配置。工具保存声明并计算指纹，不从引擎验证这些设置。
- 依次读取主机与启动标识、GPU UUID、名称和驱动，再查 `/health` 和 `/v1/models`。健康检查要求 HTTP 200，模型列表须结构有效并包含期望模型。观测记录本地单调时钟时间，缺失信息保留 `null` 和错误原因。

每次 HTTP 探测使用独立子进程，父进程等待时间默认 2 秒。响应体默认最多 65,536 字节，上界为 1 MiB。超限时拒绝响应，不能靠截断内容判定成功。超时只清理本次探测子进程，先尝试终止，必要时强制结束。进程启动与约半秒以内的清理另计。GPU 查询另设超时，整个预检没有统一的总截止时间。

## 读懂报告

| 字段 | 含义 |
|---|---|
| `bindings` | 启动域、GPU 和模型分别给出匹配 `true`、不匹配 `false` 或无证据 `null` |
| `binding_matches` | 三项均匹配才为真，健康状态另看 `service_healthy` |
| `declared_configuration_key` | 对 URL、预期启动域、GPU、模型和启动配置的规范化声明计算指纹 |
| `execution_ready` | 此命令固定返回 `false`。`instance_identity_unverified` 表明实例归属尚无证据，`instance_id`、实际 `deployment_key` 与 `engine_config_observed` 保持为空 |

`require_ready` 会拒绝未经验证的报告，包括手工把就绪字段改为真的报告。命令在 `not_ready` 时退出码为 1，包括服务按预期尚未启动的情况。输入或输出错误返回 2。身份匹配结果仍可从报告读取。

## 保存的证据

`requested-deployment.json` 保存声明，`observations.json` 保存观测和限额内的 Base64 响应体，`preflight.json` 保存判定与采集参数。[预检实现](../src/agent_scheduler/measurement/preflight.py)的离线测试使用合成身份和本机测试服务器，检查不匹配、服务缺失、大小与超时、重定向、地址限制、指纹和目录独占。实机材料单独保存。
