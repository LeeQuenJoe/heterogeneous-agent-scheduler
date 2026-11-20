# 硬件层对上数据契约

来源：2026-11-20《硬件层对上数据契约 v0.1》。本文保留核心字段和行为约束，不含图。
文档版本 v0.1 与数据 schema_version "1.0" 分别管理；模型尚待实现。

## 原则

事实与策略分离。硬件提供容量、健康、实例身份与性能样本；请求上限由策略决定。
未知为 null，不能填 0。一个池可关联多个设备。首版不支持共享 GPU 的多个常驻池预算。

## 三类数据

三类数据均带 schema_version。

| 模型 | 字段 |
| --- | --- |
| PoolInfo | pool_id: string；kind: llm/cpu/retrieval/io；device_ids: list[string]；model_id: string或null；max_context_tokens: int或null；capabilities: dict[str,bool或null] |
| PoolState | pool_id；instance_id: string或null；deployment_key: string或null；health: ready/unavailable/unknown；age_ms: int或null；metrics: dict[str,number或null] |
| PerformanceProfile | profile_id；deployment_key；measurement: object；samples: list[PerformanceSample] |

LLM 池的 model_id 与 max_context_tokens 必填。
capabilities 包含 cancel、priority、per_request_queue 等支持状态。
age_ms 由目录本地计算。设备标识全系统唯一。

LLM metrics：kv_capacity_tokens、kv_block_tokens、kv_usage_ratio、
running_requests、waiting_requests。
CPU 类 metrics：cpu_usage_ratio、available_memory_bytes；观测范围固定为执行器环境。
新增普通 metrics 键不改变结构版本，仍应记录语义与单位。

PerformanceSample 包含 run_id、input_tokens、output_tokens、concurrency、request_count；
request_latency_mean_ms、ttft_p95_ms、tpot_p95_ms、
output_throughput_tokens_s 可为 null；conditions 可选。
measurement 记录测量协议、计时边界和环境。保留每轮样本，不存“最佳并发”。
含排队的端到端延迟不能作为纯执行成本。

## 接口

ResourceView 只读：
- list_pools(kind=None) -> list[PoolInfo]
- get_state(pool_id) -> PoolState
- get_profile(pool_id) -> PerformanceProfile | None

ResourceCatalog 增加：
- register_pool(info)
- update_state(state)
- put_profile(profile)

返回只读对象或副本。get_profile 仅返回与当前 deployment_key 匹配的画像。
执行、预测与准入不经过目录接口。将来从同一份类型定义生成 JSON Schema。

## 标识与生命周期

pool_id 表示逻辑位置；instance_id 每次重启变化；
deployment_key 随设备、模型 revision、量化、后端版本、引擎参数变化；
profile_id 随重新校准变化。完整部署配置另行归档。

准入使用容量、健康与实例身份。执行时携带预期 instance_id；
实例已变则拒绝提交、回滚本次预留，刷新后重新准入。
完成或确认终止才释放预算。重启时需要核对旧请求与预留。

状态过期或关键准入数据缺失时暂停新准入，除非有已验证的保守方案。
画像缺失允许回退 FCFS/固定配额，但不能绕过容量与健康约束。
请求超出画像范围标为未知，不无条件外推。KV 预留按块向上取整。
重叠设备池在组装期告警，首版不支持共享 GPU 预算。

## 验收场景

单卡、多卡联合、画像缺失、未知指标、实例重启、部署不匹配；
另补状态过期、只读副本、KV 块取整、取消未确认与重复释放测试。
原材料的 3060 试运行数值不是所有部署的默认容量，真实接入后按本次实例重新采集。
