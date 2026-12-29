# 项目文档索引

[文档分析](workflow.md)从实际文本生成工作流。T1–T4 独立验证资源端口、执行回执和观测记录。

| 你要解决的问题 | 阅读入口 |
|---|---|
| 理解一次 CPU 与 GPU 协作 | [用 T4 清单计算预留、检查依赖、追到回放](tutorials/walkthrough-t4.md) |
| 第一次运行，手边没有 GPU | [模拟未知终态并导出七表](../README.md#首次运行一个离线示例) |
| 理解系统边界与代码位置 | [总体设计、UML 和代码地图](architecture.md) |
| 查明实现状态和下一项验收 | [当前状态与验收条件](roadmap.md) |
| 理解设计取舍 | [工程边界](decisions/0001-project-foundation.md)、[操作生命周期](decisions/0002-operation-lifecycle.md) |

## 接口与数据契约

- [Agent 应用接口与 UML](agent-interface.md)说明文档应用怎样声明依赖、提交请求和核对结果。

- [硬件契约](hardware-contract.md)说明资源视图、实例绑定与操作回执。
- [采集与七表](measurement.md)解释证据来源。字段类型以[随包 Schema](../src/agent_scheduler/measurement/schemas/)为准。
- [采样架构](architecture.md#采样与资源观测)说明默认刷新方式、固定周期对照和可选的常驻指标进程。
- [控制协议](runtime-controls.md)说明并发上限、版本、拒绝与回执。

## 操作指南

- [在浏览器使用实验台](lab.md)说明 SSH、实验配置、停止与结果查看。

- [开发与测试](development.md) · [迁移环境](migration.md) · [贡献流程](../CONTRIBUTING.md) · [编码 Agent 指南](../AGENTS.md)
- [只读环境检查](preflight.md) · [独立推理服务的启动与归属](owned-gpu-smoke.md) · [回放](replay.md)

## 实验与研究

- [实验规范](experiments.md)规定如何固定条件、保留失败证据。
- [硬件验证负载协议](complex-templates-protocol.md)描述静态模板如何组合。[采集开销协议](measurement-pipeline-overhead.md)单独规定性能验收。
- [数据集与评估草案](research/dataset-evaluation.md)列出正式采集前要确定的指标和划分方法。
