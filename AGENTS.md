# 仓库协作指南

本文件供修改仓库的开发者和编码 Agent 使用。研究对象、硬件接口与实验条件以对应的项目文档为准。

## 开始工作

1. 从 [README](README.md) 确认运行入口，按[文档索引](docs/README.md)选择本次任务涉及的规范。
2. 查看 Issue 的目标与验收条件，核对[当前状态](docs/roadmap.md)、实际实现和相关测试。发现冲突时列出证据，避免把规划当成现有功能。
3. 运行 `git status -sb`，保留他人的改动。多人并行时先划分文件范围。

## 当前开发边界

文档工作流分为单篇 langgraph_document_v1 和多篇 langgraph_document_batch_v1，分别验证。T1–T4 是实验编排层提供的硬件验证负载，调用顺序和依赖在运行前声明。
实机模式可以执行 vLLM 推理和 CPU 工具，IO 由定时器模拟。模板验证不能证明动态分支、工具选择或真实应用效果。

## 按改动范围定位

| 改动 | 优先检查 |
|---|---|
| 上层应用、浏览器实验台 | [应用接口](docs/agent-interface.md)、[实验台](docs/lab.md)与 tests/test_application_lab.py |
| 资源目录、实例绑定、执行回执 | [hardware](src/agent_scheduler/hardware/) 与[硬件契约](docs/hardware-contract.md) |
| T1–T4、准入、控制 | [架构与代码地图](docs/architecture.md#代码地图)、[控制协议](docs/runtime-controls.md) |
| 事件、字段、回放 | [运行记录](docs/measurement.md)、[Schema](src/agent_scheduler/measurement/schemas/)、[回放](docs/replay.md) |
| 实机运行与数据研究 | [实验规范](docs/experiments.md)、[数据集与评估草案](docs/research/dataset-evaluation.md) |

## 修改时保持的约束

- 准入模块维护预算。观测和预测不能绕过准入，适配器不得改变冻结参数。
- 子调用要等所有父调用成功确认。超时后终态未知时保留预留，按[生命周期契约](docs/decisions/0002-operation-lifecycle.md)核销。
- 只引用决策时已收到的样本。未知值用 null，单调时间只在同一时钟域内比较。
- 修改事件字段时同时检查写入端、Schema、校验、七表投影、回放及兼容性测试。
- 离线测试不启动真实服务。实机实验按授权范围和对应协议执行，使用新输出目录并保留失败证据。

## 开发与验证

在仓库根目录按[开发指南](docs/development.md)准备 Python 和 uv。普通代码变更执行以下检查。

```sh
uv sync --locked --extra workflow
uv run --locked --extra workflow python -m unittest discover -s tests -v
uv run --locked --extra workflow ruff check .
uv run --locked --extra workflow ruff format --check .
uv run --locked --extra workflow mypy
uv run --locked --extra workflow python scripts/check_repository.py
git diff --check
```

仅修改文档时，核对相对链接、命令、实现状态及受影响的示例。修改总体图时同步校验 SVG 和 PlantUML。

## 交付

遵循[贡献流程](CONTRIBUTING.md)。行为变化随代码更新测试与文档，重大取舍写入 [ADR](docs/decisions/)。
说明验证环境、证据位置、未执行项和限制。分别报告模拟、实机功能与性能验收结果。
模型、凭据、机器配置与实验原件留在仓库外。提交、推送与合并须有项目所有者授权。
