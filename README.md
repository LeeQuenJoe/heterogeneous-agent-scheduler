# 异构 Agent 调度研究

当多个工作流共享一张 GPU 和 CPU 工具池时，任务可能卡在父调用、准入队列或推理引擎。这个项目记录每次调用的依赖、等待、预留与执行证据，供离线复核和后续调度研究使用。

**[浏览器实验台](docs/lab.md)** 通过 SSH 连接实验机。你可以选择文档导读或条件审阅，设置并发参数，查看调用时间轴和报告。新增应用时请先读[上层接口与 UML](docs/agent-interface.md)。

**[文档分析工作流](docs/workflow.md)** 用 LangGraph 分发真实段落并汇总模型回复。多个工作流可以共享 CPU 工具槽和 GPU 准入队列，支持[按文档回放](docs/workflow.md#多个文档共用资源)和[四组并发对照](docs/workflow.md#比较不同并发设置)。另由实验编排层投递 T1–T4 静态模板，先验证硬件层能否按约束执行操作、返回证据并正确记账。实机模式会运行 vLLM 推理和 CPU 工具。提示词为合成输入，IO 用定时器模拟，模型输出不决定下一步。

研究先固定每类操作的执行目标，观察能否靠改变放行顺序和并发度缩短整条任务的等待。

**第一次阅读**，建议从 [T4 文档处理示例](docs/tutorials/walkthrough-t4.md)开始。你可以在没有 GPU 的电脑上生成调用清单，算出为什么四个分支同时就绪却只能逐个获准。再看[总体架构](docs/architecture.md)和[当前任务 OBS-01](docs/roadmap.md#obs-01)，了解系统怎样记录这段等待，以及为什么要测量采样成本。

## 总体架构

[![异构 Agent 调度系统分层 UML 组件图](docs/assets/architecture.svg)](docs/assets/architecture.svg)

当前从图中的 **② 硬件验证负载** 读起。模板把预先声明的任务交给⑥任务管理器。父调用全部确认成功后，⑨调度器检查预算，⑪执行适配器再提交操作。文档应用则经过④⑤和统一调度接口⑦，复用相同的准入和执行路径。

**[完整项目架构文档](docs/architecture.md)** 涵盖部署、接口、T4 调用时序、预算与异常核销、七表数据流、模拟器设计和代码地图。也可以直接打开[矢量图](docs/assets/architecture.svg)或[PlantUML 源码](docs/assets/architecture.puml)。

## 首次运行一个离线示例

在 Linux 或 WSL 的仓库根目录使用 Python 3.12 和 [uv](https://docs.astral.sh/uv/getting-started/installation/)。示例无需 GPU、模型、私有配置或历史日志。每次运行都创建新目录。

```sh
uv sync --locked --no-dev
out=$(mktemp -d)
uv run --locked --no-dev python -m agent_scheduler.measurement simulate "$out/run" --unknown
uv run --locked --no-dev python -m agent_scheduler.measurement validate "$out/run"
uv run --locked --no-dev python -m agent_scheduler.measurement project "$out/run" "$out/tables"
uv run --locked --no-dev python -m agent_scheduler.measurement replay "$out/run" "$out/replay"
echo "$out"
```

这个示例只模拟一次调用的未知终态与核销，不执行 T1–T4，也不接触硬件。检查 validate 输出的 `status`、`scope` 和 `not_checked`，预期状态为 `passed_checks`。在 `$out/tables/calls.jsonl` 中查看客户端结局与核销结果，在 `$out/run/events.jsonl` 中核对事件顺序。回放文件位于 `$out/replay/`。去掉 `--unknown` 并使用新目录即可观察正常路径。

核心代码在 `src/agent_scheduler/`。其中 `hardware/` 定义资源和执行接口，`measurement/` 负责运行、记录、校验与回放。开发者可在 `tests/` 查找对应的行为用例。

## 按问题阅读

[文档索引](docs/README.md)按设计、接口、操作和研究分类。参与开发请参考[贡献流程](CONTRIBUTING.md)与[编码 Agent 指南](AGENTS.md)。

| 我想做什么 | 从哪里开始 |
|---|---|
| 理解一次任务、查找代码 | [总体架构与文件地图](docs/architecture.md) |
| 确认哪些结论成立、下一步做什么 | [当前状态与验收条件](docs/roadmap.md) |
| 核对字段、硬件接口与回放 | [采集与七表](docs/measurement.md) · [硬件契约](docs/hardware-contract.md) · [回放说明](docs/replay.md) |
| 规划正式采集与评估 | [受控合成数据集与评估草案](docs/research/dataset-evaluation.md) |
| 准备真实实验 | [实验规范](docs/experiments.md) · [环境预检](docs/preflight.md) · [服务归属](docs/owned-gpu-smoke.md) · [看板控制](docs/runtime-controls.md) |
| 配置开发环境、测试与打包 | [开发指南](docs/development.md) · [迁移](docs/migration.md) · [贡献流程](CONTRIBUTING.md) |

`uv run --locked --no-dev python -m agent_scheduler --config configs/development.toml` 只检查配置。实验命令见 `uv run --locked --no-dev python -m agent_scheduler.measurement --help`。普通测试不启动真实推理服务。

模型、机器凭据、原始运行记录和实验报告独立保存。项目尚未授予开源许可证。
