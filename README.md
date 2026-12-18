# 异构 Agent 调度研究

当多个工作流共享一张 GPU 和 CPU 工具池时，任务可能卡在父调用、准入队列或推理引擎。这个项目记录每次调用的依赖、等待、预留与执行证据，供离线复核和后续调度研究使用。

当前可运行 T1–T4 静态合成任务。CPU 工具与 vLLM 推理可在实验机上真实执行，提示词为合成输入，IO 由定时器模拟。模型输出尚不驱动下一步。现有回放重建历史过程，替换调度策略后重新计算耗时属于后续研究。

研究先固定每类操作的执行目标，观察能否靠改变放行顺序和并发度缩短整条任务的等待。读[架构与一次完整调用](docs/architecture.md)了解设计边界，读[当前任务 OBS-01](docs/roadmap.md#obs-01)了解为什么先降低采样成本。

## 总体架构

[![异构 Agent 调度系统分层 UML 组件图](docs/assets/architecture.svg)](docs/assets/architecture.svg)

从中央的任务管理器开始读。父调用全部确认成功后，调度器才检查预算，执行适配器再提交操作。左侧固定实验条件，右侧采集证据并提供看板。底部浅紫色组件属于后续研究。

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

检查 validate 输出的 `status`、`scope` 和 `not_checked`。示例应返回 `passed_checks`。打开 `$out/tables/calls.jsonl`，同一次尝试会保留客户端未知结局和后续核销结果。用 `$out/run/events.jsonl` 核对证据顺序，再看 `$out/replay/summary.json` 和 Perfetto 格式的 `$out/replay/trace.json`。去掉 `--unknown` 并使用新目录即可观察正常路径。

核心代码在 `src/agent_scheduler/`。其中 `hardware/` 定义资源和执行接口，`measurement/` 负责运行、记录、校验与回放。开发者可在 `tests/` 查找对应的行为用例。

## 按问题阅读

| 我想做什么 | 从哪里开始 |
|---|---|
| 理解一次任务、查找代码 | [总体架构与文件地图](docs/architecture.md) |
| 确认哪些结论成立、下一步做什么 | [当前状态与验收条件](docs/roadmap.md) |
| 核对字段、硬件接口与回放 | [采集与七表](docs/measurement.md) · [硬件契约](docs/hardware-contract.md) · [回放说明](docs/replay.md) |
| 准备真实实验 | [实验规范](docs/experiments.md) · [环境预检](docs/preflight.md) · [服务归属](docs/owned-gpu-smoke.md) · [看板控制](docs/runtime-controls.md) |
| 配置开发环境、测试与打包 | [开发指南](docs/development.md) · [迁移](docs/migration.md) · [贡献流程](CONTRIBUTING.md) |

`uv run --locked --no-dev python -m agent_scheduler --config configs/development.toml` 只检查配置。实验命令见 `uv run --locked --no-dev python -m agent_scheduler.measurement --help`。普通测试不启动真实推理服务。

模型、机器凭据、原始运行记录和实验报告独立保存。项目尚未授予开源许可证。
