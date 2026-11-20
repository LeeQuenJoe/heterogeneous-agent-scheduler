# 异构资源感知 Agent 调度框架

面向并发 Agent 资源操作的调度研究项目。代码、接口契约、开发文档与实验配置共同版本化；架构图不纳入仓库。

## 当前状态

已建立工程骨架、配置检查入口、无 GPU 自动检查及协作规范。
尚未实现运行时调度、预算账本、资源目录、真实硬件适配器和实验策略。通过工程检查不代表 P0 完成。

## 开始开发

默认开发 Python **3.12**（`.python-version`），最低版本 3.11；CI 验证 3.11–3.14。
这是框架核心的兼容范围，不承诺推理服务、CUDA 或未来可选依赖支持全部版本。
Python 3.15 尚未加入测试矩阵。不要替换操作系统自带 Python。

安装 [uv](https://docs.astral.sh/uv/getting-started/installation/) 0.13.9 后运行：

```sh
uv sync --locked
uv run --locked python -m agent_scheduler --config configs/development.toml
uv run --locked python -m unittest discover -s tests -v
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
```

`mock` 目前仅做配置校验，不模拟调度或调用硬件。未知配置字段会报错。
核心运行时无第三方依赖；开发工具版本及哈希记录在 `uv.lock`，构建后端单独固定。
Linux/WSL 为初期实验目标；纯 Python 核心设计为可迁移，跨操作系统尚未完成 CI 验证。
详细的开发、打包与更新流程见 [开发指南](docs/development.md)。

## 文档

- [文字架构](docs/architecture.md)
- [硬件数据契约](docs/hardware-contract.md)
- [开发路线](docs/roadmap.md)
- [迁移指南](docs/migration.md)
- [实验规范](docs/experiments.md)
- [贡献流程](CONTRIBUTING.md)
- [工程决策](docs/decisions/0001-project-foundation.md)

## 项目布局

`src/agent_scheduler/` 保存框架代码；`tests/` 保存测试；`configs/` 保存可分享的配置；
`docs/` 保存持续更新的文字文档。后续实现按 contracts、runtime、scheduling、
resources、adapters、observability、experiments 划分模块，按实际开发需要增加目录。

原始含图 DOCX/PDF、架构图、密钥、模型和运行产物留在仓库外。
目前未授予开源许可证；是否公开及许可证由项目所有者另行决定。
