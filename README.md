# 异构资源感知 Agent 调度框架

面向并发 Agent 资源操作的调度研究项目。代码、接口契约、开发文档与实验配置共同版本化；架构图不纳入仓库。

## 当前状态

已建立工程骨架、配置检查入口、无 GPU 自动检查及协作规范。
尚未实现运行时调度、预算账本、资源目录、真实硬件适配器和实验策略。通过工程检查不代表 P0 完成。

## 开始开发

需要 Python 3.11 或 3.12。以下命令在项目根目录执行：

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
python -m agent_scheduler --config configs/development.toml
python -m unittest discover -s tests -v
```

配置检查不调用硬件或推理服务。核心包当前无第三方运行时依赖。
Linux/WSL 是未来硬件实验目标；普通开发与契约测试不应依赖 GPU。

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
