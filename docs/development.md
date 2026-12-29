# 开发与验证

默认 Python 3.12，兼容性矩阵 3.11–3.14。最低 3.11 来自标准库 tomllib。
新版本须先通过核心测试、打包安装及实际可选依赖验证，再加入承诺支持范围。
3.12 已进入安全维护阶段，仍受支持；选择它是开发环境一致性决策，不是最新版本声明。
推理服务单独部署并锁定 Python、后端、CUDA 和模型 revision，不把整个 GPU 环境塞入框架虚拟环境。

## 选择验证环境

阅读代码和运行 [T4 声明示例](tutorials/walkthrough-t4.md)不需要 GPU。完整测试以 Linux 为准。部分运行器测试会读取 `/etc/machine-id` 和 `/proc`，即使没有启动推理服务，在 macOS 上也可能因这些文件不存在而失败。涉及真实 cgroup 的测试另需用户级 systemd。

## 环境与日常检查

CI 固定 uv 0.13.9。README 示例只安装运行依赖。开发时用 uv sync --locked --extra workflow 安装锁定的测试和静态分析工具，再运行以下检查。准备交付时也要检查已跟踪路径。

```sh
uv run --locked --extra workflow python -m unittest discover -s tests -v
uv run --locked --extra workflow ruff check .
uv run --locked --extra workflow ruff format --check .
uv run --locked --extra workflow mypy
uv run --locked --extra workflow python scripts/check_repository.py
```
uv.lock 包含开发工具及传递依赖；pyproject.toml 固定构建后端版本。
Python 小版本和系统组件没有被 uv.lock 固定，实验必须额外记录 python --version、OS、GPU 驱动和部署指纹。

运行 uv run --locked --extra workflow ruff format . 可自动格式化；随后重跑检查。
mypy 严格检查 src，测试使用 unittest；暂不引入第二套测试框架。
普通检查不需要 GPU。仅在已确认可使用用户级 systemd 和 cgroup v2 的实验环境中设置 RUN_CPU_CGROUP_TESTS=1 来启用真实 CPU 验证。

## 安装产物验证

```sh
uv build
uv run --locked --extra workflow python scripts/smoke_wheel.py
```

脚本在临时环境安装 wheel，并从源码目录外运行 agent-scheduler。
构建前确保 dist 内没有旧 wheel；有多个 wheel 时脚本明确拒绝选择。
不发布 PyPI，不把构建产物提交 Git。

## 变更与更新

Issue 明确验收条件 → 功能分支 → 实现、测试、文档 → PR → CI → 人工审查 → squash 合并。
维护者审核依赖升级；使用 uv lock --upgrade-package 包名定向更新，提交锁文件和验证结果。
更新 uv 本身时同步 README、迁移指南及 CI 固定版本。
每次新增接口先定义输入、失败语义和兼容策略，再写实现。破坏性变更记录 ADR 与迁移方式。

当前 CI 含 Linux 四个 Python 版本，Ruff、mypy 和 wheel 冒烟仅在 3.12 跑一次。
检查针对 PR 或 push 的实际提交范围；不会把干净工作树误认为提交已通过空白检查。
仓库仅允许总体架构图和对应 PlantUML 源码。修改时检查依赖方向、图文一致性和 SVG 外部引用。原始设计文件、模型、机器配置、凭据和运行日志留在仓库外。
