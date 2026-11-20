# 开发与验证

默认 Python 3.12，兼容性矩阵 3.11–3.14。最低 3.11 来自标准库 tomllib。
新版本须先通过核心测试、打包安装及实际可选依赖验证，再加入承诺支持范围。
3.12 已进入安全维护阶段，仍受支持；选择它是开发环境一致性决策，不是最新版本声明。
推理服务单独部署并锁定 Python、后端、CUDA 和模型 revision，不把整个 GPU 环境塞入框架虚拟环境。

## 环境与日常检查

安装 uv 0.13.9，执行 README 的 uv sync --locked 与检查命令。
uv.lock 包含开发工具及传递依赖；pyproject.toml 固定构建后端版本。
Python 小版本和系统组件没有被 uv.lock 固定，实验必须额外记录 python --version、OS、GPU 驱动和部署指纹。

运行 uv run --locked ruff format . 可自动格式化；随后重跑检查。
mypy 严格检查 src，测试使用 unittest；暂不引入第二套测试框架。
普通检查不需要 GPU，也不接触真实后端；真实硬件集成测试将在对应里程碑单独加入。

## 安装产物验证

```sh
uv build
uv run --locked python scripts/smoke_wheel.py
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
仓库禁止图像和含图原文件；若以后需要普通产品截图，先审查用途并明确增加白名单。
文本中的图片链接、内嵌图形及凭据仍须人工审查，路径检查不能识别语义。

## 参考项目与取舍

核查日期：2026-11-20。以下提炼工作流程，未复制各项目代码或其大型基础设施。

| 项目 | 观察到的做法 | 本仓库采用 |
| --- | --- | --- |
| [vLLM](https://docs.vllm.ai/en/latest/contributing/) | 推荐与 CI 一致的 Python 3.12，lint 和测试分工 | 默认 3.12，核心与 GPU 环境分开，自动格式检查 |
| [Pydantic](https://pydantic.dev/docs/validation/latest/get-started/contributing/) | uv、功能分支、本地 lint/test、文档同步、PR | 锁文件、小范围 PR、代码与文字文档一起更新 |
| [Ray](https://docs.ray.io/en/latest/ray-contribute/development.html) | 区分 Python 快速开发与完整构建、可分发 wheel | 日常轻量检查与 wheel 安装验证分开 |

参考 [Python 版本生命周期](https://devguide.python.org/versions/) 与 [uv 锁定规则](https://docs.astral.sh/uv/concepts/projects/sync/)。
暂不照搬大型项目的多服务部署、全量 GPU CI、复杂发布机器人和大量开发依赖。

## Git 管理决策

框架代码、契约、测试、配置示例和文字设计必须进入 Git，才能审查、回滚及迁移。
原架构图、含图 DOCX/PDF、模型、秘密配置和大日志不进入 Git。
当前保持私有；是否公开和采用哪种许可证另行决定。
