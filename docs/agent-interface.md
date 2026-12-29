# 文档 Agent 应用接口 v1

在实验台选择应用，决定了每篇文档将执行哪些操作。调度会话负责判断操作何时可以执行。以一篇分成三段的原文为例，选择「文档导读」会产生一次解析、三次摘要和一次汇总。选择「条件审阅」时，应用会在同一次解析之后直接提交全文，要求模型提取条件并引用原文。

| 应用标识 | 任务模板 | 解析后声明的节点 | 输出 |
|---|---|---|---|
| `document-v1`，默认 | `document_analysis` | 每段一个 `chunk_i`，随后是依赖全部分段的 `report` | 分段摘要与中文导读 |
| `review-v1` | `document_review` | 只声明依赖 `parse` 的 `review` | 条件说明与原文引文 |

两种应用使用同一套 CPU 解析工具和 vLLM 服务。浏览器的使用方法见[实验台](lab.md)，命令行参数和实机前置条件见[工作流](workflow.md)。原命令不加参数仍运行导读，加上 `--app review-v1` 就会运行审阅。

## 组件和依赖

[![应用接口 UML 组件图](assets/agent-interface.svg)](assets/agent-interface.svg)

[PlantUML 源文件](assets/agent-interface.puml)中的虚线箭头从使用方指向依赖项。应用仅依赖调度协议，只有运行器会构造绑定硬件实例的 Session。

## 怎样接入一个应用

在 [apps.py](../src/agent_scheduler/workflow/apps.py) 注册一个不可变的 Application。可以从 [review.py](../src/agent_scheduler/workflow/review.py) 开始，参照 [document.py](../src/agent_scheduler/workflow/document.py) 实现分支汇合。应用代码随仓库发布，注册表拒绝重复标识或重复模板。应用和调度器运行在同一个 Python 进程中，接入代码需要经过审查。

| 成员 | 签名或类型 | 要满足的约定 |
|---|---|---|
| key、title、template | 三个字符串 | 依次用于调用和版本识别、界面展示、任务表分组。更改行为时保留旧版并登记新标识 |
| run | `async (source: str, scheduler: Scheduler) -> State` | 用 LangGraph 编排。返回 chunks、summaries、report。启用参考资料时还要返回 related |
| plan | `(count: int) -> list[Node]` | 按声明顺序返回解析以后的节点。父节点要先出现，名称在任务内唯一 |
| expected | `(chunks: list[str], outputs: list[str]) -> Request` | 根据原文分段和已经核实的回复还原下一条请求。回复按声明顺序排列，和完成顺序无关 |

以下是条件审阅的核心调用。调度器启动前已经把根节点 `ROOT` 写进运行清单。

```python
import json

from agent_scheduler.workflow import review
from agent_scheduler.workflow.document import ROOT, split
from agent_scheduler.workflow.scheduler import Request, Scheduler


async def review_once(source: str, scheduler: Scheduler) -> str:
    result = await scheduler.submit(Request(ROOT, source))
    chunks = split(source, json.loads(result.value))
    scheduler.expand(review.plan(len(chunks)))
    reply = await scheduler.submit(review.expected(chunks, []))
    return reply.value
```

正式入口通过 LangGraph 执行上述两步，并保存完整状态。审阅只有末次回复，因而它的 summaries 是空列表。增加应用后，至少用同一份多段文本对照实际请求和 expected，检查父节点、提示词、输出上限以及汇合顺序。可运行 [接口测试](../tests/test_application_lab.py) 和 [调度测试](../tests/test_workflow.py)。

## 应用能调哪些接口

[Scheduler](../src/agent_scheduler/workflow/scheduler.py) 为每篇文档建立独立会话。同一批次共享 CPU 槽、GPU 准入队列、KV 预算和停止信号。

| 操作 | 成功时发生什么 | 拒绝条件与影响 |
|---|---|---|
| `expand(nodes: list[Node]) -> None` | 校验全批声明，原子替换 manifest.json，再更新内存计划 | 空列表、重名、缺父节点、重复依赖或停止后扩展会抛出 ValueError |
| `await submit(request: Request) -> Result` | 等待资源，执行并核验回执，把结果加入当前会话的成功记录 | 缺少成功父回执、节点未声明或会话已停止会抛出 RuntimeError。重复提交、尝试编号或预算不合法会抛出 ValueError |
| `cancel() -> None` | 设置整批共享停止信号，阻止新准入 | 已发出的操作需要继续核对终态。取消没有提供资源释放证据 |

- Node 包含 name、action、kind 和 parents。name 必须是合法 Python 标识符，parents 是本任务内的节点名元组。当前 CPU 只接受 parse。模型操作在接口中使用 llm，在运行清单中沿用 gpu。
- Request 包含 node、content、max_tokens 和 attempt_id。首版只接受尝试 0。CPU 的 max_tokens 为 0。模型输入按部署的分词器计数，输入与声明输出之和不得超过 2,048。分段摘要最多生成 160 个 token，汇总和审阅最多生成 512 个。
- Result 包含实际文本 value、硬件回执 record 和终态事件编号 end_event_id。会话检查操作编号、尝试、任务、执行池、实例、终态和确认时间。每次提交前都要等所有父调用成功确认。应用不能根据客户端返回时间推断依赖已经满足。
- 每篇进入工作流后的时限为 120 秒。异常时运行器发出停止信号，等待已启动的执行任务收尾。未知终态遵循[核销契约](decisions/0002-operation-lifecycle.md)。执行失败的批次不能用于正常对照。

## 一次审阅如何通过验收

```mermaid
sequenceDiagram
    participant A as 条件审阅
    participant S as 调度会话
    participant C as CPU 工具
    participant G as GPU 准入与执行
    participant V as 应用验证器
    A->>S: submit(parse, 原文)
    S->>C: 等待槽位并解析
    C-->>S: 返回分段和执行回执
    alt 父调用确认成功
        S-->>A: 返回解析结果
        A->>S: expand(review 依赖 parse)
        A->>S: submit(review, 全文)
        S->>G: 核对父回执后等待 GPU 槽和 KV 预算
        G-->>S: 返回模型响应和执行回执
        S-->>A: 返回审阅文本
        A-->>V: 运行器保存原文、声明、请求和产物
        V->>V: 重建请求并核对 token、回执和最终报告
    else 父调用终态未知
        S-->>A: 返回异常，阻止子调用
        Note over S,C: 保留预留，等待新的有效证据
    end
```

[验证器](../src/agent_scheduler/workflow/verify.py) 会检查原文指纹、CPU 解析结果、调用清单、依赖、模型请求与实际回复、硬件回执、追踪和账本清理。运行清单新增 application，历史记录缺少此字段时按 document-v1 读取，并检查模板是否匹配。比较四组实验时也要核对应用版本。验证器无法判断模型对原文的理解是否准确，读者应逐条核对引用。

## 扩展边界

首版支持 1 至 8 篇 UTF-8 文档，每篇最多 12,000 字节。解析结果限 1 至 8 段。字节限制通过后仍可能超出模型上下文，尤其是直接提交全文的审阅。首版每批共用一个应用版本，依赖结构须能由分段数还原，末次模型回复作为报告，其余回复按序写入 summaries。引入任意工具、跨任务依赖、按模型回复改变拓扑或多次尝试时，需要一起扩展执行端口、清单和验证逻辑。
