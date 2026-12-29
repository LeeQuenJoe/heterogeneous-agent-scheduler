# 工作流统一调度接口与文档分析

默认命令使用文档导读。传入 `--app review-v1` 可运行条件审阅。参见[应用接口](agent-interface.md)和[浏览器实验台](lab.md)。

## 接口设计

LangGraph 管理节点、动态分发和汇合。每个工作流实例持有一个绑定任务身份的调度会话。节点通过 `await scheduler.submit(request)` 提交操作，调用方无需指定设备、服务端口或资源池。等待结束时返回业务产物和硬件 ExecutionRecord。工作流在未取得成功回执时终止，采集器只保存证据。调度层把成功事件编号附在子操作上，便于离线核对。

| 业务节点 | 逻辑类型 | 执行池 | 七表 kind | 产物 |
|---|---|---|---|---|
| parse | cpu | cpu-main | cpu | 原文摘要指纹和各段起止位置 |
| summarize | llm | llm-main | gpu | 指定段落的摘要 |
| review | llm | llm-main | gpu | 全文条件审阅 |
| reduce | llm | llm-main | gpu | 按原文顺序合并的报告 |

每次运行的任务 ID 含随机 UUID。操作 ID 由任务 ID 与唯一节点实例名组成。请求包含节点名、动作、父操作 ID、有序输入和输出上限。当前只接收 attempt_id 为 0 的首次尝试。调度器拒绝重复操作和缺少成功确认的依赖。CPU 操作使用一个工具槽，限一核和 128 MiB。LLM 依据实际 token ID 数与输出上限，按 KV 块取整，沿用现有在途限制和 2,048 token 预算。执行端口核验实例。模板保留原有 gpu 字段。

## 失败与恢复

单次任务到期或调用方取消时，调度会话请求全局停止，禁止新准入，等待已经提交的操作收尾。CPU 工具按服务的 12 秒上限清理，推理请求有单独时限。停止请求本身不能证明后端已结束。未知时保留预留，不自动重试，沿用[终态契约](decisions/0002-operation-lifecycle.md)。

初始清单仅声明解析。CPU 返回后，调度器在派发前一次性写入本轮应用声明的后续依赖，并原子替换清单。中断时依据磁盘清单和事件日志识别未决项。未完成展开的运行只能恢复到已知阶段。首次实现支持离线审计，不支持断点续跑。


## 运行首个应用

[LangGraph 的分发与汇合模式](https://docs.langchain.com/oss/python/langgraph/workflows-agents)通过 Send 为每一段建立独立的摘要节点实例。节点可同时就绪。默认 GPU 在途上限为 1，请求经现有准入队列依次执行。汇总按原文段号排序，同时接收分段摘要和原文用于核对。模型只处理文本，不执行文档中的命令。

输入限可留存的 UTF-8 文本或 Markdown，最多 12,000 字节。CPU 工具优先按段落和句子边界切分，每段最多 480 个字符，最多八段。拒绝空白输入与模型控制分隔符。分段和汇总分别预留最多 160、512 个输出 token。加载同一模型目录中的 tokenizer.json，对完整 Qwen2.5 对话格式分词并提交实际 ID。每次输入和预留输出合计不得超过 2,048。即使字节数合格，汇总也可能超出上下文上限。此时任务失败，不会静默删段。生成被截断时保留执行回执并将任务标为失败。

使用独立输出目录和已核验的 Linux 或 WSL 环境。先按[实机规范](owned-gpu-smoke.md)确认设备、启动域、空闲端口、模型目录指纹和工具环境。运行器核对指纹与设备。功能验证要求启动温度不超过 65°C，运行中达到 90°C 就停止。计时从进入工作流开始，120 秒超时，单次推理请求限 30 秒。使用常驻指标进程和请求追踪。原文、提示词、模型回复及本机标识保存在实验目录，默认关闭 LangSmith 跟踪，请勿公开原始目录。

```sh
uv sync --locked --extra workflow
uv run --locked --extra workflow python -m unittest discover -s tests -p test_workflow.py -v
VLLM_USE_FLASHINFER_SAMPLER=0 uv run --locked --extra workflow python -m agent_scheduler.workflow \
  docs/measurement-pipeline-overhead.md "$OUT/run" --vllm "$VLLM" --model "$MODEL" \
  --cuda-home "$CUDA_HOME" --expected-boot "$BOOT_ID" --gpu-uuid "$GPU_UUID" \
  --model-sha256 "$MODEL_SHA256" --port "$PORT"
uv run --locked --extra workflow python -m agent_scheduler.workflow.verify "$OUT/run" --model "$MODEL"
uv run --locked --extra workflow python -m agent_scheduler.measurement project "$OUT/run" "$OUT/tables"
uv run --locked --extra workflow python -m agent_scheduler.measurement replay "$OUT/run" "$OUT/replay"
```

在 report.md 阅读模型输出。artifacts.json 按段保存原文、摘要和操作编号。verify 复核 CPU 分段、动态声明、成功回执、原始响应和每次请求的 token ID。它能检查模型实际收到什么，报告内容是否准确仍需对照 source.md。只在运行和产物复核均通过时使用报告。遇到中断应查看 failure.json、validation.json 和账本，检查未决项，保留该目录。

单篇实机输出属于 langgraph_document_v1，不并入 T1–T4 数据集或采样开销实验。工作流的分支数量由文本决定，当前没有模型自主选工具的循环。

## 多个文档共用资源

将上面的单篇运行命令改用空输出路径，追加以下参数。默认先登记所有到达，再启动各自的图。另一次运行可以加上 `--interval-ms 600`。每篇按相对于批次起点的目标偏移投递。事件循环忙时会推迟投递，回放采用实际到达事件。

```sh
--also docs/decisions/0002-operation-lifecycle.md --also docs/replay.md
```

每批最多八篇，使用独立的 langgraph_document_batch_v1 标记。运行器先保存所有解析操作和输入指纹，再在同一事件循环中启动多个图。每个图有一个 Session，只认本任务的节点和成功回执。expand 在两个异步等待点之间完成清单追加与原子替换，保留其他图的声明。按命令行顺序在 task-01、task-02 等目录下核对原文、摘要和报告。单个任务失败会停止整批新准入，运行中可能已有部分报告落盘。

所有图共享 CpuGate 和 InflightControl。解析默认争用单个 CPU 槽，推理按操作排队，默认每次只允许一个请求在途。等待的调用记录 wait，取得资源时用 wake 引用 wait 和触发它的 release。一个文档的所有分段可能连续排在前面。即使其最后一段已经返回，汇总也要排到其他已就绪的请求后面。CPU 与推理可以同时在途。可以单独启用按文档轮转，详见下文。

先执行前述 verify、project 和 replay。以下命令把验证通过的运行转换为本地网页。需要对照时重复传入 `--pair` 和两个路径。页面包含输入文件名与计时数据，不包含原文、模型回答或主机身份。

```sh
python scripts/document_replay.py --pair "$OUT/run" "$OUT/replay" "$OUT/playback.html"
```

先点“定位重叠”，再看两条在途记录。点“下一次唤醒”查看释放方和被唤醒的调用。事件编号对应同轮 events.jsonl 中的 seq。实色条从发送到终态确认，含启动与通信成本。工具的 cgroup 记账覆盖退出前的采样窗口。vLLM 的阶段耗时不能直接放到同一根时间轴上，两条实色区间重叠也无法证明两块硬件在同一瞬间执行计算。

## 比较不同并发设置

在上面的多篇命令后追加 `--reference-dir docs`，让 CPU 工具在独立 cgroup 中完成解析和相关段落检索。启动时读取目录下的 Markdown 文件，排除三份输入文档，保存完整的 references.json 和指纹。只传入允许留存的目录。序列化后的参考资料最多 256,000 字节。每个分段先用连续相同字符块筛选候选，再对前 48 个候选做字符级局部对齐。相同字符加 2 分，替换、插入和删除各扣 1 分，局部得分最低为零。每段最佳匹配的摘录、文件名、行号和得分保存在 related.json。没有候选时匹配值为空。检索结果用于对照原文，单独交付，不改变推理输入。词面重合可能来自命令或文件名，不能据此判定语义相关性。

每次用新的输出目录。四组都固定 2,048 token 的调度预算，CPU 槽位各限一核和 128 MiB。默认值对应 A 组。命令行选项控制整次运行，不能在中途改组。

| 组 | --cpu-slots | --gpu-slots | --order | 要观察的变化 |
|---|---:|---:|---|---|
| A | 1 | 1 | fifo | 单槽基线 |
| B | 1 | 2 | fifo | 增加调度器在途上限 |
| C | 2 | 2 | fifo | 允许两个工具并行解析和检索 |
| D | 2 | 2 | round_robin | 改变 GPU 请求的准入顺序 |

轮转从输入清单的第一篇开始。每次放行后，下一次优先考虑下一篇有就绪调用的文档。同一篇内保留提交顺序。选中的请求若放不进剩余 KV 预算，后面的小请求也等待。对照时要从回放检查实际放行顺序，因为 CPU 完成顺序决定哪些文档已经就绪。

`--engine-seqs 1` 是兼容默认值。它允许第二个请求提前到达服务，但引擎每次只运行一个序列。使用 `--engine-seqs 2` 时，独立启动另一套部署并记录新的 deployment_key。每个部署分别运行 A 至 D。调度器的在途上限、引擎的序列上限和某一时刻采到的 running 数是三个量。比较中先固定部署，再看相邻两组。不同部署不能共用旧独跑分母。

在 Bash 中按 A、B、C、D 顺序为每个部署传入四个 `--pair`。网页按引擎上限分开显示，同一组的横轴从第一篇实际到达开始。要复核历史实验，请用本轮冻结的参考目录，修改任何 Markdown 文件后都应重查参考资料指纹。

```sh
args=()
for deployment in single double; do
  for group in A B C D; do
    args+=(--pair "$OUT/$deployment/$group" "$OUT/$deployment/$group-replay")
  done
done
python scripts/document_replay.py --matrix "${args[@]}" "$OUT/compare.html"
```

上方绿色条是工具收到放行后开始工作到交付计算结果的窗口，包含读取输入的时间。蓝色条从发送推理请求到收到终态确认。重叠按两类窗口交集的并集计算，同一时刻只记一次。下方详情保留工具启动和收尾。引擎读数只使用游标前已收到的样本，标出从采集结束到游标经过的时间。紫点表示收到 running 为 2 的样本，橙点表示引擎在排队。周期采样可能漏掉短请求。检测不到并发运行时，应另查启动参数和引擎排队耗时。即使原文和分段输入完全一致，生成的摘要也可能不同。对照前要核对实际 token 数以及汇总提示词。
