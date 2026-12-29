# 用 SSH 打开浏览器实验台

实验台供一位实验负责人在浏览器中选择应用、配置资源、启动或停止一批任务，并查看通过验证的结果。服务在 WSL 运行，Mac 通过 SSH 本地转发连接。这里没有远程终端、通用 Python 内核、文件上传或公网登录入口。

## 在 Mac 上使用

先按下节配置并启动 WSL 服务。把下面的 SSH 别名和相对目录换成实际值。执行命令需要 Python 3、OpenSSH、OpenSSL、curl 和 Google Chrome。

```sh
python3 scripts/open_lab.py my-wsl experiments/lab/private --copy-token
```

[启动脚本](../scripts/open_lab.py)会通过 SSH 读取实验机配置和证书，建立从本机回环端口 8911（IPv4 或 IPv6）到实验机 127.0.0.1:8911的转发。它先核对证书和域名，然后在单独的 Chrome 配置中把这个域名指向本机，只为该证书的公钥设置例外。域名只在此窗口生效，脚本不会改系统信任、hosts 或公共 DNS。不要用这个临时配置浏览其他站点。

加上 `--copy-token` 会覆盖 Mac 剪贴板。把令牌粘贴到登录框，登录后清空剪贴板。不要把令牌放进 URL、截图或聊天。关闭专用浏览器进程会断开转发，WSL 上的实验仍会继续。若端口被占用，先确认是否已有窗口连接。

1. 选「文档导读」或「条件审阅」，勾选 1 至 8 篇已登记的文档。两者的调用图见[应用契约](agent-interface.md)。
2. 设置 CPU 工具槽、GPU 在途上限、vLLM 序列上限和排序方式。这些选项对整轮有效。点击「启动实机实验」后，服务会新建证据目录并启动独立推理进程。GPU 高于 65°C 时拒绝进入，运行期间保留 90°C 停止保护。
3. 等状态变成「已验证」，再点「查看」。运行记录里的用时包含启动、预热、清理与复核。时间轴只展示各次调用从就绪至结束的经过时间，蓝条不能解释为 GPU 内核独占时间。
4. 要中止当前运行，点击「请求停止」。运行器检查本轮 STOP 文件并设置停止信号。加载模型、阻塞调用或进程回收可能延迟响应。应通过 raw/cleanup.json 和终态证据确认清理结果。已进入复核的实验不再接受停止请求。

## 在实验机启动服务

先按[工作流准备说明](workflow.md)核对 GPU、模型、CPU 工具池和命令行参数。只登记允许用于推理和留存的本地文件。创建新的私有目录，保留目录和运行日志在 Git 之外。以下示例使用相对于用户主目录的 experiments/lab/private，域名以实际持有的子域替换。

```sh
uv sync --locked --extra workflow
umask 077
LAB="$HOME/experiments/lab/private"
mkdir -p "$LAB"
HOST=lab.example.org
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -days 14 -subj "/CN=$HOST" -addext "subjectAltName=DNS:$HOST" \
  -keyout "$LAB/key.pem" -out "$LAB/cert.pem"
```

将以下结构填入该目录的 config.json。host 要和证书一致。使用绝对路径，保留经核验的启动域、设备和模型指纹。重启后先重新核对身份，避免自动接受更换后的设备。

```json
{
  "host": "lab.example.org",
  "documents": ["/absolute/path/to/document.md"],
  "vllm": "/absolute/path/to/bin/vllm",
  "model": "/absolute/path/to/model",
  "cuda-home": "/absolute/path/to/cuda",
  "expected-boot": "<verified-boot-id>",
  "gpu-uuid": "<verified-gpu-uuid>",
  "model-sha256": "<verified-model-fingerprint>",
  "port": 18599
}
```

运行 `uv run --locked --extra workflow python -m agent_scheduler.lab "$LAB"`，保持该进程存活。服务只监听回环地址，每次重启重新生成 token 文件。证书过期后须重新签发并重启服务。前台服务退出前先确认批次已结束。实验台启动的子进程固定使用 `VLLM_USE_FLASHINFER_SAMPLER=0`，该值进入部署指纹。

## HTTP 接口与证据

[服务实现](../src/agent_scheduler/lab.py)校验 Host。API 使用 `Authorization: Bearer <token>`。POST 还要求同源 Origin、application/json 和至多 2,048 字节的请求体。服务端只接受清单中的文档序号和下列选项。

| 请求 | 参数和结果 |
|---|---|
| GET /api/state | 返回应用、文档名、当前运行编号和最近 30 轮状态 |
| POST /api/run | 传入下方完整对象。docs 是从 0 开始的无重复序号。三个并发值只能是整数 1 或 2，order 支持 fifo 或 round_robin。返回 202 和本轮 id |
| POST /api/stop | 只接受当前运行的 id，例如 `{"id":"run-123"}`。202 表示已收到停止请求 |
| GET /api/result/{id} | 仅返回已验证的报告、任务顺序、调用时间和事件、依赖计数 |

```json
{"app":"review-v1","docs":[0],"cpu":1,"gpu":1,"engine":1,"order":"fifo"}
```

参数错误返回 400，令牌不匹配返回 401，来源不符返回 403，未找到资源返回 404，已有运行或状态冲突返回 409，长度越界返回 413。

同一服务只接受一批任务。每轮在私有目录内生成独立的 run-* 目录。state.json 记录选择与阶段，console.log 保存诊断信息，raw/ 保存原始证据。只有工作流、应用复核、project/ 七表和 replay/ 回放全部完成，状态才是 verified。failed、stop_requested 和 interrupted 的证据应保留，服务重启后应先人工核对残留进程和预留。当前服务不提供跨进程互斥、多人权限隔离或断点续跑。
