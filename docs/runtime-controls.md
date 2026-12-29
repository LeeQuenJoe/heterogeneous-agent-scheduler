# 运行中调整 GPU 在途上限

看板当前能改变 `gpu.max_inflight`。它限制调度器已放行且尚未释放的 GPU 尝试数。引擎启动参数 `max_num_seqs` 和最坏情况 KV 预算保持原值。

假设已经放行两个请求。此时把上限从 2 降到 1，新规则立即生效，已有任务继续运行。第一个请求释放后在途数仍为 1，队首继续等。第二个请求释放后，队首才可能获准。后端终态未知的尝试继续占用预留。调高上限可以唤醒队列，队首仍须满足 [KV 预算](tutorials/walkthrough-t4.md#3-算一算为什么有空槽仍会等待)。

## 从看板操作

1. 使用已核验的部署参数和新目录，在 `templates` 命令后加上 `--enable-controls --initial-gpu-max-inflight 2 --gpu-max-inflight-ceiling 3`。这一组参数将初值设为 2，最高允许调到 3。只有启用采集的功能运行才支持控制。
2. 在实验机另开终端。把下面的路径替换为该次运行的实际路径。运行器与看板都要显式启用控制，否则只能读状态。

```sh
.venv/bin/python -m agent_scheduler.measurement.dashboard \
  --source /absolute/path/to/new-run/live-state.json \
  --port 18761 --enable-controls
```

3. 远程访问时，在客户端将 `SSH_HOST` 设为核验过的 SSH 别名，再转发本机端口。

```sh
ssh -N -L 18761:127.0.0.1:18761 "$SSH_HOST"
```

4. 打开 `http://localhost:18761`。任务运行期间输入范围内的正整数，点击“应用”，核对回执和生效版本。快照过期、不可用或运行已结束时，表单会停用。

## 怎样判断是否生效

[控制实现](../src/agent_scheduler/measurement/inflight_control.py)检查运行 ID、唯一请求 ID、预期版本、旋钮名和目标值。相同 ID 和内容会返回原回执。同一 ID 携带不同内容会被拒绝。字段、身份或重复请求冲突可能在写入控制事件之前就被拦截。

| 情况 | 事件和版本 |
|---|---|
| 通过校验并改变上限 | `control_requested` → `control_accepted` → `control_effective`，版本加一 |
| 请求值等于现值 | 接受并返回 `no_change`，不写生效事件，版本不变 |
| 版本过期、超出范围或准入已停止 | 拒绝且版本不变 |

输出 token 上限有独立版本。七表投影和回放保留控制事件，校验器重建在途上限与预留余额。GPU 自然排空期间，CPU 仍可按自己的约束预留。

## 接口边界

HTTP 写入仅允许本机端点、同源请求和有效会话令牌。看板只将这个旋钮转发到快照目录内固定的 `control.sock`。套接字权限为 `0600`，只在负载执行期间提供服务。凭据不写入事件日志。该接口仅供本地研究使用。

控制功能运行与[完整采集开销实验](measurement-pipeline-overhead.md)分开保存。后者不允许临时修改在途上限。
