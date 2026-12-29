# AUProxy v1 协议规范

AUProxy v1 是运行在 **WebSocket BinaryMessage** 之上的大端（Big-Endian）二进制隧道协议，客户端（`client/AUProxy.Core/Protocol/TunnelProtocol.cs`）与服务端（`server/internal/protocol/frame.go`）逐字节兼容。

---

## 1. WebSocket 握手

### 请求地址与查询参数

```text
wss://<host>[:<port>]/ws-tunnel?node=<nodeAlias>&sid=<hexId>&last_ack=<uint32>[&resume=1]
```

| 参数 | 必填 | 格式/范围 | 说明 |
| --- | --- | --- | --- |
| `node` | 否 | 字符串 | 目标 Impostor 节点别名；留空时使用服务端 `default_node`；不在服务端 `nodes` 白名单中返回 `400` |
| `sid` | 是 | 16~64 位十六进制 | 客户端生成的随机会话 ID（客户端默认 32 位小写 hex，即 16 字节随机值） |
| `last_ack` | 否 | `uint32` 十进制 | 客户端已收到的最大服务端有序帧序号（首次连接为 `0`，重连时传本地已确认最大值） |
| `resume` | 否 | `0`/`1`/`true`/`false` | 显式恢复意图；客户端重连时传 `resume=1`。若服务端不存在对应活跃会话，将**拒绝新建孤儿会话**并直接返回 `410 Gone` |

### 请求 HTTP 头

| 请求头 | 必填 | 说明 |
| --- | --- | --- |
| `X-Protocol-Version` | 推荐 | 协议版本号，当前固定为 `"1"`；不匹配返回 `400` |
| `X-Session-Secret` | 是 | 16~64 位十六进制会话密钥，用于恢复会话时防止 `sid` 被劫持（服务端恒定时间比对） |
| `X-Relay-Token` | 视配置 | 当服务端配置了非空 `relay_token` 时必填，必须完全匹配 |

### 握手 HTTP 错误码

| 状态码 | 原因 | 客户端处理 |
| --- | --- | --- |
| `400 Bad Request` | 协议版本不支持、未知 `node`、`last_ack` / `resume` 非法、`sid`/`secret` 格式非法、恢复时 `node` 与原会话不一致 | 永久性错误，停止重试并记录完整错误链 |
| `401 Unauthorized` | `X-Relay-Token` 缺失或错误 | 永久性错误，停止重试 |
| `403 Forbidden` | 恢复已有 `sid` 时 `X-Session-Secret` 不匹配 | 永久性错误，停止重试 |
| `410 Gone` | 携带 `resume=1` 重连但会话已不存在或宽限期已过 | 永久性错误，立即失败且不会新建孤儿会话 |
| `429 Too Many Requests` | 超过服务端 `max_sessions` 或 `max_sessions_per_ip` | 临时性限流，按退避策略重试至超时 |
| `503 Service Unavailable` | 服务端正在优雅停机（draining）拒绝新会话 | 首次连接按退避重试等待重启恢复；`resume=1` 重连视为永久失败立即终止（旧会话无法跨进程恢复） |

> 升级成功后若遇到并发竞态导致的配额耗尽或校验失败，服务端会通过 WebSocket Close 帧返回 `1013 (Try Again Later)` 或 `1008 (Policy Violation)`。

---

## 2. 常量与大小限制

| 常量 | 值 | 说明 |
| --- | --- | --- |
| `ProtocolVersion` | `"1"` | 协议版本 |
| `WelcomeFlagResumed` | `0x01` | `WELCOME` 帧 `flags` 位：表示成功恢复既有会话 |
| `MaxUdpPayloadSize` | `2048` 字节 | 单条 UDP 数据报最大载荷 |
| `MaxWsFrameSize` | `2064` 字节 | 单条 WebSocket 帧最大字节数（含头部与冗余余量） |
| `AckBatchThreshold` | `8` 帧 | 连续收到 8 条有序帧未发出数据时，触发独立 `ACK` |

---

## 3. 二进制帧格式（大端序）

所有帧均使用 `WebSocket BinaryMessage` 发送，首字节为帧类型 `type`。

| `type` | 名称 | 总长度 | 布局 |
| --- | --- | --- | --- |
| `0x01` | `DataSequenced` | `9 + len(payload)` | `[type:1][seq:4][ack:4][payload:1..2048]` |
| `0x02` | `DataUnreliable` | `5 + len(payload)` | `[type:1][ack:4][payload:1..2048]` |
| `0x03` | `Ack` | `5` | `[type:1][ack:4]` |
| `0x04` | `Welcome` | `6` | `[type:1][flags:1][peer_last_seq:4]` |
| `0x05` | `Close` | `2 + len(reason_text)` | `[type:1][reason:1][payload:0..2062]` |

### 字段约束

- **`DataSequenced (0x01)`**：`seq` 为单会话内从 `1` 开始单调递增的 `uint32`（`1..2^32-1`，当前不支持序号回绕；`0` 非法）；`payload` 不可为空且不超过 `2048` 字节；`ack` 为发送方已收到的对端最大有序帧序号。双端均严格校验**连续序号**（`expected_seq = cur + 1`）：若收到小于等于 `last_seq` 的重复帧则忽略载荷并回 ACK；若检测到跳号缺口，接收方绝不提交高序号载荷，服务端请求单写者发送 `CLOSE(reason=2)` 终止会话，客户端断开重连触发补发（同一序号连续缺口两次则主动发 `CLOSE(reason=2)` fail-fast 终止）。
- **`DataUnreliable (0x02)`**：用于 Hazel `0x00` 不可靠包；无 `seq` 字段，不进入重放缓冲，丢包不补发；`ack` 同样捎带发送方最新确认进度。
- **`Ack (0x03)`**：固定 5 字节；仅在批次阈值达到且无待发数据帧，或空闲保活周期到达时发出。
- **`Welcome (0x04)`**：固定 6 字节；在正常建链或成功恢复时，服务端于 WebSocket 升级完成后作为**第一帧**发出。**注意**：若升级后立即检测到重放缓冲已溢出或会话状态/身份不匹配（含并发竞态导致的过期），服务端首帧会改为 `CLOSE(0x05)`（`reason=2` 或 `reason=3`）并随后关闭连接；因此客户端必须在首帧同时接受 `WELCOME` 与 `CLOSE`。
  - 若 `flags & 0x01 == 0`：新建会话；服务端忽略旧 `last_ack`（`effective_ack = 0`），客户端将本地 `s2cLastSeq` 重置为 `0`。若客户端此前已连接（针对未识别 `resume=1` 的旧服务端兜底），客户端会发 `CLOSE(reason=0)` 清理新会话并转入 `Failed`。
  - 若 `flags & 0x01 != 0`：成功恢复会话；服务端严格校验 `clientLastAck <= LastAssignedSeq()`（不再 clamp），否则视为会话身份不匹配并以 `CLOSE(reason=3)` 关闭。
- **`Close (0x05)`**：关闭通知。已知 `reason` 取值：

| `reason` | 含义 |
| --- | --- |
| `0` | 正常关闭（客户端主动停止/退出）；服务端收到后**立即释放**对应 UDP Socket 与 IP 配额，无需等待宽限期 |
| `2` | 重放不完整 / 序列缺口（重放缓冲容量溢出或检测到 `c2s`/`s2c` 跳号缺口）；终止会话，不静默丢帧 |
| `3` | 会话状态不匹配 / 已过期（例如 `last_ack > LastAssignedSeq()`，或升级竞态窗口内会话失效） |
| `4` | 服务端停机或重启通知（`CloseAll` 并发发送）；客户端立即转入 `Failed` 不再白等重连超时 |

---

## 4. 发送优先级与 ACK 捎带规则

客户端与服务端的单写者发送循环严格遵循同一优先级：

1. **有序帧（`0x01`）**：包括断线重连后的补发帧，只要 `ReplayBuffer` 中有 `seq > sentCursor` 的帧即优先全部发出，每帧捎带当前最新 `ack`。
2. **不可靠帧（`0x02`）**：仅在没有积压有序帧时发出，并顺带捎带当前最新 `ack`。
3. **独立 `ACK`（`0x03`）**：仅当以上两类队列均空，且累计收到 `>= 8` 帧未确认（或收到重复帧需确认），或到达空闲保活周期时发送。

---

## 5. 保活、看门狗与超时时序

| 机制 | 默认值 | 作用 |
| --- | --- | --- |
| 服务端 `idle_keepalive_seconds` | `2s` | 仅真正空闲满 `2s` 无下行帧时发送 5 字节 `ACK` 二进制帧 + WebSocket `Ping` 控制帧（必须 `< 6s`） |
| 服务端 `read_timeout_seconds` | `10s` | 读超时（收到数据帧或 `Pong` 均刷新 deadline；按节流间隔更新） |
| 服务端 `write_timeout_seconds` | `10s` | 写超时（按节流间隔更新） |
| 服务端 `resume_grace_seconds` | `45s` | WS 异常断开后保留 UDP Socket 与重放缓冲的宽限期（从未收到客户端上行流量的空连接上限缩至 `5s`） |
| 客户端 `idleKeepaliveInterval` | `2s` | 客户端 `ClientWebSocket.KeepAliveInterval` 与空闲 `ACK` 周期 |
| 客户端 `idleWatchdogTimeout` | `6s` | 超过 `6s` 未收到服务端字节或写操作卡死 `3s` 时主动断开并触发重连（配合网卡变更事件 `NetworkAddressChanged` 毫秒级触发） |
| 客户端单次建链 / `WELCOME` 超时 | 首连 `5s` / 重连 `3s` / `WELCOME` `3s` | 快速失败避免单次黑洞连接耗尽 Hazel 超时窗口 |
| 客户端 `ResumeTimeoutSeconds` | `30s` | 断线重连总超时上限（可配置 `5~120s`，使用单调时钟计时） |
| 客户端重连退避 | `150ms → 300ms → 600ms → 1s → 2s` | 连续失败或短命振荡后的退避间隔 |

> **关于游戏层超时边界**：Among Us（Hazel）自身默认可靠包超时约 `5s`、Ping 超时约 `9s`（`Sent 6 pings`）。`ResumeTimeoutSeconds = 30s` 与 `resume_grace_seconds = 45s` 是隧道层保留上限，而玩家对局能否真正“无感不断线”，取决于**断线检测 + 重连恢复总耗时**能否控制在 Hazel 超时（秒级）以内。

---

## 6. 交互与断线无感重连时序

```mermaid
sequenceDiagram
    participant Game as Among Us 客户端
    participant Client as LocalUdpWssBridge
    participant Relay as auproxy-relay
    participant Impostor as Impostor UDP

    Client->>Relay: HTTP Upgrade /ws-tunnel?node=default&sid=S&last_ack=0
    Relay->>Impostor: DialUDP (固定本地 UDP 源端口 P)
    Relay-->>Client: WELCOME (flags=0, peer_last_seq=0)

    Game->>Client: UDP 握手包 (非 0x00)
    Client->>Relay: DataSequenced(seq=1, ack=0)
    Relay->>Impostor: UDP (源端口 P)
    Impostor-->>Relay: UDP 响应包 (非 0x00)
    Relay-->>Client: DataSequenced(seq=1, ack=1)
    Client-->>Game: UDP 响应包

    Note over Client,Relay: 网络闪断，TCP/WS 中断 (未发送 CLOSE)
    Relay->>Relay: detachWS，启动 45s 宽限期，保留 UDP 源端口 P
    Impostor-->>Relay: 0x00 位置包 (丢弃) + 可靠包 (缓存 seq=2,3)
    Game->>Client: 0x00 位置包 (丢弃) + 可靠包 (缓存 seq=2)

    Client->>Relay: 重连 /ws-tunnel?node=default&sid=S&last_ack=1&resume=1
    Relay-->>Client: WELCOME (flags=0x01 RESUMED, peer_last_seq=1)
    Relay-->>Client: 补发 DataSequenced(seq=2,3) (无旧 0x00)
    Client->>Relay: 补发 DataSequenced(seq=2, ack=3)
    Relay->>Impostor: UDP (仍保持原源端口 P)

    Note over Client,Relay: 玩家退出房间
    Client->>Relay: CLOSE(reason=0)
    Relay->>Impostor: 关闭 UDP Socket，立即释放配额
```
