# 架构设计与性能优化

AUProxy 针对处于 **UDP 极端不友好网络环境**（运营商 UDP QoS 丢包限速、校园网/企业内网封禁 UDP）的 Among Us 玩家，提供一套零驱动、无需管理员权限、低延迟且可容忍短时断流的 **UDP-over-WSS（TCP 443）** 隧道方案。

---

## 1. 整体架构

```text
Among Us 客户端
  └─▶ 127.0.0.1:随机端口 (UDP, 内置回环桥接)
        └─▶ AUProxy.Plugin.dll (BepInEx 6 IL2CPP, 内嵌 AUProxy.Core)
              └─▶ wss://au.example.com/ws-tunnel?node=default&sid=...&last_ack=... (TCP 443, HTTP/1.1 Upgrade)
                    └─▶ Nginx (低延迟 TLS 4k 记录 + 会话复用 + proxy_buffering off + tcp_nodelay on + limit_conn)
                          └─▶ auproxy-relay (127.0.0.1:22024, Go, Linux BBR)
                                └─▶ 每玩家独立 UDP Socket ──▶ Impostor (127.0.0.1:22023/udp)
```

```mermaid
flowchart LR
    Game["Among Us 客户端"] -->|"UDP 127.0.0.1:ephemeral"| Bridge["LocalUdpWssBridge (AUProxy.Plugin.dll)"]
    Bridge -->|"WSS / TCP 443 (HTTP/1.1 Upgrade)"| Nginx["Nginx 反向代理"]
    Nginx -->|"WS 127.0.0.1:22024"| Relay["auproxy-relay (Go)"]
    Relay -->|"每玩家独立 UDP Socket"| Impostor["Impostor 私服节点"]
```

### 核心设计原则

1. **官方服零影响**：插件默认关闭；即使开启，只有命中 `TargetServers` / `ServerRoutes` 的自建 Impostor 私服会被重定向至本机回环桥接，官方服及未匹配地址始终直连。
2. **单文件分发、零外部依赖**：`AUProxy.Plugin.csproj` 直接编译链接 `AUProxy.Core` 源码（无需单独附带 `AUProxy.Core.dll`，也不依赖 Reactor、Npcap 或外部守护进程）。
3. **无驱动与免防火墙弹窗**：桥接绑定 `127.0.0.1` 临时端口（仅监听回环），通常不会触发 Windows 防火墙授权弹窗。
4. **严格节点白名单**：客户端仅通过节点别名（如 `default` / `hk`）请求目标私服，禁止传任意 IP/端口，杜绝 Open Relay 滥用。

---

## 2. 客户端重定向与三级路由匹配

插件通过 Harmony Patch 拦截 `InnerNetClient.SetEndpoint(ref string addr, ref ushort port, ref bool dtls)`：

1. 若 `ProxyEnabled` 为 `false`，仅记录本次尝试的路由（供 `DisconnectPopup` 判定是否提示开启中转），不修改参数。
2. 调用 `ProxyConfigModel.ResolveRoute(targetAddress, targetPort, regionHostHint)` 按以下三级顺序匹配：
   - **一级（精确地址匹配）**：匹配 `targetAddress`（优先带端口规则，其次仅主机规则）。
   - **二级（大区提示匹配）**：当 Matchmaker 返回裸 IP 时，使用当前 `ServerManager.Instance.CurrentRegion` 的 `PingServer` / `TargetServer` / 首台服务器地址作为 Hint，并携带真实 `targetPort` 匹配规则（无端口规则仍可匹配）。
   - **三级（非阻塞缓存 DNS 解析）**：若目标为 IP 且规则为域名，生产路径只读取 60s TTL 的 DNS 缓存（缺失或过期时触发单飞后台异步刷新并立即 fail-open 返回，绝不阻塞 Unity 主线程；配置加载与变更时也会后台预热）。
3. 回环地址（`localhost` / `127.0.0.1` / `::1`）永不代理。
4. 若 `Enabled = false` 且 `PromptOnUdpTimeout = false`，直接跳过路由匹配；若保留超时弹窗提示，仍仅做无阻塞匹配以记录 `LastAttemptedRoute`。
5. 命中规则后，启动本地 `LocalUdpWssBridge`，将 `addr` 重写为 `"127.0.0.1"`、`port` 重写为桥接随机端口；当 `DisableDtlsWhenProxied = true` 时同时将 `dtls` 置为 `false`（外层 WSS 已提供 TLS 加密，关闭内层 DTLS 可让代理识别并丢弃过时的 `0x00` 位置包）。
6. 断开连接（`DisconnectInternal` / `OnDisconnected`）或切换至非代理服务器时自动触发桥接回收。

---

## 3. 每玩家独立 UDP Socket 与断线无感重连

Impostor（Hazel/UDP）依赖玩家的 **UDP 源端口** 维护会话状态。若所有玩家共用一个上游 UDP Socket 或在重连时重建 Socket，会导致游戏房间立即掉线。

AUProxy 的解决方案：
- **一对一独占 Socket**：Go 服务端 `session.Manager` 为每个合法会话（`sid`）单独执行 `net.DialUDP("udp", nil, resolved)`，保持玩家与 Impostor 之间独立的五元组。
- **宽限期保留会话（Resume Grace Window）与快速断线感知**：当客户端因 Wi-Fi 切换或网络闪断导致 WebSocket 异常断开（未发送 `CLOSE` 帧）时，服务端调用 `detachWS` 而非立即关闭 UDP Socket，并在 `resume_grace_seconds`（默认 `45s`；从未收到过客户端上行流量的空连接上限缩至 `5s`，防止僵尸连接占满配额）内保留该会话与有序重放缓冲区。宽限回调捕获 `detachedGen`，仅在会话仍处于 detached 且代际未变化时才关闭。客户端结合 `2s` 空闲保活、`6s` 看门狗、`3s` 写卡死检测以及 `NetworkChange.NetworkAddressChanged` 网卡变更事件，尽可能在 Hazel 自身超时（可靠包约 `5s` / Ping 约 `9s`）前完成重连恢复。
- **优雅排空与停机通知**：服务端支持可选 `shutdown_drain_seconds` 优雅排空（排空期拒绝新建会话返回 `503`、允许既有会话继续与恢复，`/healthz` 返回 `status="draining"`）；强制停机时并发向全部活跃会话发送 `CLOSE(reason=4)`，客户端收到 `CLOSE(reason=4)` 或在 `resume=1` 重连遇到 `503` 时均立即失败退出，避免空等 `30s`。
- **双向序列号补发、先投递再 ACK、连续性校验与严格代际守卫**：
  - 客户端与服务端各自维护单调递增的有序帧序号（从 `1` 开始），且**均在本地/上游 UDP 写入成功后才提交序号并推进 ACK**（客户端写入失败或 `NoGameEndpoint` 时均触发重连重放，确保 `last_ack` 停在失败帧前）。
  - 客户端重连时显式附带 `resume=1`：若会话已不存在或宽限期过期，服务端直接返回 `410 Gone`（竞态升级后返回 `CLOSE(reason=3)`），绝不新建孤儿会话，即使 `last_ack=0` 也不会被误判。
  - 新建会话（`!resumed`）忽略客户端携带的旧 `last_ack`（强制从 `0` 开始）；恢复会话时严格校验 `clientLastAck <= LastAssignedSeq()`（不再 clamp），越界则以 `CLOSE(reason=3)` 拒绝并原子关闭会话，杜绝首次 `WELCOME` 丢失重试导致恢复卡死。
  - 若客户端重连后仍收到 `WELCOME(flags=0)`（例如连接未识别 `resume=1` 的旧服务端），客户端会立即发 `CLOSE(reason=0)` 清理新会话并进入 `Failed` 状态。
  - 接管检查与缓冲清理通过 `AckChecked` / `ReplayAfterCheckedInto` / `beginCloseLocked` 原子执行；双端在建链前、重连时及连接中每批发送前均检测重放溢出，一旦溢出即发送 `CLOSE(reason=2)` 并终止会话。检测到 `c2s` 序列缺口时服务端立即请求单写者发 `CLOSE(reason=2)` 终止；检测到 `s2c` 序列缺口时客户端暂缓提交并重连补发，同一序号连续缺口两次才发 `CLOSE(reason=2)` fail-fast。`/healthz` 与 `BridgeStats` 均暴露 `replay_evicted` 指标。
  - 服务端通过 `ingressMu` 串行化 `wsReaderLoop` 的所有副作用与 `AttachWS` 代际替换（固定锁序：`ingressMu -> Manager.mu -> s.mu -> replayBuf.mu / unreliableQueue.mu`），所有帧类型（含 `TypeAck`、`TypeClose` 与 `0x00`）均在临界区内先校验 `connGen`，并在直接接管时清空旧不可靠队列，杜绝旧连接在途帧污染新连接。
- **恒定时间校验与延迟原子配额迁移**：恢复既有 `sid` 时通过 `subtle.ConstantTimeCompare` 校验 `X-Session-Secret` 且验证 `node` 未变更；`Manager.sessionIPs` 作为每 IP 配额的唯一权威来源，跨 IP 迁移与 `total_resumed` 计数延后至 `AttachWS` 校验 `last_ack` 合法且非 stale 之后由 `CommitResume` 原子提交，避免被拒绝的旧恢复请求偷走配额或污染 `ownerIP`。

---

## 4. 流量分类：Hazel `0x00` 丢弃策略

当 `DropUnreliableOnCongestion = true` 且内层 DTLS 关闭时，双端根据 UDP 首字节进行分类：

| 首字节 | 语义 | AUProxy 处理 |
| --- | --- | --- |
| `0x00` | Hazel `SendOption.None`（不可靠高频位置/状态包） | 封装为 `DataUnreliable (0x02)`；不进重放缓冲；WS 断开或拥塞时（未确认可靠帧 `>= 16` 或 `>= 16 KB` 且滞留 `>= 250ms`）直接丢弃；队列满时**淘汰最旧帧、保留最新位置**；出队超过 TTL（默认 `200ms`）自动过期丢弃 |
| 非 `0x00`（含 `0x01`、`0x08`~`0x0C`、`0x14`~`0x17` DTLS） | 可靠消息、握手、Ping/Ack、DTLS 记录 | 封装为 `DataSequenced (0x01)`；进入有界 `ReplayBuffer`（默认 `1024 帧 / 512 KB`）；始终**高于不可靠包优先发送**；断线重连后按序补发 |

该策略配合服务端 `TCP_NOTSENT_LOWAT=16384` 与 `SO_SNDBUF=32KB` 背压控制，避免弱网拥塞时内核缓冲膨胀与恢复瞬间的“旧位置瞬移回放”；同时在重放缓冲容量内（默认 `1024 帧 / 512 KB`）确保会议投票、击杀、任务完成与连接保活等可靠事件零丢失；若断流或拥塞超出容量导致无法完整补发，双端会主动发送 `CLOSE(reason=2)` 并终止会话，而非静默丢帧。

---

## 5. 双端转发热路径优化

在保持 v1 二进制帧格式不变的前提下（增量扩展了 `resume=1` 查询参数、`410 Gone` 与握手后 `CLOSE(reason=2/3)`；仅接受 `WELCOME` 为首帧的早期客户端建议与服务端同步升级），客户端与服务端均已完成以下零分配与低开销优化：

### 客户端（`AUProxy.Core` / `AUProxy.Plugin`）

- **下行零拷贝零分配**：`WsReceiveLoopAsync` 复用单连接 `byte[MaxWsFrameSize + 1]` 接收缓冲（移除 `MemoryStream` 与每包 `new byte[]`），通过 `TunnelProtocol.DecodeSlice(ReadOnlyMemory<byte>)` 返回非 `ref struct` 的 `TunnelFrameSlice`，再通过 `Socket.SendToAsync(ReadOnlyMemory<byte>, ...)`（`ValueTask<int>`）直接发回游戏。
- **上行低分配与缓冲池**：`UdpReceiveLoopAsync` 复用固定接收缓冲与 `Socket.ReceiveFromAsync`；`WsSendLoopAsync` 复用单写者编码缓冲与 `TunnelProtocol.EncodeTo(Span<byte>, ...)` 以及可复用 `List<ReplayItem>`；不可靠包队列 `DroppableUnreliableQueue` 使用 `ArrayPool<byte>.Shared`（`EnqueuePooled` / `TryDequeuePooled`），避免 Unity GC 抖动。
- **环形缓冲区（O(1)）**：`ReplayBuffer` 与 `DroppableUnreliableQueue` 均采用固定容量环形数组，淘汰/确认/清理无 `List.RemoveAt(0)` 数组搬移，`GetFramesAfter` 在无回绕场景下以 O(1) 定位起点。`ReplayBuffer` 的 payload 保持独立拥有，防止并发 `Acknowledge` 时复用已释放内存。
- **消除每包定时器分配**：`WsSendLoopAsync` 用单连接可复用 `System.Threading.Timer` 触发空闲保活检查，等待路径使用无超时的 `_writeSignal.WaitAsync(ct)`，避免每包创建销毁超时定时器。
- **Windows `SIO_UDP_CONNRESET` 防护与 Socket 缓冲调大**：创建回环 UDP Socket 时在 Windows 禁用 `SIO_UDP_CONNRESET`，并在接收循环内部忽略 `SocketError.ConnectionReset` / `MessageSize`，防止游戏端临时关闭/重绑回环端口导致转发循环静默退出；读写缓冲区均调大至 `256 KB`。
- **ACK 捎带顺序优化**：写循环优先发送有序帧，其次发送待发不可靠 `0x00` 帧（顺带捎带最新 ACK），最后才在需要时发出独立 5 字节 `ACK` 帧，减少无谓的小帧与系统调用。
- **Unity 主线程非阻塞与锁自由状态查询**：`ProxySessionManager` 在常规断开/切换/重连时通过 `Task.Run` 异步 `Dispose` 旧桥接（仅 `Unload` / `ProcessExit` 同步等待），避免阻塞游戏主线程；`_activeBridge` 改为 `volatile` 无锁读取；`PingTrackerPatch` 缓存组合文本避免每帧字符串拼接；发送黑洞通过 `IdleWatchdogLoopAsync` 检测在途写超时并主动重连。

### 服务端（Go `auproxy-relay`）

- **上行零分配读取**：`wsReaderLoop` 通过 `ws.NextReader()` 将二进制消息直接读入 goroutine 复用的栈/固定缓冲 `[MaxWsFrameSize]byte`（替代每次分配新切片的 `ws.ReadMessage()`）。
- **下行复用编码与缓冲池**：`wsWriterLoop` 使用 `protocol.EncodeTo` 写入固定 `[MaxWsFrameSize]byte`；`ReplayBuffer` 与 `UnreliableQueue` 均改为固定容量环形数组（修复原切片 `items[1:]` + `[:0]` 导致的容量衰减重分配问题）；`ReplayAfterInto` 复用调用方切片；`UnreliableQueue` 使用 `sync.Pool` 复用不可靠包缓冲；`websocket.Upgrader` 启用 `WriteBufferPool: &sync.Pool{}`。
- **热路径无锁化**：`wsAttached`、`c2sLastSeq`、`unackedC2S`、`needsAck` 改为 `atomic` 操作（`recordClientSeq` 使用 CAS 循环），`s.mu` 仅用于连接附着、断开与关闭等低频生命周期操作。
- **Deadline 节流刷新**：`wsReaderLoop` 与 `wsWriterLoop` 按 `clamp(timeout/4或5, 100ms, 2s)` 节流调用 `SetReadDeadline` / `SetWriteDeadline`，大幅降低高并发下 Go netpoller 定时器堆抖动与系统调用开销。
- **ACK 捎带顺序与 UDP 缓冲调大**：与客户端一致先发不可靠包捎带 ACK 再发独立 ACK；每玩家 UDP Socket 读写缓冲调大至 `256 KB`。

### 后续可选演进

- 应用层：经真机抓包验证后，可选评估在关闭 DTLS 时对未确认窗口内的 Hazel `0x01` 重复重传包去重，以及引入向后兼容的微合包（Micro-batching）帧类型。
- 传输层：独立非复用端口场景下可选直连 TLS 监听（省去 Nginx 回环转发）。
