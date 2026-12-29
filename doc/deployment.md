# 服务端部署与调优指南

推荐将 `auproxy-relay` 与 **Impostor 私服同机部署**（Linux），并通过 Nginx 在 TCP 443 端口复用 HTTPS 与 `/ws-tunnel` WebSocket 反向代理。

---

## 1. 编译 Go 中转程序

在 Linux 服务器上直接编译：

```bash
cd server
go build -o auproxy-relay ./cmd/auproxy-relay
```

或在 Windows PowerShell 中交叉编译为 Linux amd64 / arm64：

```powershell
$env:GOMODCACHE="$PWD\.gomodcache"
$env:GOCACHE="$env:TEMP\auproxy-gocache"
$env:GOOS='linux'
$env:GOARCH='amd64'
go -C server build -o bin/auproxy-relay ./cmd/auproxy-relay
```

---

## 2. 配置 `config.json` 与环境变量

复制 [config.example.json](../server/config.example.json) 至 `/etc/auproxy/config.json`：

| JSON 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `listen_addr` | `"127.0.0.1:22024"` | 监听地址（推荐仅绑定回环，由 Nginx 对外反代） |
| `ws_path` | `"/ws-tunnel"` | WebSocket 隧道静态路径（必须以 `/` 开头，不可为 `/`、含尾 `/`、`//`、`..`、`{}`、`*` 等） |
| `health_path` | `"/healthz"` | 健康检查静态路径（规则同 `ws_path`，且不可与 `ws_path` 相同） |
| `relay_token` | `""` | 可选鉴权令牌；为空时不校验 `X-Relay-Token` |
| `default_node` | `"default"` | 客户端未传 `node` 参数时使用的默认节点别名 |
| `nodes` | `{"default":"127.0.0.1:22023"}` | 节点别名到 Impostor UDP 地址的白名单映射 |
| `trust_proxy_headers` | `true` | 是否信任可信反向代理传递的 `X-Forwarded-For` / `X-Real-IP`（优先自右向左跳过可信代理取首个不可信 XFF IP；缺失或全为可信跳时才回退非可信的 `X-Real-IP`） |
| `trusted_proxy_cidrs` | `[]` | 显式可信代理网段（CIDR 列表）；留空时默认仅信任回环地址（`127.0.0.1` / `::1`） |
| `max_sessions` | `200` | 全局最大并发会话数 |
| `max_sessions_per_ip` | `32` | 单客户端 IP 最大并发会话数（适应校园网/公司 NAT 共享出口，建议与 Nginx `limit_conn` 同步） |
| `resume_grace_seconds` | `45` | WS 异常断开后保留会话的宽限秒数（从未收到客户端流量的空连接上限自动缩至 `5s`；`<= 30s` 时启动日志会输出告警） |
| `idle_keepalive_seconds` | `2` | 真正空闲时的 `ACK` + WS `Ping` 保活间隔（秒；必须 `< read_timeout_seconds` 且 `< 6s`，避免触发客户端 `6s` 看门狗） |
| `read_timeout_seconds` | `10` | WS 读超时（秒） |
| `write_timeout_seconds` | `10` | WS 写超时（秒） |
| `replay_max_frames` | `1024` | 单会话有序帧重放缓冲最大帧数 |
| `replay_max_bytes` | `524288` | 单会话有序帧重放缓冲最大字节数（512 KB） |
| `unreliable_queue_size` | `16` | 单会话 `0x00` 不可靠队列容量（弱网环境下可调小至 `4~8`） |
| `unreliable_ttl_ms` | `200` | `0x00` 不可靠包在队列中的最大存活毫秒数（出队超期直接丢弃；`0` 表示禁用） |
| `drop_unreliable_on_congestion` | `true` | 是否启用 `0x00` 不可靠包断连丢弃、队列淘汰、TTL 过期与拥塞感知丢弃 |
| `shutdown_drain_seconds` | `0` | 收到首次 `SIGTERM`/`SIGINT` 时的优雅排空上限秒数（`0` 表示立即发 `CLOSE(4)` 关闭；如设 `600` 则拒绝新会话并最多等待 10 分钟让现有对局结束，二次信号立即强关） |
| `log_packets` | `false` | 预留调试开关 |

> 服务端启动时采用严格 JSON 解析（`DisallowUnknownFields`），拼错字段名（例如把 `relay_token` 拼错）会直接报错拒绝启动；同时会校验静态路由路径规范（避免 Go 1.22 `ServeMux` 模式冲突或重定向）、`ws_path != health_path`、`idle_keepalive_seconds < read_timeout_seconds`、`idle_keepalive_seconds < 6`、`unreliable_ttl_ms >= 0`、`shutdown_drain_seconds >= 0` 以及节点 UDP 地址可达性（带 3s 超时、优先选 IPv4 避免 `localhost` 解析到 `::1`）。若 Nginx 前还有多层可信代理/CDN，请在 `trusted_proxy_cidrs` 中完整列出各跳代理网段；服务端会优先从 `X-Forwarded-For` 自右向左跳过可信代理获取真实客户端 IP，避免外层代理覆盖 `X-Real-IP` 导致误触发 `429`。

### 环境变量覆盖（优先级高于 JSON）

| 环境变量 | 对应字段 | 格式示例 |
| --- | --- | --- |
| `AUPROXY_LISTEN` | `listen_addr` | `127.0.0.1:22024` |
| `AUPROXY_TOKEN` | `relay_token` | `your-random-token` |
| `AUPROXY_DEFAULT_UDP` | `nodes[default_node]` | `127.0.0.1:22023` |
| `AUPROXY_NODES` | `nodes` | `default=127.0.0.1:22023,hk=127.0.0.1:22025` |
| `AUPROXY_TRUST_PROXY_HEADERS` | `trust_proxy_headers` | `true` / `false` |
| `AUPROXY_SHUTDOWN_DRAIN_SECONDS` | `shutdown_drain_seconds` | `600` |

### 健康检查端点 `/healthz`

返回 HTTP `200` 与 JSON 快照（建议仅允许 `127.0.0.1` / `::1` 访问；优雅排空期间 `status` 变为 `"draining"` 且 `draining` 为 `true`）：

```json
{
  "status": "ok",
  "draining": false,
  "active_sessions": 3,
  "total_created": 12,
  "total_resumed": 2,
  "dropped_unreliable": 48,
  "replay_evicted": 0,
  "nodes": {
    "default": "127.0.0.1:22023",
    "hk": "127.0.0.1:22025"
  }
}
```

---

## 3. 部署 `systemd` 服务

使用仓库中的 [deploy/systemd/auproxy-relay.service](../deploy/systemd/auproxy-relay.service)：

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin auproxy
sudo mkdir -p /opt/auproxy /etc/auproxy
sudo cp auproxy-relay /opt/auproxy/
sudo cp config.json /etc/auproxy/config.json
sudo chown -R auproxy:auproxy /opt/auproxy /etc/auproxy

sudo cp deploy/systemd/auproxy-relay.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now auproxy-relay
sudo systemctl status auproxy-relay
```

该 unit 默认启用 `LimitNOFILE=65536`、`KillMode=mixed`、`GOMEMLIMIT=200MiB`、`MemoryHigh=256M`、`MemoryMax=384M`（防止极端重放缓冲膨胀连带触发 OOM 影响同机 Impostor）、`NoNewPrivileges`、`ProtectSystem=strict`、`PrivateTmp`、`CapabilityBoundingSet=` 与 `RestrictAddressFamilies` 安全加固。停机时（`SIGTERM`）会先将状态切为 draining（新连接返回 `503`，已有会话在 `shutdown_drain_seconds > 0` 时可继续对局并恢复；请按需在 unit 中调大 `TimeoutStopSec`），最终并发向剩余会话发送 `CLOSE(reason=4)` 并等待 HTTP `Shutdown` 完成。建议避免在对局高峰期直接 `systemctl restart`。

---

## 4. Nginx 反向代理与低延迟 TLS 调优

参考 [deploy/nginx/auproxy.conf](../deploy/nginx/auproxy.conf)，部署时务必检查以下要点：

1. **确认引入配置目录**：在 `/etc/nginx/nginx.conf` 的 `http { ... }` 块内确保存在：
   ```nginx
   include /etc/nginx/conf.d/*.conf;
   ```
   否则放在 `/etc/nginx/conf.d/auproxy.conf` 中的 `server` 块不会生效（端口将直接 `Connection refused`）。若仅将 `location /ws-tunnel` 片段合并至已有 `server` 块，请务必在 `http {}` 保留 `limit_conn_zone $binary_remote_addr zone=auproxy_conn_per_ip:10m;`（或移除 `limit_conn` 指令）。
2. **禁止 HTTP/3（QUIC/UDP）**：`/ws-tunnel` 必须走 **HTTP/1.1 Upgrade over TCP**，否则 UDP 受限环境仍会断线。
3. **关闭代理缓冲与禁用 Nagle**：
   - `proxy_buffering off;`
   - `proxy_request_buffering off;`
   - `tcp_nodelay on;`
4. **低延迟 TLS 调优**（已内置于示例配置）：
   - `ssl_protocols TLSv1.2 TLSv1.3;`
   - `ssl_buffer_size 4k;`（从默认 `16k` 调小，降低丢包时小游戏包等待大 TLS 记录重组解密的队头阻塞）
   - `ssl_session_cache shared:auproxy_ssl:10m;`
   - `ssl_session_timeout 1d;`
   - `ssl_session_tickets on;`（复用 TLS 会话，显著缩短断线无感重连握手 RTT）
5. **连接与握手限流、超时**：配合 `limit_conn auproxy_conn_per_ip 32;`、`limit_req zone=auproxy_handshake_per_ip burst=20 nodelay;`、`proxy_read_timeout 60s;`、`proxy_send_timeout 60s;`（兼顾校园网 NAT 共享出口并发与防握手刷爆）。
6. **中转域名建议仅配 A 记录（IPv4-only）**：游戏客户端运行在 `.NET 6`（无 Happy Eyeballs 并发回退）；若中转域名同时配了 AAAA 记录而玩家侧 IPv6 不通（校园网常见），会导致每次建链卡顿到超时。建议中转域名仅配 IPv4 A 记录或单独提供纯 IPv4 子域名。
7. **避免未关闭缓冲的中间 CDN**：不要对 `/ws-tunnel` 套用会缓冲 WebSocket 流或强制压缩的代理层。

校验并热重载：

```bash
sudo nginx -t && sudo nginx -s reload
ss -tulnp | grep -E '443|22024'
curl -fsS http://127.0.0.1:22024/healthz
```

---

## 5. Linux 内核 TCP 弱网优化

应用 [deploy/sysctl/99-auproxy-bbr.conf](../deploy/sysctl/99-auproxy-bbr.conf)：

```bash
sudo cp deploy/sysctl/99-auproxy-bbr.conf /etc/sysctl.d/
sudo sysctl --system
sysctl net.ipv4.tcp_congestion_control net.ipv4.tcp_slow_start_after_idle
```

关键参数说明：
- `net.core.default_qdisc = fq` 与 `net.ipv4.tcp_congestion_control = bbr`：提升轻中度丢包下的吞吐与延迟表现。
- `net.ipv4.tcp_slow_start_after_idle = 0`：避免开会/大厅静默期结束后恢复移动时重新慢启动。
- `net.ipv4.tcp_notsent_lowat = 16384` 与收紧 `net.ipv4.tcp_wmem = 4096 32768 524288`：抑制本机 Nginx 与公网的 TCP 未发送队列膨胀（Bufferbloat），让背压及时传导至应用层 `0x00` 丢弃策略（若同机还跑大流量下载服务，可适当放宽 `tcp_wmem` 第 3 项，同时保留 `tcp_notsent_lowat`）。
- `net.core.rmem_max` / `wmem_max = 16777216`：避免突发同步包在回环 UDP 溢出。

---

## 6. Impostor 同机部署注意事项

1. **切勿在 Impostor 中按 IP 封禁 `127.0.0.1`**：所有走中转的玩家在 Impostor 看来均来自 `127.0.0.1`。真实 IP 审计、并发限制与封禁应在 Nginx 层（`limit_conn` / `X-Real-IP`）和 `auproxy-relay` 层实施。
2. **把 `127.0.0.1` 加入反压测 / iptables 限速白名单**，防止多人同时通过中转进入房间时被误拦截。
3. **防火墙放行**：仅需对外放行 Nginx HTTPS 端口（如 TCP `443`）；`auproxy-relay` 端口（如 `22024`）与 Impostor 仅内网/回环访问即可（若普通玩家仍直连 Impostor，则保留原 UDP 端口开放）。
