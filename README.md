# AUProxy — Among Us 低门槛 UDP-over-WSS 本地代理解决方案

针对处于 **UDP 极端不友好网络环境**（运营商 UDP QoS 丢包限速、校园网/公司内网封禁 UDP）的 Among Us 玩家，通过 **BepInEx 6 (IL2CPP) 单文件插件 + Go WSS 中转服务**，将自建 **Impostor 私服** 的游戏流量安全封装进 **TCP 443 (`wss://`)**。

- **普通玩家零影响**：插件默认关闭，仅代理配置的私服域名/IP，**官方服始终直连不经过代理**。
- **低技术玩家一键使用**：只需把单个 `AUProxy.Plugin.dll` 放入 `BepInEx/plugins/`；按快捷键（默认 `F9`，可在配置中改为 `F1`~`F12`）呼出独立浮窗一键开关，或出现 `Sent 6 pings` 超时断线弹窗时一键点击开启。
- **无需驱动 / 管理员权限**：不依赖 Npcap，不启动额外 exe，绑定本机 `127.0.0.1` 随机端口通常不触发 Windows 防火墙弹窗。
- **弱网深度优化**：
  - 拥塞或短时断流时自动丢弃积压的旧不可靠位置包（Hazel `0x00`），保留可靠事件包，恢复后不瞬移回放。
  - **WebSocket 断线无感重连 + 会话帧缓存补发**：Wi-Fi 闪断或网络切换时，服务端在宽限期内保留该玩家独占的 Impostor UDP 源端口并补发未确认的可靠帧。
  - 多节点白名单路由（如 `default` / `hk`），杜绝 Open Relay 滥用。

---

## 整体链路

```text
Among Us 客户端
  └─▶ 127.0.0.1:随机端口 (UDP, 内置回环桥接)
        └─▶ AUProxy.Plugin.dll (BepInEx 6 IL2CPP)
              └─▶ wss://你的域名/ws-tunnel?node=default&sid=...&last_ack=... (TCP 443, HTTP/1.1 Upgrade)
                    └─▶ Nginx (proxy_buffering off; tcp_nodelay on; limit_conn)
                          └─▶ auproxy-relay (127.0.0.1:22024, Go, Linux BBR)
                                └─▶ 每玩家独立 UDP Socket ──▶ Impostor (127.0.0.1:22023/udp)
```

---

## 玩家端安装（1 分钟）

1. 确保游戏已安装 **BepInEx 6 (BE / IL2CPP)**（与 TownOfUs / TOHE 等任意模组包兼容，无需 Reactor）。
2. 将单个文件 `AUProxy.Plugin.dll` 放入 `Among Us/BepInEx/plugins/`。
3. 启动一次游戏生成配置文件 `Among Us/BepInEx/config/com.auproxy.plugin.cfg`，或直接分发预配置好的 `.cfg` 给玩家。
4. 在游戏内按 **`F9`**（可在配置中改为 `F1`~`F12`，或在浮窗内点击 `<` / `>` 切换）呼出独立控制浮窗，点击 **「TCP/WSS 稳定中转模式」** 一键开关并查看实时连接状态；或保持默认关闭，当连接私服出现 `Sent 6 pings` / 超时断线时，弹窗会出现 **「开启 TCP 中转」** 按钮引导一键开启。

### 客户端配置文件参考 (`com.auproxy.plugin.cfg`)

```ini
[General]
# 默认关闭；仅 UDP 不稳定玩家按快捷键呼出浮窗开启即可
Enabled = false
# 呼出/隐藏独立浮窗的快捷键（支持 F1~F12，默认 F9）
ToggleHotkey = F9
# 检测到私服 UDP 超时断线时弹窗引导一键开启
PromptOnUdpTimeout = true
# 走 WSS 中转时关闭内层 DTLS（推荐 true：WSS 已提供 TLS 加密，且可识别并丢弃拥塞的 0x00 位置包）
# 若你的 Impostor 强制要求 DTLS，请设为 false
DisableDtlsWhenProxied = true
# 拥塞或断连时丢弃过时的 0x00 不可靠位置包
DropUnreliableOnCongestion = true
# WebSocket 意外断开后保留会话并尝试无感重连的最长秒数
ResumeTimeoutSeconds = 30

[Relay]
# 中转服务 WSS 地址（推荐走 443 端口，不要走 HTTP/3）
WssUrl = wss://au.example.com/ws-tunnel
# 可选鉴权令牌（需与服务端一致）
RelayToken = CHANGE_ME_TO_A_RANDOM_STRING
# TargetServers 命中的默认节点别名
DefaultNode = default
# 需要走中转的自建 Impostor 私服域名或 IP（逗号分隔，可带端口）。未列出的官方服始终直连
TargetServers = au.example.com
# 高级多节点路由：host[:port]=>node[|wssUrl]
ServerRoutes = hk.example.com=>hk,us.example.com:22023=>us|wss://us.example.com/ws-tunnel
```

---

## 服务端部署（Impostor 同机推荐）

### 1. 编译 Go 中转程序

在 Linux 服务器上（或 Windows 交叉编译 `GOOS=linux GOARCH=amd64`）：

```bash
cd server
go build -o auproxy-relay ./cmd/auproxy-relay
```

### 2. 配置 `config.json`

复制 [config.example.json](server/config.example.json) 到 `/etc/auproxy/config.json`，按需修改 `relay_token` 和 `nodes`（白名单映射，客户端只能传节点代号，绝不能指定任意 IP/端口）：

```json
{
  "listen_addr": "127.0.0.1:22024",
  "ws_path": "/ws-tunnel",
  "health_path": "/healthz",
  "relay_token": "",
  "default_node": "default",
  "nodes": {
    "default": "127.0.0.1:22023",
    "hk": "127.0.0.1:22025"
  },
  "trust_proxy_headers": true,
  "max_sessions": 200,
  "max_sessions_per_ip": 32,
  "resume_grace_seconds": 45,
  "idle_keepalive_seconds": 2,
  "read_timeout_seconds": 10,
  "write_timeout_seconds": 10,
  "replay_max_frames": 1024,
  "replay_max_bytes": 524288,
  "unreliable_queue_size": 16,
  "unreliable_ttl_ms": 200,
  "drop_unreliable_on_congestion": true,
  "shutdown_drain_seconds": 0
}
```

### 3. 部署 systemd、Nginx 与 Linux BBR

```bash
# 创建低权限用户并放置二进制与配置
sudo useradd --system --no-create-home --shell /usr/sbin/nologin auproxy
sudo mkdir -p /opt/auproxy /etc/auproxy
sudo cp auproxy-relay /opt/auproxy/
sudo cp config.json /etc/auproxy/config.json
sudo chown -R auproxy:auproxy /opt/auproxy /etc/auproxy

# 启动 systemd 服务（参考 deploy/systemd/auproxy-relay.service）
sudo cp deploy/systemd/auproxy-relay.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now auproxy-relay

# 应用 BBR 与关闭空闲慢启动（参考 deploy/sysctl/99-auproxy-bbr.conf）
sudo cp deploy/sysctl/99-auproxy-bbr.conf /etc/sysctl.d/
sudo sysctl --system

# 合并 deploy/nginx/auproxy.conf 时，注意在 http {} 保留 limit_conn_zone 与 limit_req_zone，并把 location /ws-tunnel 加入 443 server 块
sudo nginx -t && sudo nginx -s reload
```

> **重要提醒（Impostor 私服管理员必读）**
> 1. **切勿在 Impostor 中按 IP 封禁 `127.0.0.1`**：所有中转玩家在 Impostor 眼里来源 IP 都是 `127.0.0.1`。真实玩家 IP 日志、并发限制与封禁应放在 Nginx 层（`limit_conn` / `limit_req` / `X-Forwarded-For`）和中转层。
> 2. **把 `127.0.0.1` 加入反压测 / iptables 限速白名单**，避免多人同时走中转时被误拦截。
> 3. **切勿让 `/ws-tunnel` 走 HTTP/3（QUIC/UDP）**：保持 HTTP/1.1 Upgrade over TCP 443；中转域名建议**仅配 IPv4 A 记录**避免校园网 IPv6 故障卡死首连。
> 4. **`relay_token` 不是强安全边界**：客户端 DLL 可被反编译，主要防无差别扫描；请同时保留 Nginx `limit_conn` / `limit_req` 和服务端 `nodes` 白名单。

---

## 本地构建与自动化测试

```powershell
# 1. Go 中转单元测试与编译
$env:GOMODCACHE="$PWD\.gomodcache"
$env:GOCACHE="$env:TEMP\auproxy-gocache"
go -C server test -v ./...
go -C server build -o bin/auproxy-relay.exe ./cmd/auproxy-relay

# 2. .NET 核心库、单文件 BepInEx 插件构建（首次克隆请先执行 restore，测试工程需要 .NET 8 SDK）
$env:DOTNET_CLI_TELEMETRY_OPTOUT='1'
$env:NUGET_PACKAGES="$PWD\.nuget\packages"
dotnet restore AUProxy.sln
dotnet build AUProxy.sln --no-restore -c Release

# 3. .NET 单元测试与 C# ⇄ Go 跨语言端到端集成测试（含断流无感重连、补发、0x00 丢弃与 UDP 源端口保持验证）
dotnet test client/AUProxy.Tests/AUProxy.Tests.csproj --no-restore -c Release --verbosity normal
```

编译产物：`client/AUProxy.Plugin/bin/Release/net6.0/AUProxy.Plugin.dll`（已内嵌 `AUProxy.Core` 源码，无需额外附带 `AUProxy.Core.dll`）。

---

## 完整文档

详细文档位于 [doc/](doc/README.md) 目录：

- [架构设计与性能优化](doc/architecture.md)
- [AUProxy v1 协议规范](doc/protocol.md)
- [客户端安装与使用指南](doc/client-guide.md)
- [服务端部署与调优指南](doc/deployment.md)
- [开发、构建与故障排查](doc/development.md)
