# 开发、构建与故障排查

本文档面向参与 AUProxy 维护与二次开发的开发者，说明目录结构、构建部署模式、测试方法、IL2CPP 避坑要点与常见问题排查。

---

## 1. 仓库目录结构

```text
AUProxy/
├── AUProxy.sln                          # .NET 解决方案
├── NuGet.Config                         # NuGet 源配置
├── README.md                            # 项目总览与快速入口
├── doc/                                 # 完整文档目录
├── deploy/
│   ├── nginx/auproxy.conf               # Nginx 反代与低延迟 TLS 调优示例
│   ├── sysctl/99-auproxy-bbr.conf       # Linux BBR 与 TCP 参数优化
│   └── systemd/auproxy-relay.service    # systemd 加固服务配置
├── server/
│   ├── cmd/auproxy-relay/main.go        # 入口程序与优雅停机
│   ├── config.example.json              # 服务端配置示例
│   └── internal/
│       ├── config/                      # 配置加载、环境变量覆盖、白名单校验
│       ├── protocol/                    # v1 二进制帧编解码（含 EncodeTo）与基准测试
│       ├── relay/                       # HTTP Upgrade、鉴权、真实 IP 提取、/healthz
│       └── session/                     # 会话管理、每玩家 UDP Socket、环形重放缓冲与缓冲池
└── client/
    ├── AUProxy.Core/                    # 纯 net6.0 核心库（源码直接内嵌至插件 DLL）
    │   ├── Config/                      # 路由匹配、快捷键规范化、地址脱敏
    │   ├── Diagnostics/                 # 断线原因分类
    │   ├── Protocol/                    # v1 编解码（含 DecodeSlice/EncodeTo）与环形队列
    │   └── Transport/                   # LocalUdpWssBridge、统计结构、日志接口
    ├── AUProxy.Plugin/                  # BepInEx 6 (IL2CPP) 单文件插件
    │   ├── Patches/                     # EndpointRedirect / DisconnectPopup / PingTracker
    │   └── UI/                          # F1~F12 独立 IMGUI 浮窗
    └── AUProxy.Tests/                   # xUnit 单元测试 + C# ⇄ Go 跨语言 E2E 测试
```

---

## 2. 双模式 `.csproj` 构建与自动部署

`client/AUProxy.Plugin/AUProxy.Plugin.csproj` 支持两种构建模式：

1. **本地游戏库模式（推荐开发调试）**：
   在 `client/AUProxy.Plugin/AUProxy.Plugin.csproj.user`（已被 `.gitignore` 忽略）中指定本地 Among Us 目录：
   ```xml
   <Project>
     <PropertyGroup>
       <AmongUs>D:\Path\To\Among Us</AmongUs>
     </PropertyGroup>
   </Project>
   ```
   `.csproj` 会在静态 `ItemGroup` 求值前预读取 `<AmongUs>`；若检测到 `BepInEx\interop\Assembly-CSharp.dll` 与 `BepInEx\core\BepInEx.Unity.IL2CPP.dll`，将直接引用游戏本地程序集编译（避免 CI 包版本与本地 BE 版本冲突），并在 `Build` 完成后自动将 `AUProxy.Plugin.dll` 复制到 `<AmongUs>\BepInEx\plugins\`。
2. **NuGet 回退模式（CI / 无本地游戏目录）**：
   自动使用固定版本的 `BepInEx.Unity.IL2CPP`（`6.0.0-be.735`）、`BepInEx.IL2CPP.MSBuild` 与 `AmongUs.GameLibs.Steam`（`2026.9.29`）。

---

## 3. 构建、测试与基准测试命令（PowerShell）

```powershell
# 1. Go 单元测试、基准测试与编译（Windows 端用于 E2E 测试）
$env:GOMODCACHE="$PWD\.gomodcache"
$env:GOCACHE="$env:TEMP\auproxy-gocache"
go -C server test -v ./...
go -C server test -bench=. -benchmem ./internal/protocol
go -C server build -o bin/auproxy-relay.exe ./cmd/auproxy-relay

# 2. .NET 插件构建（首次克隆请先 restore；若配置了 .csproj.user 会自动部署到插件目录）
$env:DOTNET_CLI_TELEMETRY_OPTOUT='1'
$env:NUGET_PACKAGES="$PWD\.nuget\packages"
dotnet restore AUProxy.sln
dotnet build client/AUProxy.Plugin/AUProxy.Plugin.csproj --no-restore -c Release

# 3. .NET 单元测试与 C# ⇄ Go 跨语言端到端集成测试（测试工程目标框架为 .NET 8，请安装 .NET 8 SDK）
# （注意：修改 Go 服务端后请先重新执行第 1 步编译 server/bin/auproxy-relay.exe）
dotnet test client/AUProxy.Tests/AUProxy.Tests.csproj --no-restore -c Release --verbosity normal
```

> 端到端测试 `BridgeRelayIntegrationTests` 会拉起 `server/bin/auproxy-relay.exe` 并通过故障注入 TCP 代理模拟断流，验证：多节点路由隔离、可靠帧按序补发、旧 `0x00` 不可靠包全部丢弃、重连后 Impostor 看到的 UDP 源端口保持不变，以及优雅关闭后 `active_sessions` 归零。

---

## 4. IL2CPP 与 `.NET 6` 开发避坑清单

1. **禁止使用被 Unity IL2CPP 裁剪的 API**：
   - `UnityEngine.GUI.DrawTexture` 在 Among Us IL2CPP 中已被裁剪，调用会抛出 `NotSupportedException: Method unstripping failed`。
   - 浮窗纯色矩形绘制统一使用已验证未裁剪的 `GUI.Box(rect, string.Empty, style)`（配合缓存的 1×1 `Texture2D` 背景 `GUIStyle`）。
2. **保持 `AUProxy.Core` 兼容 `net6.0`**：
   - 不要使用 `.NET 7+` 独有 API；异步 Socket 收发使用 `net6.0` 已提供的 `ReceiveFromAsync(Memory<byte>, ...)` 与 `SendToAsync(ReadOnlyMemory<byte>, ...)`。
   - 跨 `await` 保存的零拷贝帧视图 `TunnelFrameSlice` 必须为普通 `readonly struct`，不可改为 `ref struct`。
3. **不要复用 `ReplayBuffer` 里的字节数组**：
   - `WsSendLoopAsync` 迭代快照与 `WsReceiveLoopAsync` 调用 `Acknowledge` 并发执行，因此只对单消费者独占所有权的不可靠队列使用 `ArrayPool` / `sync.Pool`。
4. **Windows `SIO_UDP_CONNRESET`**：
   - 回环 UDP 接收循环必须在 `while` 内部捕获 `SocketError.ConnectionReset` 并禁用 `SIO_UDP_CONNRESET`，防止游戏端临时关闭端口时静默杀死转发线程。
5. **不要修改原版 `OptionsMenuBehaviour`**：
   - 原版设置菜单纵向空间已接近底边且随版本变化，新增按钮极易重叠；开关与状态统一放在独立 F1~F12 浮窗。

---

## 5. 常见故障排查

| 现象 | 可能原因 | 排查与解决 |
| --- | --- | --- |
| `curl -vk https://<host>:<port>/healthz` 返回 `Connection refused` | Nginx 未监听该端口，或 `/etc/nginx/nginx.conf` 缺少 `include /etc/nginx/conf.d/*.conf;` | 运行 `nginx -t` 与 `ss -tulnp` 检查监听端口，补齐 `include` 并重载 Nginx |
| 客户端日志出现 `401 Unauthorized` | 客户端 `RelayToken` 与服务端 `relay_token` 不一致 | 核对两处配置（含前后空格），注意 `401` 为永久错误不会自动重试 |
| 客户端日志出现 `400 Bad Request` | `node` 不在服务端 `nodes` 白名单、`X-Protocol-Version` 不匹配或 `sid` 格式非法 | 检查 `DefaultNode` / `ServerRoutes` 与服务端 `nodes` 映射 |
| 客户端日志出现 `403 Forbidden` | 恢复已有 `sid` 时 `X-Session-Secret` 不匹配 | 正常情况下不会出现；若反向代理异常复用请求头需排查中间层 |
| 客户端日志出现 `429 Too Many Requests` | 超过 `max_sessions` 或 `max_sessions_per_ip` | 确认 `trust_proxy_headers = true` 且 Nginx 正确传递 `X-Real-IP`（非回环代理需配置 `trusted_proxy_cidrs`），否则所有玩家会被算作代理 IP |
| 客户端日志出现 `503 Service Unavailable` | 服务端正在停机排空（draining） | 等待服务端重启完成后重连 |
| 客户端日志出现 `CLOSE (reason=2)` | 断线期间重放缓冲溢出，服务端拒绝不完整恢复 | 若频繁出现，适当增大 `replay_max_frames` / `replay_max_bytes` 或确认内层 DTLS 已关闭 |
| 按 `F9` 无反应或浮窗报错 | 快捷键被其他软件占用，或存在未裁剪 API 异常 | 查看 `BepInEx/LogOutput.log` 中的 `[AUProxy] Overlay OnGUI error`；在 `.cfg` 将 `ToggleHotkey` 改为其他 `F1`~`F12` |
| 编译提示无法复制 `AUProxy.Plugin.dll` | 游戏正在运行占用 DLL 文件 | 关闭 Among Us 后重新构建，或手动覆盖并重启游戏 |
| 连接私服依然走直连 / 不触发代理 | `Enabled = false` 或 `TargetServers` / `ServerRoutes` 未匹配到实际地址 | 检查浮窗主开关及日志是否打印 `[AUProxy] Redirected ...`；IP 直连域名规则时检查 DNS 解析 |

> 客户端 `LocalUdpWssBridge` 会在 `BepInEx/LogOutput.log` 中通过 `FormatExceptionChain` 输出完整的嵌套异常链（含 `WebSocketError`、`HttpStatus`、`SocketError`、`NativeError` 与超时端点），排查连接问题时优先搜索 `[AUProxy]` 关键字。
