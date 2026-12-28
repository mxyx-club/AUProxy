# 客户端安装与使用指南

AUProxy 客户端为 **单个文件 `AUProxy.Plugin.dll`**（基于 BepInEx 6 IL2CPP），无需安装驱动、无需管理员权限、不依赖 Reactor，可与 TownOfUs / TOHE 等模组包共存。

---

## 1. 安装步骤

1. 确认游戏目录已正确安装 **BepInEx 6 (BE / IL2CPP)**（与你的 Among Us 版本匹配）。
2. 将 `AUProxy.Plugin.dll` 复制到：
   ```text
   <Among Us 目录>/BepInEx/plugins/AUProxy.Plugin.dll
   ```
3. 启动一次游戏，插件会自动生成配置文件：
   ```text
   <Among Us 目录>/BepInEx/config/com.auproxy.plugin.cfg
   ```
   （服主也可直接将预配置好的 `.cfg` 随整合包分发给玩家。）

> 若需替换升级 `AUProxy.Plugin.dll`，请先关闭游戏，避免 Windows 文件锁导致覆盖失败。

---

## 2. 游戏内使用

### 独立控制浮窗（默认按 `F9`）

为了避免与原版设置菜单（`Options`）的按钮产生布局重叠，AUProxy 提供独立的悬浮控制窗口（IMGUI 实现，支持拖动标题栏）：

- 按 **`F9`** 呼出/隐藏面板；按 **`ESC`** 或点击右上角 `×` 也可关闭。
- 点击浮窗内的 `<` / `>` 按钮可动态切换快捷键（范围 `F1`~`F12`），修改后立即保存至配置文件。
- 主开关按钮：**「TCP/WSS 稳定中转模式：已开启 / 已关闭」**，切换在下次加入/创建房间时生效；关闭时会立即异步断开当前活跃桥接。
- 实时状态卡片显示：
  - 当前状态（`已连接 (WSS中转)` / `连接中...` / `无感重连中...` / `连接失败` / `未连接 (待命)`）
  - 本地桥接端口、重连次数、丢弃的旧 `0x00` 包计数
  - **脱敏后的**「中转地址」与「目标私服」
- 快捷选项开关：
  - **中转时关闭内层 DTLS**
  - **UDP 超时断线弹窗提示**

### 服务器地址脱敏规则（适合直播 / 截图）

浮窗展示的「中转地址」与「目标私服」均经过 `EndpointMasker` 脱敏：

| 类型 | 原始示例 | 浮窗显示 |
| --- | --- | --- |
| IPv4 | `203.0.113.39` | `203.***.***.39` |
| IPv6 | `[2001:db8:85a3::8a2e:370:7334]` | `[2001:***:7334]` |
| 域名 | `au.example.com` | `a*.e***.com` |
| 非默认端口 | `wss://203.0.113.39:8443/ws-tunnel` | `wss://203.***.***.39:****/ws-tunnel` |
| 默认端口（80/443） | `wss://203.0.113.39:443/ws-tunnel` | `wss://203.***.***.39/ws-tunnel` |
| 深层路径 / 凭据 / 查询串 | `wss://u:p@au.example.com/ws-tunnel/sec?k=1` | `wss://a*.e***.com/ws-tunnel/***` |
| 多节点路由 | `203.0.113.39:22023=>hk` | `203.***.***.39:****=>hk` |
| 本机回环 | `ws://127.0.0.1:22024/ws-tunnel` | `ws://127.0.0.1:22024/ws-tunnel`（保留便于排查） |

### 状态徽标与超时断线一键引导

- **PingTracker 徽标**：当代理会话活跃时，游戏右上角延迟显示下方会附加紧凑标签：
  - `[WSS中转]`（蓝色，正常连接）
  - `[WSS连接中]`（浅蓝）
  - `[WSS重连中...]`（橙色）
  - `[WSS连接失败]`（红色）
- **断线弹窗引导**：当 `Enabled = false` 且 `PromptOnUdpTimeout = true`，玩家连接已配置的私服发生 UDP 超时（例如 `Sent 6 pings` / `ClientTimeout` / `DTLS` 握手失败）时，断线弹窗会自动提示并附加 **「开启 TCP 中转」** 按钮，点击即可开启并保存。

---

## 3. 配置文件参考 (`com.auproxy.plugin.cfg`)

### `[General]`

| 配置项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `Enabled` | `bool` | `false` | 是否启用 TCP/WSS 稳定中转模式（默认关闭，对普通玩家零影响） |
| `ToggleHotkey` | `string` | `F9` | 呼出/隐藏独立浮窗快捷键，支持 `F1`~`F12` |
| `PromptOnUdpTimeout` | `bool` | `true` | 私服 UDP 超时断线时在弹窗上提示并允许一键开启 |
| `DisableDtlsWhenProxied` | `bool` | `true` | 走中转时关闭内层 DTLS（推荐 `true`；若私服强制要求 DTLS 则改为 `false`） |
| `DropUnreliableOnCongestion` | `bool` | `true` | 拥塞或短时断连时丢弃过时的 Hazel `0x00` 位置包 |
| `ResumeTimeoutSeconds` | `int` | `30` | WS 断开后保留会话并尝试重连的最长秒数（有效范围 `5~120`） |

### `[Relay]`

| 配置项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `WssUrl` | `string` | `wss://au.example.com/ws-tunnel` | 默认中转 WebSocket 地址（推荐走 TCP 443 `wss://`） |
| `RelayToken` | `string` | `""` | 可选鉴权令牌，需与服务端 `relay_token` / `AUPROXY_TOKEN` 一致 |
| `DefaultNode` | `string` | `default` | `TargetServers` 命中的默认服务端节点别名 |
| `TargetServers` | `string` | `""` | 需要走中转的私服域名或 IP（逗号/分号分隔，可带 `:port`；未列出者始终直连） |
| `ServerRoutes` | `string` | `""` | 高级多节点路由规则，逗号/分号分隔，格式：`host[:port]=>node[|wssUrl]` |

### 配置示例

```ini
[General]
Enabled = false
ToggleHotkey = F9
PromptOnUdpTimeout = true
DisableDtlsWhenProxied = true
DropUnreliableOnCongestion = true
ResumeTimeoutSeconds = 30

[Relay]
WssUrl = wss://au.example.com/ws-tunnel
RelayToken = CHANGE_ME_TO_A_RANDOM_STRING
DefaultNode = default
TargetServers = au.example.com
ServerRoutes = hk.example.com=>hk,us.example.com:22023=>us|wss://us.example.com/ws-tunnel
```

> **安全提醒**：分发预配置 `.cfg` 时请注意 `RelayToken` 可被玩家或第三方查看，不能替代强身份认证；真正的安全边界是服务端 `nodes` 白名单与 Nginx `limit_conn` 限流。
