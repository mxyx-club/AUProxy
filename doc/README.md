# AUProxy 文档目录

欢迎查阅 **AUProxy**（Among Us 低门槛 UDP-over-WSS 本地代理方案）完整文档。请按角色选择入口：

## 按角色导航

| 文档 | 适用对象 | 内容摘要 |
| --- | --- | --- |
| [架构设计与性能优化](./architecture.md) | 开发者 / 架构师 / 管理员 | 整体链路、回环 UDP-over-WSS 原理、三级路由匹配、每玩家独立 UDP Socket、断线无感重连、Hazel `0x00` 丢弃策略与双端零分配热路径优化 |
| [AUProxy v1 协议规范](./protocol.md) | 开发者 / 运维排查 | WebSocket 握手参数与鉴权头、HTTP 错误码、大端二进制帧结构（`0x01`–`0x05`）、ACK 捎带与批处理、保活与看门狗时序、重连补发序列图 |
| [客户端安装与使用指南](./client-guide.md) | 玩家 / 模组整合包维护者 | BepInEx 6 (IL2CPP) 安装、F1~F12 独立浮窗操作、服务器地址脱敏规则、`PingTracker` 状态徽标与超时弹窗引导、`com.auproxy.plugin.cfg` 全量配置项 |
| [服务端部署与调优指南](./deployment.md) | 私服管理员 / 运维 | Go 中转编译与交叉编译、`config.json` 与 `AUPROXY_*` 环境变量全量说明、`/healthz` 健康检查、`systemd` 加固、Nginx 反向代理与低延迟 TLS 调优、Linux BBR、`tcp_notsent_lowat` 与 Impostor 同机注意事项 |
| [开发、构建与故障排查](./development.md) | 贡献者 / 维护者 | 目录结构、双模式 `.csproj` 构建与自动部署、IL2CPP 裁剪避坑、单元/基准/跨语言 E2E 测试命令、常见连接/握手/浮窗/部署故障排查 |

## 快速开始

- **玩家**：直接阅读 [客户端安装与使用指南](./client-guide.md)，将单个 `AUProxy.Plugin.dll` 放入 `BepInEx/plugins/` 即可使用。
- **服主 / 运维**：阅读 [服务端部署与调优指南](./deployment.md)，完成 Go 中转、Nginx 反代与 BBR 部署。
- **开发者**：从 [架构设计与性能优化](./architecture.md) 和 [AUProxy v1 协议规范](./protocol.md) 开始，随后查看 [开发、构建与故障排查](./development.md)。
