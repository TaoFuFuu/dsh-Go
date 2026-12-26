# DSH Go fork：稳定性优化说明

本仓库是 [ccch1mneyyy/dsh-Go](https://github.com/ccch1mneyyy/dsh-Go) 的个人 fork。完整的 README、功能列表、安装指南、发布包、文档，以及下面没有列出的内容，都以原版仓库为准：

**原版仓库：** https://github.com/ccch1mneyyy/dsh-Go

英文版说明见 [README.md](README.md)

## 本 fork 的修改

- **慢快照同步修复**：远程隧道调用超时 65s → 120s，流控制超时 15s → 60s；流传输读取改为每块单独计时，不再整文件共用一个预算；流错误详情保留 `retryable`；`_SessionWatch` 重试 `RPC_TIMEOUT` 和 `RATE_LIMITED`；界面不再用 10 秒 deadline 取消健康的慢 `session/follow` 快照，晚到的快照仍可解锁会话。
- **健康探针与重连**：远程默认 `healthInterval` 25s → 45s、`healthTimeout` 10s → 30s，避免探活过于激进导致反复重连。
- **中继接收隔离**：Relay 节点数据 WebSocket 放进独立的后台 Dart isolate（`packages/dsh_remote/lib/src/transport/relay_data_socket.dart`）。worker 持续排空 socket，把每个原始帧转发给主 isolate，不解析、不解密、不丢弃任何帧；原有的 schema 校验、Noise 解密、SecureMessageCodec 重组和 RPC 派发逻辑保持不变。主 isolate 忙于大快照、渲染或切换会话时，中继节点不会再触发 `peer queue timeout`（关闭码 4008）导致重连。生产远程 backend 通过 `isolateRelayDataSocket: true` 启用。
- **后台保持连接开关**：Android 的「后台运行 → 远程连接保活」新增「后台保持连接」开关（写入 SharedPreferences，默认开启）。开启时，远程连接在后台激活期间持续持有 partial wake lock，CPU 休眠或 Doze 不会把连接掐断；关闭后恢复原本机制，只在远程任务运行中或开启静音音频保护、后台定位保护时持锁。开关已本地化为 zh/en/ja/ko/es/ru。
