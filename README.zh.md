# DSH Go fork：稳定性优化说明

本仓库是 [ccch1mneyyy/dsh-Go](https://github.com/ccch1mneyyy/dsh-Go) 的个人 fork。完整的 README、功能列表、安装指南、发布包、文档，以及下面没有列出的内容，都以原版仓库为准：

**原版仓库：** https://github.com/ccch1mneyyy/dsh-Go

英文版说明见 [README.md](README.md)

## 配套使用的 PC 端插件仓库

完整的 Relay 链路推荐和我们的 PC 端插件 fork [TaoFuFuu/ds-harness-remote](https://github.com/TaoFuFuu/ds-harness-remote) 一起使用（上游：[liguobao/ds-harness-remote](https://github.com/liguobao/ds-harness-remote)）。它的 fork 说明里列了 PC 端的中继节流/背压调优和 Noise 计数器帧级回包优先级。

两个 fork 协议兼容，可以分别升级；搭在一起使用时，PC 主机侧小回包能更快插队，手机侧能以独立 isolate 稳定排空帧并在后台保持连接。

## 本 fork 的修改

- **慢快照同步修复**：远程隧道调用超时 65s → 120s，流控制超时 15s → 60s；流传输读取改为每块单独计时，不再整文件共用一个预算；流错误详情保留 `retryable`；`_SessionWatch` 重试 `RPC_TIMEOUT` 和 `RATE_LIMITED`；界面不再用 10 秒 deadline 取消健康的慢 `session/follow` 快照，晚到的快照仍可解锁会话。
- **健康探针与重连**：远程默认 `healthInterval` 25s → 45s、`healthTimeout` 10s → 30s，避免探活过于激进导致反复重连。
- **中继接收隔离 + worker 侧解码**：Relay 节点数据 WebSocket 放进独立的后台 Dart isolate（`packages/dsh_remote/lib/src/transport/relay_data_socket.dart`）。主 isolate 忙时 worker 仍持续排空 socket；它在 worker 里校验 Relay JSON 信封并完成大块 `relay` 密文的 base64url 解码，只把紧凑的二进制帧交给主 isolate。发往 PC 的 Relay 密文也同样改在 worker 里做 base64url + JSON 编码，主 isolate 不再为每一帧分配大的 JSON/base64 字符串。原有 Noise 解密、DSHF 重组、连接归属校验和 RPC 派发仍留在主 isolate；无法解码的帧和开启 tracer 的连接会回退到原始文本路径。不丢弃任何协议帧。这样既减轻主 isolate 的 CPU 和 GC 压力，又避免主线程忙于大快照、渲染或切换会话时触发 `peer queue timeout`（关闭码 4008）重连。
- **后台保持连接开关**：Android 的「后台运行 → 远程连接保活」新增「后台保持连接」开关（写入 SharedPreferences，默认开启）。开启时，远程连接在后台激活期间持续持有 partial wake lock，CPU 休眠或 Doze 不会把连接掐断；回到前台、服务停止或销毁时会释放。关闭后恢复原本机制，只在远程任务运行中或开启静音音频保护、后台定位保护时持锁。开关已本地化为 zh/en/ja/ko/es/ru。
