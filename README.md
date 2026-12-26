# DSH Go fork: stability improvements

This repository is a personal fork of [ccch1mneyyy/dsh-Go](https://github.com/ccch1mneyyy/dsh-Go). The original repository is the source for the full README, feature list, install guides, releases, documentation, and everything not listed below:

**Upstream repository:** https://github.com/ccch1mneyyy/dsh-Go

Chinese version of these fork notes: [README.zh.md](README.zh.md)

## Changes in this fork

- **Slow-snapshot sync fixes:** remote tunnel call timeout 65s → 120s and stream-control timeout 15s → 60s; stream transfer reads use a per-chunk timeout instead of one budget for the whole file; `retryable` is preserved in stream errors; `_SessionWatch` retries `RPC_TIMEOUT` and `RATE_LIMITED`; the UI no longer cancels a healthy slow `session/follow` snapshot after a 10s deadline, so late snapshots can unlock the session.
- **Health and reconnect probes:** default remote `healthInterval` 25s → 45s and `healthTimeout` 10s → 30s, avoiding reconnect loops caused by a probe timing out too aggressively.
- **Relay receive isolation:** the Relay node data WebSocket runs in a dedicated background Dart isolate (`packages/dsh_remote/lib/src/transport/relay_data_socket.dart`). Its worker keeps draining the socket and forwards every raw frame to the main isolate without parsing, decrypting, or dropping anything; the existing schema validation, Noise decryption, SecureMessageCodec reassembly, and RPC dispatch remain unchanged. A busy main isolate (large sync, rendering, switching sessions) can no longer make the relay node hit `peer queue timeout` (close code 4008) and force a reconnect. The production remote backend enables this with `isolateRelayDataSocket: true`.
- **Background connection keep-alive switch:** on Android, **Background running → Remote connection protection** now has a **Keep connection alive in background** switch (persisted in SharedPreferences, default on). When on, a partial wake lock is held whenever the remote link is active in the background, so CPU sleep or Doze does not drop the connection. When off, the original policy applies: the wake lock is held only while remote work is active or silent-audio / background-location protection is enabled. Localized in zh/en/ja/ko/es/ru.
