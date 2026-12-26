# DSH Go fork: stability improvements

This repository is a personal fork of [ccch1mneyyy/dsh-Go](https://github.com/ccch1mneyyy/dsh-Go). The original repository is the source for the full README, feature list, install guides, releases, documentation, and everything not listed below:

**Upstream repository:** https://github.com/ccch1mneyyy/dsh-Go

Chinese version of these fork notes: [README.zh.md](README.zh.md)

## Companion PC-side plugin

For the complete Relay path, pair this client with our PC-side plugin fork [TaoFuFuu/ds-harness-remote](https://github.com/TaoFuFuu/ds-harness-remote) (upstream: [liguobao/ds-harness-remote](https://github.com/liguobao/ds-harness-remote)). Its fork notes list the PC-side Relay pacing/backpressure tuning and Noise-counter frame-level reply priority.

The two forks are protocol-compatible and can be updated independently; using them together combines fast small-reply scheduling on the PC host with stable frame draining and background keep-alive on the phone.

## Changes in this fork

- **Slow-snapshot sync fixes:** remote tunnel call timeout 65s → 120s and stream-control timeout 15s → 60s; stream transfer reads use a per-chunk timeout instead of one budget for the whole file; `retryable` is preserved in stream errors; `_SessionWatch` retries `RPC_TIMEOUT` and `RATE_LIMITED`; the UI no longer cancels a healthy slow `session/follow` snapshot after a 10s deadline, so late snapshots can unlock the session.
- **Health and reconnect probes:** default remote `healthInterval` 25s → 45s and `healthTimeout` 10s → 30s, avoiding reconnect loops caused by a probe timing out too aggressively.
- **Relay receive isolation, with worker-side frame decode:** the Relay node data WebSocket runs in a dedicated background Dart isolate (`packages/dsh_remote/lib/src/transport/relay_data_socket.dart`). Its worker keeps draining the socket even while the main isolate is busy; it validates Relay JSON envelopes and base64url-decodes bulk `relay` ciphertext in the worker, then hands compact typed bytes to the main isolate. Outgoing Relay ciphertext is base64url/JSON-encoded in the worker too, so the main isolate no longer allocates large JSON/base64 strings per frame. Existing Noise decryption, DSHF reassembly, semantic connection checks, and RPC dispatch stay on the main isolate; malformed frames and tracer-enabled connections fall back to the original raw path. No protocol frame is dropped. This keeps the main isolate lighter and avoids `peer queue timeout` (close code 4008) reconnects during large syncs, rendering, or session switches.
- **Background connection keep-alive switch:** on Android, **Background running → Remote connection protection** has a **Keep connection alive in background** switch (persisted in SharedPreferences, default on). When on, a partial wake lock is held whenever the remote link is active in the background, so CPU sleep or Doze does not drop the connection; the wake lock is released on foreground resume, service stop, and destruction. When off, the original policy applies: the wake lock is held only while remote work is active or silent-audio / background-location protection is enabled. Localized in zh/en/ja/ko/es/ru.
