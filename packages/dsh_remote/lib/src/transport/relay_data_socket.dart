// Background-isolate carrier for the Relay node data WebSocket.
//
// The relay data socket carries large sync and stream frames whose decoding
// and UI fan-out happen on the main isolate. Reading the WebSocket in a
// dedicated isolate decouples TCP/WebSocket draining from main-isolate work:
// even while the UI isolate is busy, the worker keeps consuming frames from
// the relay node, so the relay server's peer queue does not time out.
//
// No received frame is dropped. Every frame is forwarded to the main isolate
// and processed by the existing RelayTransport / SecureChannel path.

import 'dart:async';
import 'dart:io';
import 'dart:isolate';

/// Minimal socket surface used by [RelayTransport] for the relay data plane.
abstract class RelayDataSocket {
  bool get isOpen;
  int? get closeCode;
  String? get closeReason;

  void listen({
    required void Function(Object? raw) onData,
    required void Function(Object error) onError,
    required void Function() onDone,
  });

  void add(String data);
  Future<void> close([int code = 1000, String? reason]);
}

/// In-process WebSocket wrapper (used with an injected connector / tests).
class DirectRelayDataSocket implements RelayDataSocket {
  DirectRelayDataSocket(this._socket);

  final WebSocket _socket;

  @override
  bool get isOpen => _socket.readyState == WebSocket.open;

  @override
  int? get closeCode => _socket.closeCode;

  @override
  String? get closeReason => _socket.closeReason;

  @override
  void listen({
    required void Function(Object? raw) onData,
    required void Function(Object error) onError,
    required void Function() onDone,
  }) {
    _socket.listen(onData, onError: (Object error) => onError(error), onDone: onDone, cancelOnError: true);
  }

  @override
  void add(String data) => _socket.add(data);

  @override
  Future<void> close([int code = 1000, String? reason]) async {
    try {
      await _socket.close(code, reason);
    } on Object {
      // Best effort on an already-broken socket.
    }
  }
}

/// WebSocket whose connect/read/write live in a background isolate.
///
/// The main isolate never owns the relay data socket's OS stream: the worker
/// keeps draining it and forwards raw text frames over a [SendPort]. The
/// main isolate still performs the existing protocol decoding, Noise
/// decryption and RPC dispatch, but a stalled main isolate can no longer stop
/// the relay node from flushing the peer queue.
class IsolateRelayDataSocket implements RelayDataSocket {
  IsolateRelayDataSocket._(this._isolate, this._events);

  final Isolate _isolate;
  final ReceivePort _events;
  final Completer<void> _opened = Completer<void>();
  SendPort? _commands;
  bool _isOpen = false;
  bool _closed = false;
  bool _disposed = false;
  int? _closeCode;
  String? _closeReason;
  void Function(Object? raw)? _onData;
  void Function(Object error)? _onError;
  void Function()? _onDone;
  Timer? _killTimer;

  static Future<IsolateRelayDataSocket> connect(Uri endpoint, Duration timeout) async {
    final events = ReceivePort();
    final isolate = await Isolate.spawn<List<Object?>>(
      _relayDataSocketWorker,
      <Object?>[events.sendPort, endpoint.toString(), timeout.inMilliseconds],
      debugName: 'relay-data-socket',
      errorsAreFatal: true,
    );
    final socket = IsolateRelayDataSocket._(isolate, events);
    events.listen(
      socket._onEvent,
      onError: (Object error) {
        if (!socket._opened.isCompleted) {
          socket._opened.completeError(StateError('Relay data socket worker failed: $error'));
        } else if (!socket._closed) {
          socket._onError?.call(error);
        }
        socket._dispose();
      },
    );
    try {
      await socket._opened.future.timeout(timeout);
      return socket;
    } on Object {
      socket._dispose();
      rethrow;
    }
  }

  void _onEvent(Object? raw) {
    if (raw is! List || raw.isEmpty) return;
    switch (raw[0]) {
      case 'port':
        final commands = raw[1] as SendPort;
        _commands = commands;
        commands.send(const <Object?>['connect']);
      case 'open':
        _isOpen = true;
        if (!_opened.isCompleted) _opened.complete();
      case 'message':
        if (!_closed && raw.length > 1) _onData?.call(raw[1]);
      case 'error':
        final message = raw.length > 1 ? '${raw[1]}' : 'relay data socket error';
        if (!_opened.isCompleted) {
          _opened.completeError(StateError('Relay data socket failed: $message'));
        } else if (!_closed) {
          _closed = true;
          _isOpen = false;
          _onError?.call(message);
          _dispose();
        }
      case 'done':
        _isOpen = false;
        _closeCode = raw.length > 1 ? raw[1] as int? : null;
        _closeReason = raw.length > 2 ? raw[2] as String? : null;
        if (!_opened.isCompleted) {
          _opened.completeError(StateError('Relay data socket closed before it opened.'));
        } else if (!_closed) {
          _closed = true;
          _onDone?.call();
        }
        _dispose();
      case 'closed':
        _dispose();
    }
  }

  @override
  bool get isOpen => _isOpen && !_closed;

  @override
  int? get closeCode => _closeCode;

  @override
  String? get closeReason => _closeReason;

  @override
  void listen({
    required void Function(Object? raw) onData,
    required void Function(Object error) onError,
    required void Function() onDone,
  }) {
    _onData = onData;
    _onError = onError;
    _onDone = onDone;
  }

  @override
  void add(String data) {
    final commands = _commands;
    if (!isOpen || commands == null) {
      throw StateError('Relay data socket is not open.');
    }
    commands.send(<Object?>['send', data]);
  }

  @override
  Future<void> close([int code = 1000, String? reason]) async {
    if (_closed) return;
    _closed = true;
    _isOpen = false;
    try {
      _commands?.send(<Object?>['close', code, reason]);
    } on Object {
      // Worker may already be gone.
    }
    _killTimer ??= Timer(const Duration(seconds: 2), _dispose);
  }

  void _dispose() {
    if (_disposed) return;
    _disposed = true;
    _killTimer?.cancel();
    _killTimer = null;
    try {
      _events.close();
    } on Object {
      // Already closed.
    }
    try {
      _isolate.kill(priority: Isolate.immediate);
    } on Object {
      // Already exited.
    }
  }
}

/// Worker entry point. Owns the real [WebSocket] and forwards every received
/// frame immediately over [SendPort]; it never parses, decrypts or drops
/// protocol frames.
void _relayDataSocketWorker(List<Object?> args) {
  final SendPort events = args[0] as SendPort;
  final String url = args[1] as String;
  final int timeoutMs = args[2] as int;
  final ReceivePort commands = ReceivePort();
  WebSocket? socket;
  StreamSubscription<dynamic>? subscription;
  bool finished = false;

  void send(List<Object?> event) {
    try {
      events.send(event);
    } on Object {
      // Main isolate disposed the port.
    }
  }

  Future<void> shutdown([int code = 1000, String? reason]) async {
    if (finished) return;
    finished = true;
    final sub = subscription;
    subscription = null;
    try {
      await sub?.cancel();
    } on Object {
      // The worker is already shutting down.
    }
    final ws = socket;
    socket = null;
    try {
      await ws?.close(code, reason);
    } on Object {
      // Closing a broken socket is best effort.
    }
    try {
      commands.close();
    } on Object {
      // Already closed.
    }
  }

  commands.listen((Object? message) {
    if (finished) return;
    if (message is! List || message.isEmpty) return;
    switch (message[0]) {
      case 'connect':
        () async {
          try {
            final ws = await WebSocket.connect(url).timeout(Duration(milliseconds: timeoutMs));
            if (finished) {
              try {
                await ws.close(1000);
              } on Object {
                // Socket arrived after shutdown; nothing else to do.
              }
              return;
            }
            socket = ws;
            subscription = ws.listen(
              (Object? raw) {
                if (finished) return;
                // Keep exact wire text: main isolate runs the existing schema
                // validation and Noise path unchanged.
                if (raw is String) {
                  send(<Object?>['message', raw]);
                } else {
                  // Relay data frames are text JSON; a binary frame is a
                  // protocol error handled by the existing main-isolate path.
                  send(<Object?>['message', raw]);
                }
              },
              onError: (Object error) {
                if (finished) return;
                send(<Object?>['error', error.toString()]);
                unawaited(shutdown());
              },
              onDone: () {
                if (finished) return;
                finished = true;
                send(<Object?>['done', ws.closeCode, ws.closeReason]);
                subscription = null;
                socket = null;
                try {
                  commands.close();
                } on Object {
                  // Already closed.
                }
              },
              cancelOnError: true,
            );
            send(const <Object?>['open']);
          } on Object catch (error) {
            if (finished) return;
            finished = true;
            send(<Object?>['error', error.toString()]);
            try {
              commands.close();
            } on Object {
              // Already closed.
            }
          }
        }();
      case 'send':
        final raw = message.length > 1 ? message[1] : null;
        final ws = socket;
        if (raw is! String || ws == null) return;
        try {
          ws.add(raw);
        } on Object catch (error) {
          if (finished) return;
          send(<Object?>['error', error.toString()]);
          unawaited(shutdown());
        }
      case 'close':
        final code = message.length > 1 && message[1] is int ? message[1] as int : 1000;
        final reason = message.length > 2 ? message[2] as String? : null;
        if (finished) return;
        finished = true;
        () async {
          final sub = subscription;
          subscription = null;
          try {
            await sub?.cancel();
          } on Object {
            // The worker is already shutting down.
          }
          final ws = socket;
          socket = null;
          try {
            await ws?.close(code, reason);
          } on Object {
            // Closing a broken socket is best effort.
          }
          send(const <Object?>['closed']);
          try {
            commands.close();
          } on Object {
            // Already closed.
          }
        }();
    }
  });

  send(<Object?>['port', commands.sendPort]);
}
