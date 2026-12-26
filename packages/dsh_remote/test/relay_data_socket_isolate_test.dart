// The Relay data socket is read in a background isolate. These tests exercise
// the real worker + loopback WebSocket path (no injected connector) so the
// isolate handshake, frame forwarding, write path and close are covered.
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dsh_remote/dsh_remote.dart';
import 'package:test/test.dart';

const _watchdog = Duration(seconds: 10);

String _frame(String type, Map<String, Object?> payload) => jsonEncode(ControlFrame(type, payload).toJson());

class _IsolateRelayServer {
  _IsolateRelayServer(this.http);
  final HttpServer http;
  final sockets = <WebSocket>[];
  final dataAttached = Completer<WebSocket>();
  final dataReceived = <String>[];

  Uri get controlUrl => Uri.parse('ws://127.0.0.1:${http.port}/control');

  static Future<_IsolateRelayServer> start() async {
    final server = _IsolateRelayServer(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));
    server.http.listen((request) {
      unawaited(server._accept(request));
    });
    return server;
  }

  Future<void> _accept(HttpRequest request) async {
    final socket = await WebSocketTransformer.upgrade(request);
    sockets.add(socket);
    if (request.uri.path == '/data') {
      socket.listen((raw) {
        final frame = jsonDecode(raw as String) as Map<String, dynamic>;
        if (frame['type'] == 'relay.attach') {
          if (!dataAttached.isCompleted) dataAttached.complete(socket);
          socket.add(
            _frame('relay.ready', {
              'connectionId': 'connection',
              'epoch': 1,
              'deviceId': 'phone',
              'peerDeviceId': 'host',
            }),
          );
        } else if (frame['type'] == 'pong') {
          dataReceived.add('pong');
        }
      });
      return;
    }
    socket.listen((raw) {
      final frame = jsonDecode(raw as String) as Map<String, dynamic>;
      switch (frame['type']) {
        case 'hello':
          socket.add(
            _frame('hello.ack', {
              'protocol': 1,
              'serverVersion': 'test',
              'connectionSessionId': 'control-session',
              'heartbeatIntervalMs': 25000,
              'maxControlFrameBytes': 65536,
              'maxRelayFrameBytes': 262144,
              'capabilities': ['transport.relay', 'transport.relay.attach'],
            }),
          );
        case 'connect.request':
          socket.add(
            _frame('connect.accepted', {
              'connectionId': 'connection',
              'relayEndpoint': 'ws://127.0.0.1:${http.port}/data',
              'relayTicket': 'test-ticket',
              'relayNodeId': 'node',
              'relayEpoch': 1,
            }),
          );
        case 'transport.selected':
          break;
      }
    });
  }

  Future<void> close() async {
    for (final socket in sockets) {
      await socket.close();
    }
    await http.close(force: true);
  }
}

void main() {
  test('relay data socket worker forwards frames and writes without dropping', () async {
    final server = await _IsolateRelayServer.start();
    final transport = await RelayTransport.connect(
      url: server.controlUrl,
      deviceId: 'phone',
      accessToken: 'test-token',
      hostDeviceId: 'host',
      isolateDataSocket: true,
    ).timeout(_watchdog);
    final received = <(Uint8List, int?)>[];
    final done = Completer<void>();
    transport.listen(
      onData: (Uint8List data, int? counter) {
        received.add((data, counter));
        if (received.length == 3) done.complete();
      },
      onHandshake: (step, data) {},
      onClosed: (reason) {
        if (!done.isCompleted) done.complete();
      },
    );
    final dataSocket = await server.dataAttached.future.timeout(_watchdog);
    final frames = [
      [1, 2, 3],
      List<int>.filled(120 * 1024, 7),
      [9, 8, 7, 6],
    ];
    for (var i = 0; i < frames.length; i++) {
      dataSocket.add(
        _frame('relay', {
          'connectionId': 'connection',
          'targetDeviceId': 'phone',
          'counter': i,
          'ciphertext': base64Url.encode(frames[i]).replaceAll('=', ''),
        }),
      );
    }
    dataSocket.add(_frame('ping', {'nonce': 'n'}));
    await done.future.timeout(_watchdog);
    expect(received.map((r) => r.$2).toList(), [0, 1, 2]);
    expect(received[0].$1, frames[0]);
    expect(received[1].$1, frames[1]);
    expect(received[2].$1, frames[2]);
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(server.dataReceived, contains('pong'));
    await transport.close();
    await server.close();
  });
}
