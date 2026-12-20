import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:realtime_orchestrator_websocket/realtime_orchestrator_websocket.dart';
import 'package:test/test.dart';

void main() {
  group('JsonWebSocketEnvelopeCodec & ErrorNormalizer', () {
    test('round-trips event, request, response, channel, and metadata', () {
      const codec = JsonWebSocketEnvelopeCodec();
      final original = TransportEnvelope(
        event: 'user.fetch',
        payload: const <String, Object?>{'id': '123'},
        channel: 'users',
        correlationId: 'req-1',
        idempotencyKey: 'idem-1',
        metadata: const <String, Object?>{'trace': 'xyz'},
        isRequest: true,
        timestamp: DateTime.utc(2026, 1, 1),
      );

      final encoded = codec.encode(original) as String;
      final decoded = codec.decode(encoded);

      expect(decoded.event, 'user.fetch');
      expect(decoded.payload, const <String, Object?>{'id': '123'});
      expect(decoded.channel, 'users');
      expect(decoded.correlationId, 'req-1');
      expect(decoded.idempotencyKey, 'idem-1');
      expect(decoded.metadata['trace'], 'xyz');
      expect(decoded.isRequest, isTrue);
      expect(decoded.isResponse, isFalse);
    });

    test('classifies RFC 6455 and auth close codes accurately', () {
      const normalizer = WebSocketErrorNormalizer();
      expect(normalizer.classifyCloseCode(1000, 'normal'), isNull);
      expect(
        normalizer.classifyCloseCode(1006, 'abnormal')?.category,
        RealtimeErrorCategory.temporary,
      );
      expect(
        normalizer.classifyCloseCode(4401, 'expired')?.category,
        RealtimeErrorCategory.authentication,
      );
      expect(
        normalizer.classifyCloseCode(4403, 'denied')?.category,
        RealtimeErrorCategory.authorization,
      );
      expect(
        normalizer.classifyCloseCode(1002, 'protocol')?.category,
        RealtimeErrorCategory.protocol,
      );
    });

    test('does not assume correlation support unless explicitly enabled', () {
      final defaultTransport = WebSocketTransport();
      expect(defaultTransport.capabilities.supportsApplicationCorrelation,
          isFalse);
      expect(defaultTransport.capabilities.supportsNativeAck, isFalse);
      expect(defaultTransport.capabilities.managesOwnReconnection, isFalse);

      final correlated = WebSocketTransport(
        config: const WebSocketTransportConfig(enableCorrelationProtocol: true),
      );
      expect(correlated.capabilities.supportsApplicationCorrelation, isTrue);

      unawaited(defaultTransport.dispose());
      unawaited(correlated.dispose());
    });
  });

  group('Real dart:io WebSocket integration tests', () {
    late HttpServer server;
    late Uri wsUri;
    String? lastAuthHeader;
    final activeSockets = <WebSocket>[];
    final receivedServerFrames = <Map<String, Object?>>[];

    setUp(() async {
      lastAuthHeader = null;
      receivedServerFrames.clear();
      activeSockets.clear();
      server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      wsUri = Uri.parse('ws://127.0.0.1:${server.port}/ws');

      server.listen((request) async {
        lastAuthHeader = request.headers.value('authorization');
        final socket = await WebSocketTransformer.upgrade(request);
        activeSockets.add(socket);

        socket.listen(
          (data) {
            if (data is! String) {
              return;
            }
            final decoded = jsonDecode(data) as Map<Object?, Object?>;
            final map = <String, Object?>{
              for (final e in decoded.entries) e.key.toString(): e.value,
            };
            receivedServerFrames.add(map);

            final event = map['event'];
            final type = map['type'];
            if (event == '__ping__') {
              socket.add(
                jsonEncode(<String, Object?>{
                  'event': '__pong__',
                  'type': 'event',
                  'payload': map['payload'],
                }),
              );
              return;
            }
            if (type == 'request') {
              socket.add(
                jsonEncode(<String, Object?>{
                  'event': 'response',
                  'type': 'response',
                  'correlationId': map['correlationId'],
                  'payload': <String, Object?>{
                    'echo': map['payload'],
                    'ok': true,
                  },
                }),
              );
            }
          },
          onDone: () => activeSockets.remove(socket),
        );
      });
    });

    tearDown(() async {
      for (final socket in List<WebSocket>.of(activeSockets)) {
        await socket.close();
      }
      await server.close(force: true);
    });

    test(
        'connects with auth headers, exchanges requests, pings, and reconnects',
        () async {
      final client = RealtimeClient(
        transport: WebSocketTransport(
          config: const WebSocketTransportConfig(
            enableCorrelationProtocol: true,
            heartbeatProtocol: WebSocketHeartbeatProtocol(),
            nativePingInterval: null,
          ),
        ),
        authProvider: StaticAuthProvider(
          credentials: const AuthCredentials(accessToken: 'real-ws-token'),
        ),
        config: RealtimeConfig(
          endpoint: wsUri,
          reconnect: const ReconnectConfig(
            minInterval: Duration(milliseconds: 50),
            maxInterval: Duration(milliseconds: 200),
            jitter: JitterStrategy.none,
          ),
          heartbeat: const HeartbeatConfig(enabled: false),
        ),
      );
      addTearDown(client.dispose);

      await client.connect();
      expect(client.isConnected, isTrue);
      expect(lastAuthHeader, 'Bearer real-ws-token');

      final rtt = await client.transport.sendPing(
        timeout: const Duration(seconds: 2),
      );
      expect(rtt, isNotNull);

      final response = await client.request<Map<Object?, Object?>>(
        'user.fetch',
        const <String, Object?>{'userId': '7'},
        decoder: (raw) => raw! as Map<Object?, Object?>,
      );
      expect(response['ok'], isTrue);

      // Force unexpected server-side close (1001 Going Away) and verify auto-recovery.
      final socketToClose = activeSockets.first;
      await socketToClose.close(1001, 'service_restart');

      await client.connectionStates.firstWhere(
        (state) => state == RealtimeConnectionState.reconnecting,
      );
      await client.connectionStates.firstWhere(
        (state) => state == RealtimeConnectionState.connected,
      );

      expect(client.isConnected, isTrue);
    });

    test('WebSocketTransport passes shared transport contract tests', () async {
      final results = await runTransportContractTests(
        createTransport: () => WebSocketTransport(
          config: const WebSocketTransportConfig(
            enableCorrelationProtocol: true,
            nativePingInterval: null,
          ),
        ),
        endpoint: wsUri,
      );
      for (final result in results) {
        expect(
          result.passed,
          isTrue,
          reason: '${result.testName}: ${result.error}',
        );
      }
    });
  });
}
