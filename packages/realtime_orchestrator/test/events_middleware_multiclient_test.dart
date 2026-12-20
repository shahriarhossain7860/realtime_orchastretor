import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('EventRouter', () {
    test('supports typed decode, filter, transform, and error isolation',
        () async {
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      final received = <int>[];
      client
        ..addEventMiddleware((ctx, next) async {
          if (ctx.envelope.event == 'blocked') {
            ctx.suppressed = true;
            return;
          }
          await next();
        })
        ..on<int>(
          'number',
          (_) => throw StateError('listener failure'),
          decoder: (raw) => raw! as int,
        )
        ..on<int>(
          'number',
          received.add,
          decoder: (raw) => raw! as int,
          filter: (v) => v > 10,
          transform: (v) => v * 2,
        );

      await client.connect();
      transport.emitIncoming(
        const TransportEnvelope(event: 'number', payload: 3),
      );
      transport.emitIncoming(
        const TransportEnvelope(event: 'number', payload: 10),
      );
      transport.emitIncoming(
        const TransportEnvelope(event: 'blocked', payload: 99),
      );
      await Future<void>.delayed(Duration.zero);

      expect(received, <int>[20]);
      // Two incoming 'number' events each hit the throwing listener once.
      expect(client.eventMetrics.listenerErrorCount, 2);
    });
  });

  group('Middleware & Interceptors', () {
    test('executes ordered middleware, validates payload size, and intercepts',
        () async {
      final transport = FakeTransport();
      final order = <String>[];
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          payloadLimits: const PayloadLimits(maxOutgoingBytes: 32),
        ),
      );
      addTearDown(client.dispose);

      client
        ..addMiddleware(
          const RequestMetadataMiddleware(
            metadataProvider: _meta,
            priority: 10,
          ),
        )
        ..addMiddleware(
          PerformanceMiddleware(
            priority: 20,
            onMeasured: (
                {required event, required direction, required elapsed}) {
              order.add('perf:${direction.name}:$event');
            },
          ),
        )
        ..addRequestInterceptor(
          FunctionalRequestInterceptor(
            (env) => env.copyWith(
              metadata: <String, Object?>{...env.metadata, 'reqInt': true},
            ),
          ),
        )
        ..addResponseInterceptor(
          FunctionalResponseInterceptor(
            onResponse: (env) => env.copyWith(payload: '${env.payload}!'),
          ),
        );

      await client.connect();

      await expectLater(
        client.send('big', 'x' * 200, deliveryPolicy: DeliveryPolicy.reject),
        throwsA(isA<DeliveryException>()),
      );

      final reqFuture = client.request<String>(
        'echo',
        'hi',
        correlationId: 'r1',
      );
      await Future<void>.delayed(Duration.zero);

      final sent = transport.sentEnvelopes.single;
      expect(sent.metadata['app'], 'demo');
      expect(sent.metadata['reqInt'], isTrue);

      transport.emitResponse('r1', 'ok');
      expect(await reqFuture, 'ok!');
      expect(order, contains('perf:outgoing:echo'));
    });
  });

  group('HeartbeatMonitor', () {
    test('tracks latency and triggers reconnect after maxMissedHeartbeats',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport()
        ..onPing = (_) async => const Duration(milliseconds: 25);
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          heartbeat: const HeartbeatConfig(
            interval: Duration(seconds: 5),
            timeout: Duration(seconds: 2),
            maxMissedHeartbeats: 2,
          ),
          reconnect: const ReconnectConfig(
            minInterval: Duration(seconds: 1),
            jitter: JitterStrategy.none,
          ),
        ),
      );
      addTearDown(client.dispose);

      await client.connect();
      clock.advance(const Duration(seconds: 5));
      await Future<void>.delayed(Duration.zero);

      expect(client.healthSnapshot.connectionHealth, ConnectionHealth.healthy);
      expect(
        client.healthSnapshot.averageLatency,
        const Duration(milliseconds: 25),
      );

      // Simulate silent blackhole connection.
      transport.onPing = (_) async => throw TimeoutException('no pong');
      clock.advance(const Duration(seconds: 5));
      await Future<void>.delayed(Duration.zero);
      expect(client.healthSnapshot.connectionHealth, ConnectionHealth.degraded);

      clock.advance(const Duration(seconds: 5));
      await Future<void>.delayed(Duration.zero);
      expect(
        client.connectionState,
        RealtimeConnectionState.reconnecting,
      );
    });
  });

  group('MultiClientOrchestrator & Contract Tests', () {
    test('isolates multiple independent clients', () async {
      final orchestrator = MultiClientOrchestrator();
      final chat = RealtimeClient(
        transport: FakeTransport(name: 'chat'),
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://chat.example.com'),
          clientId: 'chat',
        ),
      );
      final analytics = RealtimeClient(
        transport: FakeTransport(name: 'analytics'),
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://analytics.example.com'),
          clientId: 'analytics',
        ),
      );
      orchestrator
        ..register('chat', chat)
        ..register('analytics', analytics);

      final errors = await orchestrator.connectAll();
      expect(errors, isEmpty);
      await analytics.disconnect();

      expect(chat.isConnected, isTrue);
      expect(analytics.isConnected, isFalse);
      expect(orchestrator.healthSnapshots.keys,
          containsAll(<String>['chat', 'analytics']));

      await orchestrator.disposeAll();
      expect(orchestrator.names, isEmpty);
    });

    test('FakeTransport passes shared transport contract tests', () async {
      final results = await runTransportContractTests(
        createTransport: FakeTransport.new,
        endpoint: Uri.parse('wss://example.com/contract'),
      );
      for (final result in results) {
        expect(result.passed, isTrue,
            reason: '${result.testName}: ${result.error}');
      }
    });
  });
}

Map<String, Object?> _meta(TransportEnvelope _) =>
    const <String, Object?>{'app': 'demo'};

class TimeoutException implements Exception {
  TimeoutException(this.message);
  final String message;
}
