import 'dart:async';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('ConnectionLifecycleManager', () {
    late FakeClock clock;
    late DiagnosticsManager diagnostics;
    late ConnectionLifecycleManager manager;

    setUp(() {
      clock = FakeClock();
      diagnostics = DiagnosticsManager(
        config: const DiagnosticsConfig(),
        clock: clock,
      );
      manager = ConnectionLifecycleManager(
        clock: clock,
        diagnostics: diagnostics,
      );
    });

    tearDown(() async {
      await manager.dispose();
      await diagnostics.dispose();
    });

    test('enforces valid lifecycle transitions and rejects invalid ones', () {
      expect(manager.state, RealtimeConnectionState.disconnected);
      expect(
        () => manager.transitionTo(RealtimeConnectionState.connected),
        throwsA(isA<InvalidStateTransitionException>()),
      );

      manager.transitionTo(RealtimeConnectionState.connecting);
      expect(manager.connectionAttemptCount, 1);

      manager.transitionTo(RealtimeConnectionState.connected);
      expect(manager.isConnected, isTrue);

      manager.transitionTo(RealtimeConnectionState.disconnecting);
      expect(
        () => manager.transitionTo(RealtimeConnectionState.connected),
        throwsA(isA<InvalidStateTransitionException>()),
      );

      manager.transitionTo(RealtimeConnectionState.disconnected);
      expect(manager.state, RealtimeConnectionState.disconnected);
    });

    test('coalesces duplicate concurrent connect calls', () async {
      final transport = FakeTransport()
        ..connectDelay = const Duration(milliseconds: 25);
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
        clock: clock,
      );
      addTearDown(client.dispose);

      await Future.wait(<Future<void>>[
        client.connect(),
        client.connect(),
        client.connect(),
      ]);

      expect(transport.connectCalls, 1);
      expect(client.isConnected, isTrue);
    });

    test('intentional disconnect suppresses automatic reconnection', () async {
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          reconnect: const ReconnectConfig(
            enabled: true,
            minInterval: Duration(milliseconds: 50),
          ),
        ),
        clock: clock,
      );
      addTearDown(client.dispose);

      await client.connect();
      await client.disconnect(reason: 'user_logout');
      clock.advance(const Duration(seconds: 10));
      await Future<void>.delayed(Duration.zero);

      expect(client.connectionState, RealtimeConnectionState.disconnected);
      expect(transport.connectCalls, 1);
      expect(client.reconnectionMetrics.totalAttempts, 0);
    });

    test('rejects transports with competing native reconnection', () {
      final badTransport = FakeTransport(
        capabilities: const TransportCapabilities(
          protocolName: 'bad',
          managesOwnReconnection: true,
        ),
      );
      expect(
        () => RealtimeClient(
          transport: badTransport,
          config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
        ),
        throwsA(isA<ConfigurationException>()),
      );
      unawaited(badTransport.dispose());
    });

    test('dispose is idempotent and prevents subsequent connects', () async {
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      await client.connect();
      await client.dispose();
      await client.dispose();

      expect(transport.disposeCalls, 1);
      expect(client.connect, throwsA(isA<DisposedException>()));
    });
  });
}
