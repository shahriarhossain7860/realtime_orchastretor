import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('Stress and resource safety', () {
    test('handles high-volume events and concurrent requests cleanly',
        () async {
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/stress'),
          request: const RequestConfig(maxPendingRequests: 200),
          diagnostics: const DiagnosticsConfig(emitEventStream: false),
        ),
      );
      addTearDown(client.dispose);

      var receivedEvents = 0;
      client.on<int>('tick', (_) => receivedEvents += 1);
      await client.connect();

      const eventCount = 1000;
      for (var i = 0; i < eventCount; i++) {
        transport.emitIncoming(TransportEnvelope(event: 'tick', payload: i));
      }

      const requestCount = 150;
      final futures = <Future<int>>[];
      for (var i = 0; i < requestCount; i++) {
        futures.add(
          client.request<int>(
            'compute',
            i,
            correlationId: 'req-$i',
          ),
        );
      }
      await Future<void>.delayed(Duration.zero);

      for (var i = 0; i < requestCount; i++) {
        transport.emitResponse('req-$i', i * 2);
      }

      final values = await Future.wait(futures);
      expect(values.last, (requestCount - 1) * 2);
      expect(receivedEvents, eventCount);
      expect(client.pendingRequests, isEmpty);
      expect(client.metricsSnapshot().requestsCompleted, requestCount);
    });

    test('survives repeated connect/disconnect cycles without timer leaks',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/cycles')),
      );

      for (var i = 0; i < 20; i++) {
        await client.connect();
        expect(client.isConnected, isTrue);
        await client.disconnect();
        expect(client.isConnected, isFalse);
      }

      await client.dispose();
      expect(clock.activeTimerCount, 0);
    });
  });
}
