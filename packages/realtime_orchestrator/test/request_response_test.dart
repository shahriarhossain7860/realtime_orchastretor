import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('RequestResponseEngine via RealtimeClient', () {
    test('completes typed request and tracks lifecycle transitions', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      final states = <RequestLifecycleState>[];
      final sub = client.requestLifecycle.listen((r) => states.add(r.state));
      addTearDown(sub.cancel);

      await client.connect();

      final future = client.request<String>(
        'user.fetch',
        const <String, Object?>{'id': '42'},
        correlationId: 'req-42',
        decoder: (raw) => (raw as Map<Object?, Object?>)['name']! as String,
        metadata: const <String, Object?>{'trace': 'abc'},
      );
      await Future<void>.delayed(Duration.zero);

      expect(transport.sentEnvelopes.single.correlationId, 'req-42');
      expect(transport.sentEnvelopes.single.metadata['trace'], 'abc');

      transport.emitResponse('req-42', const <String, Object?>{'name': 'Ada'});
      expect(await future, 'Ada');

      // Duplicate response after completion is ignored and tracked.
      transport.emitResponse('req-42', const <String, Object?>{'name': 'Dup'});
      await Future<void>.delayed(Duration.zero);

      expect(
        states,
        <RequestLifecycleState>[
          RequestLifecycleState.created,
          RequestLifecycleState.pending,
          RequestLifecycleState.completed,
        ],
      );
      expect(client.metricsSnapshot().duplicateResponses, 1);
    });

    test('times out request and detects late responses safely', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      await client.connect();

      final future = client.request<Object?>(
        'slow.op',
        const <String, Object?>{},
        correlationId: 'req-slow',
        timeout: const Duration(seconds: 2),
      );
      final expectation = expectLater(
        future,
        throwsA(
          isA<RequestException>().having(
              (e) => e.category, 'category', RealtimeErrorCategory.timeout),
        ),
      );

      clock.advance(const Duration(seconds: 3));
      await expectation;

      // Late reply arrives after timeout; must not throw or double-complete.
      transport.emitResponse('req-slow', const <String, Object?>{'ok': true});
      await Future<void>.delayed(Duration.zero);

      expect(client.metricsSnapshot().requestsTimedOut, 1);
      expect(client.metricsSnapshot().lateResponses, 1);
    });

    test('supports cancellation via CancelToken and enforces pending limit',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          request: const RequestConfig(maxPendingRequests: 1),
        ),
      );
      addTearDown(client.dispose);

      await client.connect();

      final token = CancelToken();
      final first = client.request<Object?>(
        'op.1',
        null,
        cancelToken: token,
      );
      final firstExpectation = expectLater(
        first,
        throwsA(
          isA<RequestException>().having(
            (e) => e.category,
            'category',
            RealtimeErrorCategory.cancelled,
          ),
        ),
      );

      await expectLater(
        client.request<Object?>('op.2', null),
        throwsA(isA<RequestException>()),
      );

      token.cancel('user navigated away');
      await firstExpectation;
      expect(client.metricsSnapshot().requestsCancelled, 1);
    });

    test('rejects request when transport lacks correlation or native ACK',
        () async {
      final transport = FakeTransport(
        capabilities: const TransportCapabilities(
          protocolName: 'raw_ws',
          supportsNativeAck: false,
          supportsApplicationCorrelation: false,
        ),
      );
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/raw')),
      );
      addTearDown(client.dispose);
      await client.connect();

      await expectLater(
        client.request<Object?>('ping', null),
        throwsA(isA<TransportCapabilityException>()),
      );
    });

    test('never blindly replays non-idempotent requests on disconnect',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          reconnect: const ReconnectConfig(
            minInterval: Duration(milliseconds: 100),
            jitter: JitterStrategy.none,
          ),
        ),
      );
      addTearDown(client.dispose);

      await client.connect();

      final unsafe = client.request<Object?>(
        'payment.charge',
        const <String, Object?>{'amount': 100},
        correlationId: 'pay-1',
        recoveryPolicy: RequestRecoveryPolicy.replayIfIdempotent,
        idempotent: false,
      );
      final unsafeExpectation = expectLater(
        unsafe,
        throwsA(isA<RequestException>()),
      );

      final safe = client.request<String>(
        'profile.read',
        const <String, Object?>{'id': '1'},
        correlationId: 'read-1',
        recoveryPolicy: RequestRecoveryPolicy.replayIfIdempotent,
        idempotent: true,
        idempotencyKey: 'idem-read-1',
      );
      await Future<void>.delayed(Duration.zero);

      final reconnectingFuture = client.connectionStates.firstWhere(
        (s) => s == RealtimeConnectionState.reconnecting,
      );
      final completedFuture = client.recoveryEvents.firstWhere(
        (e) => e.stage == RecoveryStage.completed,
      );
      transport.simulateDisconnect();
      await unsafeExpectation;
      await reconnectingFuture;

      // Advance past reconnect timer -> safe idempotent request replays.
      clock.advance(const Duration(milliseconds: 150));
      await completedFuture;

      final replayed =
          transport.sentEnvelopes.where((e) => e.correlationId == 'read-1');
      expect(replayed.length, 2);

      transport.emitResponse('read-1', 'ok');
      expect(await safe, 'ok');
    });
  });
}
