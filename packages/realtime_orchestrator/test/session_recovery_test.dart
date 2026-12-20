import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('SessionRecoveryCoordinator', () {
    test('executes full 8-stage recovery sequence in order', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final auth = FakeAuthProvider(
        credentials: AuthCredentials(
          accessToken: 'expired-token',
          expiresAt: clock.now().add(const Duration(seconds: 60)),
        ),
        refreshedCredentials: AuthCredentials(
          accessToken: 'fresh-token',
          expiresAt: clock.now().add(const Duration(hours: 1)),
        ),
      );
      final subHandler = FakeSubscriptionHandler();
      final client = RealtimeClient(
        transport: transport,
        authProvider: auth,
        subscriptionHandler: subHandler,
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

      final stages = <RecoveryStage>[];
      final recSub = client.recoveryEvents.listen((e) => stages.add(e.stage));
      addTearDown(recSub.cancel);

      await client.connect();
      await client.subscribe('room.alpha');
      await client.subscribe(
        'room.ephemeral',
        recoveryPolicy: SubscriptionRecoveryPolicy.dropOnDisconnect,
      );

      // Force token expiry before disconnect triggers recovery.
      clock.advance(const Duration(seconds: 90));
      transport.simulateDisconnect(
        reason: 'network_lost',
        error: const ConnectionException(message: 'drop'),
      );
      await Future<void>.delayed(Duration.zero);

      // Queue an offline message during interruption.
      await client.send(
        'chat.after_drop',
        const <String, Object?>{'text': 'hello'},
        deliveryPolicy: DeliveryPolicy.buffer,
      );

      // Advance past reconnect timer.
      clock.advance(const Duration(milliseconds: 150));
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      await Future<void>.delayed(Duration.zero);

      expect(
        stages,
        <RecoveryStage>[
          RecoveryStage.interruptionDetected,
          RecoveryStage.evaluatingEligibility,
          RecoveryStage.refreshingAuth,
          RecoveryStage.reconnecting,
          RecoveryStage.restoringSubscriptions,
          RecoveryStage.replayingMessages,
          RecoveryStage.reconcilingRequests,
          RecoveryStage.completed,
        ],
      );
      expect(auth.refreshCalls, 1);
      expect(
        subHandler.subscribes.where((s) => s.isRestore).map((s) => s.channel),
        <String>['room.alpha'],
      );
      expect(transport.sentEnvelopes.single.event, 'chat.after_drop');
      expect(client.isConnected, isTrue);
    });

    test('continues recovery when one subscription restore fails', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final subHandler = FakeSubscriptionHandler();
      final client = RealtimeClient(
        transport: transport,
        subscriptionHandler: subHandler,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          reconnect: const ReconnectConfig(
            minInterval: Duration(milliseconds: 50),
            jitter: JitterStrategy.none,
          ),
        ),
      );
      addTearDown(client.dispose);

      await client.connect();
      await client.subscribe('ok-room');
      await client.subscribe('flaky-room');

      subHandler.failChannels.add('flaky-room');
      final reconnectingFuture = client.connectionStates.firstWhere(
        (s) => s == RealtimeConnectionState.reconnecting,
      );
      final completedFuture = client.recoveryEvents.firstWhere(
        (e) => e.stage == RecoveryStage.completed,
      );
      transport.simulateDisconnect();
      await reconnectingFuture;
      clock.advance(const Duration(milliseconds: 100));
      await completedFuture;

      expect(client.isConnected, isTrue);
      final flakyInfo =
          client.subscriptions.firstWhere((s) => s.channel == 'flaky-room');
      expect(flakyInfo.state, SubscriptionState.failed);
      final okInfo =
          client.subscriptions.firstWhere((s) => s.channel == 'ok-room');
      expect(okInfo.state, SubscriptionState.subscribed);
    });
  });
}
