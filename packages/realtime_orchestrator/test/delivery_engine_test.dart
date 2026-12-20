import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('MessageDeliveryEngine', () {
    test('enforces reject, drop, buffer, and persist policies offline',
        () async {
      final clock = FakeClock();
      final store = InMemoryMessageStore();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        messageStore: store,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      await expectLater(
        client.send('a', 1, deliveryPolicy: DeliveryPolicy.reject),
        throwsA(isA<DeliveryException>()),
      );

      final dropped =
          await client.send('b', 2, deliveryPolicy: DeliveryPolicy.drop);
      expect(dropped.status, DeliveryStatus.dropped);

      final buffered =
          await client.send('c', 3, deliveryPolicy: DeliveryPolicy.buffer);
      expect(buffered.status, DeliveryStatus.queued);

      final persisted =
          await client.send('d', 4, deliveryPolicy: DeliveryPolicy.persist);
      expect(persisted.status, DeliveryStatus.persisted);
      expect(await store.count(), 1);
      expect(client.inspectQueue().size, 2);

      await client.connect();
      await Future<void>.delayed(Duration.zero);

      expect(
        transport.sentEnvelopes.map((e) => e.event).toList(),
        <String>['c', 'd'],
      );
      expect(await store.count(), 0);
      expect(client.inspectQueue().size, 0);
    });

    test('orders replay by priority then FIFO and skips expired messages',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      await client.send('low-1', null, priority: MessagePriority.low);
      await client.send(
        'expiring',
        null,
        priority: MessagePriority.critical,
        ttl: const Duration(seconds: 5),
      );
      await client.send('norm-1', null, priority: MessagePriority.normal);
      await client.send('crit-1', null, priority: MessagePriority.critical);
      await client.send('norm-2', null, priority: MessagePriority.normal);

      clock.advance(const Duration(seconds: 10));
      await client.connect();

      expect(
        transport.sentEnvelopes.map((e) => e.event).toList(),
        <String>['crit-1', 'norm-1', 'norm-2', 'low-1'],
      );
      expect(client.metricsSnapshot().messagesExpired, 1);
    });

    test('handles queue overflow strategies accurately', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          delivery: const DeliveryConfig(
            maxQueueSize: 2,
            overflowStrategy: QueueOverflowStrategy.dropLowestPriority,
          ),
        ),
      );
      addTearDown(client.dispose);

      await client.send('low', null, priority: MessagePriority.low);
      await client.send('high', null, priority: MessagePriority.high);
      await client.send('critical', null, priority: MessagePriority.critical);

      final queuedEvents =
          client.inspectQueue().messages.map((m) => m.event).toList();
      expect(queuedEvents, <String>['critical', 'high']);
      expect(client.metricsSnapshot().messagesDropped, 1);
    });

    test('suppresses duplicate idempotency keys and blocks sensitive persist',
        () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client.dispose);

      await expectLater(
        client.send(
          'secret.event',
          const <String, Object?>{'pin': '1234'},
          deliveryPolicy: DeliveryPolicy.persist,
          sensitive: true,
        ),
        throwsA(isA<DeliveryException>()),
      );

      await client.connect();
      final first = await client.send(
        'order.create',
        const <String, Object?>{'sku': 'A'},
        idempotencyKey: 'order-1',
      );
      final second = await client.send(
        'order.create',
        const <String, Object?>{'sku': 'A'},
        idempotencyKey: 'order-1',
      );

      expect(first.duplicateSuppressed, isFalse);
      expect(second.duplicateSuppressed, isTrue);
      expect(transport.sentEnvelopes.length, 1);
      expect(client.metricsSnapshot().duplicateMessagesSuppressed, 1);
    });

    test('reloads persisted messages on restart from MessageStore', () async {
      final clock = FakeClock();
      final store = InMemoryMessageStore();
      final firstTransport = FakeTransport();
      final client1 = RealtimeClient(
        transport: firstTransport,
        messageStore: store,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      await client1.send(
        'offline.saved',
        const <String, Object?>{'v': 1},
        deliveryPolicy: DeliveryPolicy.persist,
      );
      await client1.dispose();

      final secondTransport = FakeTransport();
      final client2 = RealtimeClient(
        transport: secondTransport,
        messageStore: store,
        clock: clock,
        config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
      );
      addTearDown(client2.dispose);
      await client2.connect();

      expect(secondTransport.sentEnvelopes.single.event, 'offline.saved');
    });
  });
}
