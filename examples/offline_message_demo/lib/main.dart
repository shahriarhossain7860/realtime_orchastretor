import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';

Future<void> main() async {
  final store = InMemoryMessageStore();
  final transport = FakeTransport();
  final client = RealtimeClient(
    transport: transport,
    messageStore: store,
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://example.com/realtime'),
      delivery: const DeliveryConfig(
        defaultPolicy: DeliveryPolicy.persist,
        maxQueueSize: 50,
        overflowStrategy: QueueOverflowStrategy.dropLowestPriority,
      ),
    ),
  );

  // Queue messages while offline with mixed priorities.
  await client.send(
    'analytics.track',
    const <String, Object?>{'event': 'screen_view'},
    deliveryPolicy: DeliveryPolicy.persist,
    priority: MessagePriority.low,
  );
  await client.send(
    'chat.send',
    const <String, Object?>{'text': 'Urgent alert!'},
    deliveryPolicy: DeliveryPolicy.persist,
    priority: MessagePriority.critical,
    idempotencyKey: 'urgent-1',
  );

  // ignore: avoid_print
  print('Queued offline: ${client.inspectQueue().size}');

  // Connect triggers automatic replay in priority + FIFO order.
  await client.connect();
  // ignore: avoid_print
  print(
    'Replayed order: '
    '${transport.sentEnvelopes.map((e) => e.event).toList()}',
  );

  await client.dispose();
}
