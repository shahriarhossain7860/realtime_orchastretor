import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';

Future<void> main() async {
  final transport = FakeTransport();
  final client = RealtimeClient(
    transport: transport,
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://example.com/realtime'),
      clientId: 'demo-client',
    ),
  );

  client.on<String>(
    'chat.message',
    (text) {
      // ignore: avoid_print
      print('Received: $text');
    },
    decoder: (raw) => (raw as Map<String, Object?>)['text']! as String,
  );

  await client.connect();

  transport.emitIncoming(
    const TransportEnvelope(
      event: 'chat.message',
      payload: <String, Object?>{'text': 'Hello from realtime_orchestrator!'},
    ),
  );

  final receipt = await client.send(
    'chat.send',
    const <String, Object?>{'text': 'Hi server'},
    deliveryPolicy: DeliveryPolicy.buffer,
    idempotencyKey: 'msg-1',
  );
  // ignore: avoid_print
  print('Delivery status: ${receipt.status.name}');
  // ignore: avoid_print
  print('Health: ${client.healthSnapshot.connectionState.name}');

  await client.dispose();
}
