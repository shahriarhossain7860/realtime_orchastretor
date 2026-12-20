import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator_websocket/realtime_orchestrator_websocket.dart';

final class ChatMessage {
  const ChatMessage({required this.sender, required this.text});

  factory ChatMessage.fromJson(Object? raw) {
    final map = raw! as Map<Object?, Object?>;
    return ChatMessage(
      sender: map['sender']! as String,
      text: map['text']! as String,
    );
  }

  final String sender;
  final String text;
}

Future<void> main() async {
  final client = RealtimeClient(
    transport: WebSocketTransport(
      config: const WebSocketTransportConfig(
        enableCorrelationProtocol: true,
        heartbeatProtocol: WebSocketHeartbeatProtocol(),
      ),
    ),
    authProvider: StaticAuthProvider(
      credentials: const AuthCredentials(accessToken: 'replace-with-token'),
    ),
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://example.com/ws'),
      clientId: 'websocket-chat',
      reconnect: const ReconnectConfig(maxAttempts: 10),
    ),
  );

  final sub = client.on<ChatMessage>(
    'chat.message',
    (msg) {
      // ignore: avoid_print
      print('[${msg.sender}] ${msg.text}');
    },
    decoder: ChatMessage.fromJson,
  );

  client.recoveryEvents.listen((event) {
    // ignore: avoid_print
    print('Recovery stage: ${event.stage.name}');
  });

  await client.connect();
  final history = await client.request<List<Object?>>(
    'chat.history',
    const <String, Object?>{'limit': 20},
    timeout: const Duration(seconds: 10),
    idempotent: true,
    idempotencyKey: 'history-req-1',
  );
  // ignore: avoid_print
  print('Loaded ${history.length} messages.');

  await client.send(
    'chat.send',
    const <String, Object?>{'text': 'Hello WebSocket!'},
    deliveryPolicy: DeliveryPolicy.buffer,
    idempotencyKey: 'chat-msg-001',
  );

  sub.cancel();
  await client.dispose();
}
