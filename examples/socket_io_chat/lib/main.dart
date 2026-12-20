import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator_socket_io/realtime_orchestrator_socket_io.dart';

Future<void> main() async {
  final client = RealtimeClient(
    transport: SocketIoTransport(
      config: const SocketIoTransportConfig(
        namespace: '/chat',
        transports: <String>['websocket'],
      ),
    ),
    authProvider: StaticAuthProvider(
      credentials: const AuthCredentials(
        authPayload: <String, Object?>{'token': 'replace-with-jwt'},
      ),
    ),
    config: RealtimeConfig(
      endpoint: Uri.parse('https://example.com'),
      clientId: 'socket-io-chat',
    ),
  );

  client.setSubscriptionHandler(
    SocketIoRoomSubscriptionHandler(
      client: client,
      joinEvent: 'room.join',
      leaveEvent: 'room.leave',
    ),
  );

  await client.connect();
  final room = await client.subscribe('room-general');
  room.on<Map<Object?, Object?>>('chat.message').listen((msg) {
    // ignore: avoid_print
    print('Room message: $msg');
  });

  final ack = await client.request<Object?>(
    'chat.send',
    const <String, Object?>{'room': 'room-general', 'text': 'Hello Socket.IO!'},
    timeout: const Duration(seconds: 5),
  );
  // ignore: avoid_print
  print('Server ACK: $ack');

  await room.unsubscribe();
  await client.dispose();
}
