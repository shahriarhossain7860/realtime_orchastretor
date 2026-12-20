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
    config: RealtimeConfig(
      endpoint: Uri.parse('https://example.com'),
    ),
  );

  client.setSubscriptionHandler(
    SocketIoRoomSubscriptionHandler(client: client),
  );

  // ignore: avoid_print
  print('Native ACK support: ${client.capabilities.supportsNativeAck}');
  // ignore: avoid_print
  print('Owns reconnection: ${client.capabilities.managesOwnReconnection}');
  await client.dispose();
}
