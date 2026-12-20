import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator_websocket/realtime_orchestrator_websocket.dart';

Future<void> main() async {
  final client = RealtimeClient(
    transport: WebSocketTransport(
      config: const WebSocketTransportConfig(
        enableCorrelationProtocol: true,
        heartbeatProtocol: WebSocketHeartbeatProtocol(),
      ),
    ),
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://example.com/realtime'),
      reconnect: const ReconnectConfig(maxAttempts: 5),
    ),
  );

  // ignore: avoid_print
  print('WebSocket protocol: ${client.capabilities.protocolName}');
  // ignore: avoid_print
  print(
      'Supports headers: ${client.capabilities.supportsCustomHandshakeHeaders}');
  await client.dispose();
}
