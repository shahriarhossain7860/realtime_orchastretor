# realtime_orchestrator_websocket

Cross-platform WebSocket transport adapter for [`realtime_orchestrator`](https://pub.dev/packages/realtime_orchestrator), built on `web_socket_channel`.

## Features

- Platform-aware IO (`dart:io` headers & `pingInterval`) and Web (`WebSocketChannel.connect`) connectors.
- Accurate capability reporting via `TransportCapabilities` (e.g., `supportsCustomHandshakeHeaders` is `false` on Web browsers).
- Explicit opt-in correlation framing (`enableCorrelationProtocol`) — never assumes every WebSocket server supports request-response automatically.
- Distinct modeling of RFC 6455 keepalive vs optional application-level JSON ping/pong heartbeat probes (`WebSocketHeartbeatProtocol`).
- RFC 6455 close code classification and error normalization.

## Usage

```dart
import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator_websocket/realtime_orchestrator_websocket.dart';

final client = RealtimeClient(
  transport: WebSocketTransport(
    config: const WebSocketTransportConfig(
      enableCorrelationProtocol: true,
      heartbeatProtocol: WebSocketHeartbeatProtocol(),
    ),
  ),
  config: RealtimeConfig(
    endpoint: Uri.parse('wss://example.com/ws'),
  ),
);
```

## Platform Notes

- **Android, iOS, macOS, Windows, Linux**: Supports custom handshake headers and RFC 6455 `nativePingInterval`.
- **Web**: Browser WebSocket APIs prohibit custom handshake headers and custom ping intervals; supply auth tokens via query parameters or subprotocols instead.

## Links

- [Repository & Full Documentation](https://github.com/shahriarhossain7860/realtime_orchastretor)
- [Issue Tracker](https://github.com/shahriarhossain7860/realtime_orchastretor/issues)

## Developer

**Developed by:** Sharif Shahriar Hossain

<img src="https://raw.githubusercontent.com/shahriarhossain7860/realtime_orchastretor/main/assets/sharif_shahriar_hossain.jpg" width="160" alt="Sharif Shahriar Hossain" />

- **GitHub:** [https://github.com/shahriarhossain7860](https://github.com/shahriarhossain7860)
- **Portfolio:** [https://sharif-portfolio-web.vercel.app/](https://sharif-portfolio-web.vercel.app/)
