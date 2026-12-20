# realtime_orchestrator_socket_io

Socket.IO transport adapter for [`realtime_orchestrator`](https://pub.dev/packages/realtime_orchestrator), built on `socket_io_client`.

## Architectural Guarantees

- Uses genuine Engine.IO / Socket.IO semantics (`socket_io_client`), never treating Socket.IO as a raw WebSocket.
- Explicitly enforces `autoConnect: false` and `reconnection: false` so native Socket.IO retries never compete with `realtime_orchestrator`'s `ReconnectionEngine`.
- Uses native Socket.IO acknowledgements (`emitWithAck`) with timeout and duplicate/late-ACK protection.
- Forwards Engine.IO `ping` / `pong` heartbeat events with `HeartbeatSource.socketIoEngine`.
- Keeps server-side Socket.IO room semantics outside the core package via `SocketIoRoomSubscriptionHandler`.

## Usage

```dart
import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator_socket_io/realtime_orchestrator_socket_io.dart';

final transport = SocketIoTransport(
  config: const SocketIoTransportConfig(
    namespace: '/chat',
    transports: ['websocket'],
  ),
);

final client = RealtimeClient(
  transport: transport,
  config: RealtimeConfig(
    endpoint: Uri.parse('https://example.com'),
  ),
);

client.setSubscriptionHandler(
  SocketIoRoomSubscriptionHandler(client: client),
);
```

## Platform Notes

- Supports Android, iOS, macOS, Windows, Linux, and Web.
- On Web, set `supportsCustomHandshakeHeaders: false` and pass tokens via `AuthCredentials.authPayload` instead of HTTP headers.

## Links

- [Repository & Full Documentation](https://github.com/shahriarhossain7860/realtime_orchastretor)
- [Issue Tracker](https://github.com/shahriarhossain7860/realtime_orchastretor/issues)

## Developer

**Developed by:** Sharif Shahriar Hossain

<img src="https://raw.githubusercontent.com/shahriarhossain7860/realtime_orchastretor/main/assets/sharif_shahriar_hossain.jpg" width="160" alt="Sharif Shahriar Hossain" />

- **GitHub:** [https://github.com/shahriarhossain7860](https://github.com/shahriarhossain7860)
- **Portfolio:** [https://sharif-portfolio-web.vercel.app/](https://sharif-portfolio-web.vercel.app/)
