# realtime_orchestrator

A transport-agnostic real-time communication orchestration framework for Dart and Flutter — designed to simplify reliable messaging, request management, reconnection, session recovery, and observability across WebSocket and Socket.IO.

> **Beyond Socket Connections, Toward Reliable Real-Time Communication.**

## Core Capabilities

- **Unified Transport Orchestration** — Swap between WebSocket (`realtime_orchestrator_websocket`), Socket.IO (`realtime_orchestrator_socket_io`), or custom adapters without rewriting application event logic.
- **Explicit Connection Lifecycle State Machine** — Prevents invalid transitions, duplicate concurrent connects, and unwanted retries after intentional disconnects.
- **Adaptive Reconnection Engine** — Exponential backoff with none/full/equal/decorrelated jitter, max attempts/duration, custom `RetryStrategy`, network restoration hints, and error-category awareness.
- **Request-Response Engine** — Unique correlation IDs, predictable lifecycle (`created → pending → completed / failed / timedOut / cancelled`), timeouts, cancellation tokens, late/duplicate response protection, native ACKs, and opt-in application correlation.
- **Policy-Based Message Delivery** — `reject`, `drop`, `buffer`, and `persist` policies with priority + FIFO ordering, TTL expiration, overflow strategies, idempotency keys, and pluggable `MessageStore`.
- **8-Stage Session Recovery Coordinator** — Coordinates interruption detection, eligibility checks, auth refresh, reconnect, subscription restoration, queued message replay, pending request reconciliation, and completion reporting.
- **Typed Event Routing & Logical Channels** — Custom decoders, filters, transforms, error isolation, event middleware, duplicate-safe channel subscriptions, and configurable recovery policies.
- **Authentication Lifecycle Manager** — Dynamic credentials, proactive expiry checks, deduplicated concurrent refresh, unauthorized handling, and automatic secret redaction.
- **Diagnostics & Observability** — `healthSnapshot`, `metricsSnapshot()`, structured redacted event stream, heartbeat latency tracking, and pluggable logger.
- **Middleware, Interceptors & Multi-Client Orchestration** — Ordered onion middleware pipeline, request/response interceptors, and isolated `MultiClientOrchestrator`.
- **Deterministic Testing Support** — Import `package:realtime_orchestrator/testing.dart` for `FakeTransport`, `FakeClock`, `FakeAuthProvider`, `FakeSubscriptionHandler`, and `runTransportContractTests`.

## Delivery Guarantees

- **At-most-once**: `DeliveryPolicy.drop` and `DeliveryPolicy.reject`.
- **At-least-once**: `DeliveryPolicy.buffer` and `DeliveryPolicy.persist` with retries/replay.
- **Exactly-once**: Cannot be guaranteed by a client alone. Server-side acknowledgements and idempotency-key deduplication are required alongside client-side `idempotencyKey` tracking.

## Monorepo Packages

| Package | Description |
| --- | --- |
| `realtime_orchestrator` | Pure Dart core orchestration framework & testing toolkit |
| `realtime_orchestrator_websocket` | Cross-platform WebSocket adapter (`web_socket_channel`) |
| `realtime_orchestrator_socket_io` | Socket.IO / Engine.IO adapter (`socket_io_client`) |
| `realtime_orchestrator_flutter` | Flutter scopes, reactive builders, lifecycle observer, & overlay |

## Quick Start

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
    endpoint: Uri.parse('wss://example.com/realtime'),
    reconnect: const ReconnectConfig(enabled: true, maxAttempts: 10),
  ),
);

client.on<String>(
  'chat.message',
  (message) => print(message),
  decoder: (raw) => (raw as Map<String, Object?>)['text'] as String,
);

await client.connect();
await client.send(
  'chat.send',
  {'text': 'Hello'},
  deliveryPolicy: DeliveryPolicy.persist,
  idempotencyKey: 'msg-001',
);
```

## Documentation

- [Architecture](docs/architecture.md)
- [Transport Adapters](docs/transport_adapters.md)
- [Request-Response Lifecycle](docs/request_response.md)
- [Message Delivery Guarantees](docs/message_delivery.md)
- [Session Recovery Sequence](docs/session_recovery.md)
- [Middleware & Interceptors](docs/middleware.md)
- [Troubleshooting](docs/troubleshooting.md)

## Security Notes

- Core logging and diagnostics redact authorization headers, tokens, secrets, and API keys automatically.
- Payload logging is disabled by default (`DiagnosticsConfig.logPayloads = false`).
- Messages marked `sensitive: true` are blocked from `DeliveryPolicy.persist` unless explicitly opted in.
- Always encrypt sensitive records at rest inside custom `MessageStore` implementations.

## Publishing to pub.dev

The root `pubspec.yaml` and `examples/*/pubspec.yaml` set `publish_to: none` intentionally. Publish the 4 packages in order (core package first):

```bash
dart pub publish -C packages/realtime_orchestrator
dart pub publish -C packages/realtime_orchestrator_websocket
dart pub publish -C packages/realtime_orchestrator_socket_io
dart pub publish -C packages/realtime_orchestrator_flutter
```

## Developer

**Developed by:** Sharif Shahriar Hossain

<img src="https://raw.githubusercontent.com/shahriarhossain7860/realtime_orchastretor/main/assets/sharif_shahriar_hossain.jpg" width="160" alt="Sharif Shahriar Hossain" />

- **GitHub:** [https://github.com/shahriarhossain7860](https://github.com/shahriarhossain7860)
- **Portfolio:** [https://sharif-portfolio-web.vercel.app/](https://sharif-portfolio-web.vercel.app/)

## License

MIT — see [LICENSE](LICENSE).
