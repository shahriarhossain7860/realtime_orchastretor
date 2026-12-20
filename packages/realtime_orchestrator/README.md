# realtime_orchestrator

Transport-agnostic real-time communication orchestration framework for Dart and Flutter.

Provides connection state management, adaptive reconnection, request-response correlation, policy-based message delivery, 8-stage session recovery, typed event routing, logical channels, auth lifecycle coordination, middleware, interceptors, multi-client orchestration, diagnostics, and deterministic test fakes (`package:realtime_orchestrator/testing.dart`).

## Install

```yaml
dependencies:
  realtime_orchestrator: ^0.1.0
  # Add one or more transport adapters:
  realtime_orchestrator_websocket: ^0.1.0
  realtime_orchestrator_socket_io: ^0.1.0
  # Optional Flutter widgets and lifecycle helpers:
  realtime_orchestrator_flutter: ^0.1.0
```

## Example

See [example/main.dart](example/main.dart) for a self-contained runnable example using `FakeTransport`.

## Delivery Guarantees

- **At-most-once**: `DeliveryPolicy.drop`, `DeliveryPolicy.reject`.
- **At-least-once**: `DeliveryPolicy.buffer`, `DeliveryPolicy.persist` with replay.
- **Exactly-once**: Requires server-side acknowledgements and idempotency-key deduplication.

## Supported Platforms

Pure Dart core — runs on Android, iOS, macOS, Windows, Linux, Web, and Dart CLI/server.

## Links

- [Repository & Full Documentation](https://github.com/shahriarhossain7860/realtime_orchastretor)
- [Architecture](https://github.com/shahriarhossain7860/realtime_orchastretor/blob/main/docs/architecture.md)
- [Issue Tracker](https://github.com/shahriarhossain7860/realtime_orchastretor/issues)

## Companion Packages

- [`realtime_orchestrator_websocket`](https://pub.dev/packages/realtime_orchestrator_websocket) — WebSocket transport adapter (`web_socket_channel`)
- [`realtime_orchestrator_socket_io`](https://pub.dev/packages/realtime_orchestrator_socket_io) — Socket.IO transport adapter (`socket_io_client`)
- [`realtime_orchestrator_flutter`](https://pub.dev/packages/realtime_orchestrator_flutter) — Flutter widgets, lifecycle observer, and diagnostics overlay

## Developer

**Developed by:** Sharif Shahriar Hossain

<img src="https://raw.githubusercontent.com/shahriarhossain7860/realtime_orchastretor/main/assets/sharif_shahriar_hossain.jpg" width="160" alt="Sharif Shahriar Hossain" />

- **GitHub:** [https://github.com/shahriarhossain7860](https://github.com/shahriarhossain7860)
- **Portfolio:** [https://sharif-portfolio-web.vercel.app/](https://sharif-portfolio-web.vercel.app/)
