## 0.1.1

- Added developer attribution, photo, GitHub, and portfolio links to README.
- Added clickable `pub.dev` links to companion packages.

## 0.1.0

- Initial release of `realtime_orchestrator`.
- Added transport-agnostic `RealtimeTransport` interface and capability discovery (`TransportCapabilities`).
- Added explicit connection lifecycle state machine (`ConnectionLifecycleManager`).
- Added adaptive reconnection engine with exponential backoff and configurable jitter strategies.
- Added request-response correlation engine with timeouts, cancellation, ACK management, late/duplicate response protection, and pending request recovery policies.
- Added policy-based message delivery engine (`reject`, `drop`, `buffer`, `persist`) with priority, TTL, overflow handling, idempotency keys, and pluggable `MessageStore`.
- Added 8-stage `SessionRecoveryCoordinator`.
- Added typed `EventRouter` with decoders, filters, transforms, error isolation, and event middleware.
- Added logical `ChannelSubscriptionManager` with duplicate prevention and configurable recovery policies.
- Added `AuthLifecycleManager` with deduplicated token refresh and secret redaction.
- Added `HeartbeatMonitor` with latency tracking and connection health evaluation.
- Added unified `DiagnosticsManager`, `HealthSnapshot`, structured events, and `SensitiveDataRedactor`.
- Added ordered `MiddlewarePipeline`, request/response interceptors, and `MultiClientOrchestrator`.
- Added deterministic testing toolkit exported from `package:realtime_orchestrator/testing.dart`.
