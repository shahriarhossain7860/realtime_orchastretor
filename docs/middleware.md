# Middleware & Interceptors

## Middleware Pipeline (`RealtimeMiddleware`)

`MiddlewarePipeline` executes onion-style middleware around both outgoing sends and incoming envelopes, sorted by descending `priority`:

- `LoggingMiddleware` — Logs metadata; respects `DiagnosticsConfig.logPayloads` (default `false`) and applies `SensitiveDataRedactor`.
- `RequestMetadataMiddleware` — Injects non-sensitive application metadata on outgoing envelopes.
- `MessageValidationMiddleware` — Enforces `PayloadLimits` byte caps and custom validators.
- `SerializationMiddleware` — Transforms outgoing/incoming payloads.
- `PerformanceMiddleware` — Measures pipeline latency per event and direction.

Setting `context.aborted = true` short-circuits remaining stages cleanly.

## Request & Response Interceptors

- `RequestInterceptor` — Transforms outgoing request envelopes (e.g., request metadata, payload normalization).
- `ResponseInterceptor` — Transforms incoming response envelopes and maps normalized errors via `onError`.

Handshake HTTP headers remain the responsibility of the transport adapter and `AuthProvider` — never application middleware.

## Event Middleware (`EventMiddleware`)

Registered via `client.addEventMiddleware(...)`, allowing inspection, transformation, or suppression of decoded inbound events without exposing authentication credentials.
