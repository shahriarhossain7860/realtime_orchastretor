# Troubleshooting

## `ConfigurationException: competing_reconnection`

Your custom transport adapter reported `capabilities.managesOwnReconnection == true`. Disable the underlying SDK's native auto-reconnect loop (for `socket_io_client`, `SocketIoTransport` automatically enforces `'reconnection': false`).

## `TransportCapabilityException` on `request()`

The active transport does not declare `supportsNativeAck` or `supportsApplicationCorrelation`. For `WebSocketTransport`, enable application-level correlation framing only if your server echoes `correlationId`:

```dart
WebSocketTransport(
  config: const WebSocketTransportConfig(enableCorrelationProtocol: true),
)
```

## Custom Headers Not Sent on Flutter Web

Browsers do not allow custom HTTP headers during WebSocket handshakes. Pass credentials via `AuthCredentials.queryParameters` (for WebSocket) or `AuthCredentials.authPayload` (for Socket.IO).

## Reconnection Stops Immediately

Check `client.healthSnapshot.lastError?.category`. Permanent `configuration`, `authorization`, and non-retryable `authentication` failures intentionally halt automatic retries.

## Messages Rejected When Persisting Sensitive Data

Messages marked `sensitive: true` refuse `DeliveryPolicy.persist` by default. Either switch to `DeliveryPolicy.buffer`/`reject`, or configure `DeliveryConfig(allowPersistenceForSensitiveMessages: true)` together with an encrypted `MessageStore`.
