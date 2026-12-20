# Transport Adapters

Every adapter implements `RealtimeTransport` and advertises accurate `TransportCapabilities`.

## Required Adapter Contract

1. Disable any native SDK automatic reconnection loop and report `managesOwnReconnection: false`.
2. Expose broadcast streams for `incoming`, `disconnects`, `errors`, and `heartbeats`.
3. Normalize protocol-specific errors into `RealtimeError` categories (`temporary`, `authentication`, `authorization`, `configuration`, `protocol`, `timeout`, `cancelled`).
4. Distinguish intentional client disconnects (`wasIntentional: true`) from unexpected interruptions (`wasIntentional: false`).
5. Make `dispose()` idempotent.
6. Verify compliance using `runTransportContractTests` from `package:realtime_orchestrator/testing.dart`.

## WebSocket vs Socket.IO Capabilities

| Capability | WebSocket (IO) | WebSocket (Web) | Socket.IO |
| --- | --- | --- | --- |
| `supportsNativeAck` | `false` | `false` | `true` |
| `supportsApplicationCorrelation` | opt-in | opt-in | `false` |
| `supportsCustomHandshakeHeaders` | `true` | `false` | configurable |
| `supportsAuthPayload` | `false` | `false` | `true` |
| `supportsServerRooms` | `false` | `false` | `true` |
| `supportsClientInitiatedPing` | with `heartbeatProtocol` | with `heartbeatProtocol` | `false` |
| `heartbeatMode` | `nativeKeepaliveOnly` or `applicationLevel` | `none` or `applicationLevel` | `nativeWithLatency` |
| `managesOwnReconnection` | `false` | `false` | `false` |
