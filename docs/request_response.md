# Request-Response Engine

`RequestResponseEngine` coordinates correlated request-response exchanges independently of transport APIs.

## Request Lifecycle

```text
created → pending → completed
                  → failed
                  → timedOut
                  → cancelled
```

Every pending request transitions to a terminal state exactly once (first terminal outcome wins).

## Transport Modes

- **Native ACK (`SocketIoTransport`)**: Uses `emitWithAck` when `supportsNativeAck == true`.
- **Application Correlation (`WebSocketTransport`)**: Requires opting in with `WebSocketTransportConfig(enableCorrelationProtocol: true)`. `RequestResponseEngine` rejects requests with `TransportCapabilityException` if neither mode is advertised, ensuring it never assumes every WebSocket server supports request-response.

## Late and Duplicate Response Protection

Terminal correlation IDs remain in a bounded retention window (`lateResponseRetention`, `maxTrackedCompletedIds`). Responses arriving after timeout/cancellation increment `lateResponses`; repeated responses after completion/failure increment `duplicateResponses`.

## Recovery Policies

- `failOnDisconnect`: Default. Immediately fails pending requests when disconnected.
- `waitForReconnect`: Keeps the request pending until timeout or response without re-sending.
- `replayIfIdempotent`: Replays after reconnect ONLY when both `idempotent: true` AND a non-null `idempotencyKey` are provided. Otherwise fails on disconnect to prevent duplicate server side effects.
