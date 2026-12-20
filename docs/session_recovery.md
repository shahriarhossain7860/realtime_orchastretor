# Session Recovery Coordinator

`SessionRecoveryCoordinator` executes an ordered 8-stage workflow after unexpected disconnections or unhealthy heartbeats:

1. `interruptionDetected` — Unexpected disconnect or heartbeat timeout detected.
2. `evaluatingEligibility` — Verifies recovery is enabled, disconnect was unintentional, and the failure is not a permanent `configuration` or `authorization` error.
3. `refreshingAuth` — Checks cached credential expiry and runs deduplicated refresh when expired or after authentication failures.
4. `reconnecting` — Re-establishes the underlying transport connection and restarts heartbeat monitoring.
5. `restoringSubscriptions` — Restores channels whose policy is `SubscriptionRecoveryPolicy.autoRestore`.
6. `replayingMessages` — Prunes expired messages and replays eligible queued/persisted messages in priority + FIFO order.
7. `reconcilingRequests` — Replays only pending requests explicitly marked `replayIfIdempotent` with an `idempotencyKey`.
8. `completed` (or `failed` / `cancelled`) — Publishes final recovery status on `client.recoveryEvents`.

Manual disconnects and `dispose()` cancel active recovery cycles immediately.
