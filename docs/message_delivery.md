# Policy-Based Message Delivery

`MessageDeliveryEngine` governs outbound message handling when immediate transmission is unavailable or fails transiently.

## Delivery Policies

| Policy | When Disconnected | Guarantee |
| --- | --- | --- |
| `reject` | Throws `DeliveryException` immediately | At-most-once |
| `drop` | Discards message and increments drop counter | At-most-once |
| `buffer` | Buffers in memory up to `maxQueueSize` and replays on reconnect | At-least-once |
| `persist` | Persists via `MessageStore` and replays on reconnect | At-least-once |

> **Important**: Client code alone cannot guarantee *exactly-once* delivery. True exactly-once processing requires server-side acknowledgements and idempotency-key deduplication.

## Ordering, TTL, and Overflow

- Messages dispatch in descending `MessagePriority` (`critical`, `high`, `normal`, `low`), strictly preserving FIFO `sequence` within equal priority.
- Expired messages (`ttl` / `expiresAt`) are pruned prior to enqueue and replay so stale messages are never replayed.
- Overflow strategies: `rejectNew`, `dropOldest`, `dropLowestPriority`.

## Pluggable Persistence (`MessageStore`)

Implement `MessageStore` with SQLite, Hive, Isar, Drift, or encrypted storage to avoid database dependencies in core. Encrypt sensitive records at rest. Messages flagged `sensitive: true` are blocked from `DeliveryPolicy.persist` unless `DeliveryConfig.allowPersistenceForSensitiveMessages` is explicitly set to `true`.
