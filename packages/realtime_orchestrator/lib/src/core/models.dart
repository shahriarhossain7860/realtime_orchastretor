import 'package:meta/meta.dart';

import 'errors.dart';

/// Explicit connection lifecycle states enforced by `ConnectionLifecycleManager`.
enum RealtimeConnectionState {
  /// No active connection and no connection attempt in progress.
  disconnected,

  /// Initial or manual connection attempt is currently in progress.
  connecting,

  /// Transport connection is established and ready for traffic.
  connected,

  /// Recovering from an unexpected disconnection or health failure.
  reconnecting,

  /// Graceful disconnect requested by caller or disposal is in progress.
  disconnecting,

  /// Connection terminated in a non-recoverable or exhausted error state.
  failed,
}

/// Evaluated health status reported by `HeartbeatMonitor` and `HealthSnapshot`.
enum ConnectionHealth {
  /// Not enough heartbeat data yet to assess health.
  unknown,

  /// Recent heartbeats succeeded within configured latency/timeout limits.
  healthy,

  /// Latency is elevated or one or more heartbeats were missed.
  degraded,

  /// Missed heartbeat threshold exceeded.
  unhealthy,

  /// Connection is not currently active.
  stale,
}

/// Delivery policy controlling message behavior when immediate send is unavailable.
enum DeliveryPolicy {
  /// Fail immediately with a [DeliveryException] when disconnected.
  reject,

  /// Silently discard the message when disconnected and record drop metrics.
  drop,

  /// Buffer messages in memory up to configured capacity and replay on reconnect.
  buffer,

  /// Persist messages using the configured `MessageStore` and replay on reconnect.
  persist,
}

/// Relative priority of queued outbound messages.
///
/// Within the same priority, messages strictly preserve FIFO sequence order.
enum MessagePriority {
  /// Highest priority (e.g., critical control or safety messages).
  critical(3),

  /// Elevated priority.
  high(2),

  /// Default priority.
  normal(1),

  /// Lowest priority (e.g., analytics or telemetry).
  low(0);

  const MessagePriority(this.rank);

  /// Numeric rank where higher values are dispatched first.
  final int rank;
}

/// Lifecycle state of an outbound message tracked by `MessageDeliveryEngine`.
enum DeliveryStatus {
  /// Message object was constructed.
  created,

  /// Queued in memory awaiting connection/replay.
  queued,

  /// Saved to the pluggable `MessageStore` awaiting connection/replay.
  persisted,

  /// Currently being transmitted through the transport adapter.
  sending,

  /// Handed off to the transport adapter without error.
  sent,

  /// Explicitly acknowledged by the peer/server.
  acknowledged,

  /// Transmission failed (after exhausting retries or due to fatal error).
  failed,

  /// Expired past its TTL prior to delivery.
  expired,

  /// Dropped due to `DeliveryPolicy.drop` or queue overflow eviction.
  dropped,

  /// Rejected due to `DeliveryPolicy.reject` or queue capacity overflow.
  rejected,
}

/// Overflow strategy when the outbound delivery queue reaches `maxQueueSize`.
enum QueueOverflowStrategy {
  /// Reject the newly submitted message with a [DeliveryException].
  rejectNew,

  /// Evict the oldest queued message to make room for the new one.
  dropOldest,

  /// Evict the lowest-priority oldest queued message (only if strictly lower
  /// or equal priority than the incoming message; otherwise reject new).
  dropLowestPriority,
}

/// Lifecycle state of a tracked request in `RequestResponseEngine`.
enum RequestLifecycleState {
  /// Request envelope created prior to dispatch.
  created,

  /// Request dispatched and awaiting a correlated response or acknowledgement.
  pending,

  /// Response or acknowledgement received successfully.
  completed,

  /// Request failed due to transport, server, decoding, or lifecycle error.
  failed,

  /// Request exceeded its timeout before completing.
  timedOut,

  /// Request was cancelled by caller or disposal.
  cancelled,
}

/// Policy determining how an in-flight request is reconciled after disconnection.
enum RequestRecoveryPolicy {
  /// Immediately fail the pending request when the connection drops.
  failOnDisconnect,

  /// Keep waiting until the request timeout elapses or the connection recovers
  /// (does NOT re-send the request automatically).
  waitForReconnect,

  /// Replay the request after reconnection ONLY if the request has an
  /// idempotency key and was explicitly marked `idempotent: true`.
  ///
  /// Non-idempotent requests are never blindly replayed; they fall back to
  /// failing on disconnect to prevent duplicate server-side side effects.
  replayIfIdempotent,
}

/// Lifecycle state of a logical channel subscription.
enum SubscriptionState {
  /// Not currently subscribed.
  unsubscribed,

  /// Subscribe handshake is in progress.
  subscribing,

  /// Active and receiving channel events.
  subscribed,

  /// Unsubscribe handshake is in progress.
  unsubscribing,

  /// Re-establishing subscription during session recovery.
  restoring,

  /// Subscription failed; inspect `lastError` for details.
  failed,
}

/// Policy determining subscription behavior across disconnects and reconnects.
enum SubscriptionRecoveryPolicy {
  /// Automatically restore subscription during session recovery.
  autoRestore,

  /// Mark unsubscribed on disconnect; caller must re-subscribe manually.
  manual,

  /// Remove subscription registration completely when disconnected.
  dropOnDisconnect,
}

/// Ordered stages of `SessionRecoveryCoordinator`.
enum RecoveryStage {
  /// Stage 1: Unexpected connection interruption detected.
  interruptionDetected,

  /// Stage 2: Checking whether recovery is permitted (state, error, attempts).
  evaluatingEligibility,

  /// Stage 3: Refreshing authentication credentials if expired or required.
  refreshingAuth,

  /// Stage 4: Re-establishing the underlying transport connection.
  reconnecting,

  /// Stage 5: Restoring eligible logical channel subscriptions.
  restoringSubscriptions,

  /// Stage 6: Replaying eligible queued/persisted outbound messages.
  replayingMessages,

  /// Stage 7: Reconciling in-flight pending requests per their policies.
  reconcilingRequests,

  /// Stage 8: Recovery finished successfully.
  completed,

  /// Recovery terminated with failure.
  failed,

  /// Recovery was cancelled by manual disconnect, dispose, or caller action.
  cancelled,
}

/// Reason a reconnection cycle was initiated.
enum ReconnectReason {
  /// Underlying transport closed unexpectedly.
  unexpectedDisconnect,

  /// Connection attempt failed with a retryable error.
  connectionError,

  /// Heartbeat monitor detected an unhealthy connection.
  heartbeatTimeout,

  /// Caller reported network restoration (e.g. Wi-Fi/cellular regained).
  networkRestored,

  /// Authentication credentials were refreshed after an auth error.
  authRefreshed,

  /// Caller explicitly invoked manual reconnect.
  manual,
}

/// Source of a heartbeat signal.
enum HeartbeatSource {
  /// Protocol-level WebSocket ping/pong or transport keepalive frame.
  transportNative,

  /// Engine.IO / Socket.IO packet heartbeat.
  socketIoEngine,

  /// Application-level JSON ping/pong envelope.
  applicationLevel,
}

/// Transport-normalized disconnect event.
@immutable
final class TransportDisconnectEvent {
  /// Creates a [TransportDisconnectEvent].
  const TransportDisconnectEvent({
    required this.wasIntentional,
    this.code,
    this.reason,
    this.error,
  });

  /// Whether the disconnect originated from an explicit client disconnect call.
  final bool wasIntentional;

  /// Optional protocol close code (e.g., RFC 6455 close code).
  final int? code;

  /// Optional human-readable close reason.
  final String? reason;

  /// Optional normalized error causing the disconnect.
  final RealtimeError? error;
}

/// Transport-normalized heartbeat event.
@immutable
final class TransportHeartbeatEvent {
  /// Creates a [TransportHeartbeatEvent].
  const TransportHeartbeatEvent({
    required this.source,
    required this.timestamp,
    this.latency,
    this.isPing = false,
  });

  /// Protocol source of the heartbeat signal.
  final HeartbeatSource source;

  /// Timestamp when the heartbeat was observed.
  final DateTime timestamp;

  /// Measured round-trip latency, when available.
  final Duration? latency;

  /// True for a ping event, false for a pong/ack event.
  final bool isPing;
}

/// Envelope exchanged between the orchestration core and transport adapters.
@immutable
final class TransportEnvelope {
  /// Creates a [TransportEnvelope].
  const TransportEnvelope({
    required this.event,
    this.payload,
    this.channel,
    this.correlationId,
    this.idempotencyKey,
    this.metadata = const <String, Object?>{},
    this.isRequest = false,
    this.isResponse = false,
    this.isErrorResponse = false,
    this.expectAck = false,
    this.error,
    this.timestamp,
  });

  /// Logical event name.
  final String event;

  /// Event or message payload (JSON-compatible map/list/primitive/bytes).
  final Object? payload;

  /// Optional logical channel name.
  final String? channel;

  /// Optional correlation ID linking a request and its response.
  final String? correlationId;

  /// Optional client-provided idempotency key for duplicate replay protection.
  final String? idempotencyKey;

  /// Non-sensitive application metadata.
  final Map<String, Object?> metadata;

  /// Whether this envelope represents a request expecting a correlated reply.
  final bool isRequest;

  /// Whether this envelope represents a response to a prior request.
  final bool isResponse;

  /// Whether a response envelope signals an application-level error.
  final bool isErrorResponse;

  /// Whether the sender expects a transport-level acknowledgement.
  final bool expectAck;

  /// Optional normalized error for error responses.
  final RealtimeError? error;

  /// Creation/reception timestamp.
  final DateTime? timestamp;

  /// Returns a copy with selectively replaced fields.
  TransportEnvelope copyWith({
    String? event,
    Object? payload,
    String? channel,
    String? correlationId,
    String? idempotencyKey,
    Map<String, Object?>? metadata,
    bool? isRequest,
    bool? isResponse,
    bool? isErrorResponse,
    bool? expectAck,
    RealtimeError? error,
    DateTime? timestamp,
  }) =>
      TransportEnvelope(
        event: event ?? this.event,
        payload: payload ?? this.payload,
        channel: channel ?? this.channel,
        correlationId: correlationId ?? this.correlationId,
        idempotencyKey: idempotencyKey ?? this.idempotencyKey,
        metadata: metadata ?? this.metadata,
        isRequest: isRequest ?? this.isRequest,
        isResponse: isResponse ?? this.isResponse,
        isErrorResponse: isErrorResponse ?? this.isErrorResponse,
        expectAck: expectAck ?? this.expectAck,
        error: error ?? this.error,
        timestamp: timestamp ?? this.timestamp,
      );
}

/// Outbound message managed by `MessageDeliveryEngine`.
@immutable
final class QueuedMessage {
  /// Creates a [QueuedMessage].
  const QueuedMessage({
    required this.id,
    required this.sequence,
    required this.event,
    required this.deliveryPolicy,
    required this.priority,
    required this.status,
    required this.createdAt,
    required this.maxRetries,
    this.payload,
    this.channel,
    this.idempotencyKey,
    this.metadata = const <String, Object?>{},
    this.expiresAt,
    this.attempts = 0,
    this.lastError,
  });

  /// Reconstructs a [QueuedMessage] from a JSON map produced by [toJson].
  factory QueuedMessage.fromJson(Map<String, Object?> json) => QueuedMessage(
        id: json['id']! as String,
        sequence: (json['sequence']! as num).toInt(),
        event: json['event']! as String,
        payload: json['payload'],
        channel: json['channel'] as String?,
        idempotencyKey: json['idempotencyKey'] as String?,
        metadata: (json['metadata'] as Map<Object?, Object?>?)
                ?.map((k, v) => MapEntry(k.toString(), v)) ??
            const <String, Object?>{},
        deliveryPolicy: DeliveryPolicy.values.byName(
          json['deliveryPolicy']! as String,
        ),
        priority: MessagePriority.values.byName(json['priority']! as String),
        status: DeliveryStatus.values.byName(json['status']! as String),
        createdAt: DateTime.parse(json['createdAt']! as String).toUtc(),
        expiresAt: json['expiresAt'] != null
            ? DateTime.parse(json['expiresAt']! as String).toUtc()
            : null,
        attempts: (json['attempts'] as num?)?.toInt() ?? 0,
        maxRetries: (json['maxRetries'] as num?)?.toInt() ?? 0,
      );

  /// Client-assigned unique message ID.
  final String id;

  /// Monotonic insertion sequence preserving FIFO ordering within priority.
  final int sequence;

  /// Target event name.
  final String event;

  /// Outbound payload.
  final Object? payload;

  /// Optional logical channel name.
  final String? channel;

  /// Optional idempotency key forwarded to the server and tracked locally.
  final String? idempotencyKey;

  /// Non-sensitive message metadata.
  final Map<String, Object?> metadata;

  /// Delivery policy under which this message was submitted.
  final DeliveryPolicy deliveryPolicy;

  /// Queue scheduling priority.
  final MessagePriority priority;

  /// Current lifecycle status.
  final DeliveryStatus status;

  /// Creation timestamp (UTC).
  final DateTime createdAt;

  /// Optional expiration timestamp (UTC).
  final DateTime? expiresAt;

  /// Number of delivery attempts executed so far.
  final int attempts;

  /// Maximum retry attempts allowed on transient send failures.
  final int maxRetries;

  /// Last error recorded while attempting delivery, if any.
  final RealtimeError? lastError;

  /// Whether this message has expired relative to [now].
  bool isExpired(DateTime now) =>
      expiresAt != null && !now.isBefore(expiresAt!);

  /// Converts this message to a [TransportEnvelope].
  TransportEnvelope toEnvelope() => TransportEnvelope(
        event: event,
        payload: payload,
        channel: channel,
        idempotencyKey: idempotencyKey,
        metadata: <String, Object?>{
          ...metadata,
          'messageId': id,
        },
        timestamp: createdAt,
      );

  /// Returns a copy with selectively replaced fields.
  QueuedMessage copyWith({
    DeliveryStatus? status,
    int? attempts,
    RealtimeError? lastError,
    bool clearError = false,
  }) =>
      QueuedMessage(
        id: id,
        sequence: sequence,
        event: event,
        payload: payload,
        channel: channel,
        idempotencyKey: idempotencyKey,
        metadata: metadata,
        deliveryPolicy: deliveryPolicy,
        priority: priority,
        status: status ?? this.status,
        createdAt: createdAt,
        expiresAt: expiresAt,
        attempts: attempts ?? this.attempts,
        maxRetries: maxRetries,
        lastError: clearError ? null : (lastError ?? this.lastError),
      );

  /// Serializes this message for persistence adapters.
  Map<String, Object?> toJson() => <String, Object?>{
        'id': id,
        'sequence': sequence,
        'event': event,
        'payload': payload,
        'channel': channel,
        'idempotencyKey': idempotencyKey,
        'metadata': metadata,
        'deliveryPolicy': deliveryPolicy.name,
        'priority': priority.name,
        'status': status.name,
        'createdAt': createdAt.toIso8601String(),
        'expiresAt': expiresAt?.toIso8601String(),
        'attempts': attempts,
        'maxRetries': maxRetries,
      };
}

/// Receipt returned by `RealtimeClient.send` describing the outcome.
@immutable
final class DeliveryReceipt {
  /// Creates a [DeliveryReceipt].
  const DeliveryReceipt({
    required this.messageId,
    required this.status,
    required this.policy,
    required this.timestamp,
    this.idempotencyKey,
    this.attempts = 0,
    this.ackPayload,
    this.error,
    this.duplicateSuppressed = false,
  });

  /// Client-assigned unique message ID.
  final String messageId;

  /// Terminal or queued status at the time `send` returned.
  final DeliveryStatus status;

  /// Policy applied to the message.
  final DeliveryPolicy policy;

  /// Timestamp of this receipt.
  final DateTime timestamp;

  /// Optional idempotency key associated with the message.
  final String? idempotencyKey;

  /// Number of transmission attempts performed.
  final int attempts;

  /// Server acknowledgement payload, if acknowledged.
  final Object? ackPayload;

  /// Error associated with failure/rejection, if any.
  final RealtimeError? error;

  /// True when an already-acknowledged/in-flight idempotency key was skipped.
  final bool duplicateSuppressed;

  /// Whether the message was successfully handed off or acknowledged.
  bool get isDelivered =>
      status == DeliveryStatus.sent || status == DeliveryStatus.acknowledged;

  /// Whether the message is waiting in a queue/store for replay.
  bool get isPending =>
      status == DeliveryStatus.queued || status == DeliveryStatus.persisted;
}

/// Immutable snapshot of a tracked request record.
@immutable
final class RequestRecord {
  /// Creates a [RequestRecord].
  const RequestRecord({
    required this.id,
    required this.event,
    required this.state,
    required this.createdAt,
    required this.timeout,
    required this.recoveryPolicy,
    required this.idempotent,
    this.idempotencyKey,
    this.channel,
    this.metadata = const <String, Object?>{},
    this.sentAt,
    this.completedAt,
    this.error,
  });

  /// Unique correlation ID.
  final String id;

  /// Request event name.
  final String event;

  /// Current lifecycle state.
  final RequestLifecycleState state;

  /// Time the request record was created.
  final DateTime createdAt;

  /// Configured timeout duration.
  final Duration timeout;

  /// Policy for disconnect/reconnect reconciliation.
  final RequestRecoveryPolicy recoveryPolicy;

  /// Explicit caller declaration that repeating the request is side-effect-safe.
  final bool idempotent;

  /// Optional idempotency key.
  final String? idempotencyKey;

  /// Optional logical channel name.
  final String? channel;

  /// Non-sensitive custom request metadata.
  final Map<String, Object?> metadata;

  /// Time the request was dispatched on the transport.
  final DateTime? sentAt;

  /// Time the request reached a terminal state.
  final DateTime? completedAt;

  /// Failure error, if applicable.
  final RealtimeError? error;

  /// Total elapsed time from dispatch (or creation) until completion.
  Duration? get duration {
    final start = sentAt ?? createdAt;
    final end = completedAt;
    if (end == null) {
      return null;
    }
    return end.difference(start);
  }
}

/// Raw transition notification from `ConnectionLifecycleManager`.
@immutable
final class ConnectionStateChange {
  /// Creates a [ConnectionStateChange].
  const ConnectionStateChange({
    required this.previousState,
    required this.currentState,
    required this.timestamp,
    this.reason,
    this.error,
  });

  /// State prior to transition.
  final RealtimeConnectionState previousState;

  /// Newly entered state.
  final RealtimeConnectionState currentState;

  /// Timestamp of transition.
  final DateTime timestamp;

  /// Optional human-readable transition reason.
  final String? reason;

  /// Optional error associated with transitioning to failed/reconnecting.
  final RealtimeError? error;
}
