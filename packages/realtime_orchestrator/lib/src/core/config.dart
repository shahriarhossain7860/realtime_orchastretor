import 'package:meta/meta.dart';

import 'models.dart';

/// Strategy used to randomize reconnection backoff delays.
enum JitterStrategy {
  /// Deterministic exponential backoff with no randomization.
  none,

  /// Random value uniformly distributed in `[0, computedDelay]`.
  full,

  /// Half fixed delay plus half randomized value: `delay/2 + rand(0, delay/2)`.
  equal,

  /// AWS-style decorrelated jitter bounded by `[minInterval, maxInterval]`.
  decorrelated,
}

/// Configuration for the adaptive reconnection engine.
@immutable
final class ReconnectConfig {
  /// Creates a [ReconnectConfig].
  const ReconnectConfig({
    this.enabled = true,
    this.maxAttempts = 10,
    this.maxTotalDuration = const Duration(minutes: 5),
    this.minInterval = const Duration(milliseconds: 500),
    this.maxInterval = const Duration(seconds: 30),
    this.backoffFactor = 2.0,
    this.jitter = JitterStrategy.full,
    this.refreshAuthBeforeRetry = true,
    this.reconnectOnHeartbeatFailure = true,
  })  : assert(maxAttempts >= 0, 'maxAttempts must be non-negative'),
        assert(backoffFactor >= 1.0, 'backoffFactor must be >= 1.0');

  /// Whether automatic reconnection is enabled.
  final bool enabled;

  /// Maximum number of consecutive reconnection attempts (`0` disables retries).
  final int maxAttempts;

  /// Maximum total elapsed wall time allowed across one reconnection cycle.
  final Duration maxTotalDuration;

  /// Minimum delay between reconnection attempts.
  final Duration minInterval;

  /// Maximum delay cap between reconnection attempts.
  final Duration maxInterval;

  /// Exponential multiplier applied on each attempt.
  final double backoffFactor;

  /// Jitter strategy applied to computed delays.
  final JitterStrategy jitter;

  /// Whether to ask `AuthLifecycleManager` to refresh credentials when expired
  /// or after auth errors before retrying.
  final bool refreshAuthBeforeRetry;

  /// Whether unhealthy heartbeat status triggers automatic reconnection.
  final bool reconnectOnHeartbeatFailure;
}

/// Configuration for `HeartbeatMonitor`.
@immutable
final class HeartbeatConfig {
  /// Creates a [HeartbeatConfig].
  const HeartbeatConfig({
    this.enabled = true,
    this.interval = const Duration(seconds: 25),
    this.timeout = const Duration(seconds: 10),
    this.maxMissedHeartbeats = 2,
    this.latencyWindowSize = 20,
    this.degradedLatencyThreshold = const Duration(seconds: 2),
  })  : assert(maxMissedHeartbeats >= 1, 'maxMissedHeartbeats must be >= 1'),
        assert(latencyWindowSize >= 1, 'latencyWindowSize must be >= 1');

  /// Whether active heartbeat monitoring is enabled while connected.
  final bool enabled;

  /// Interval between ping probes (or expected heartbeat windows).
  final Duration interval;

  /// Maximum time to wait for a heartbeat response before marking it missed.
  final Duration timeout;

  /// Consecutive missed heartbeats required before reporting `unhealthy`.
  final int maxMissedHeartbeats;

  /// Number of recent RTT samples retained for rolling average calculations.
  final int latencyWindowSize;

  /// RTT threshold above which connection health is reported as `degraded`.
  final Duration degradedLatencyThreshold;
}

/// Configuration for `RequestResponseEngine`.
@immutable
final class RequestConfig {
  /// Creates a [RequestConfig].
  const RequestConfig({
    this.defaultTimeout = const Duration(seconds: 10),
    this.maxPendingRequests = 256,
    this.defaultRecoveryPolicy = RequestRecoveryPolicy.failOnDisconnect,
    this.requireExplicitCorrelationSupport = true,
    this.lateResponseRetention = const Duration(seconds: 30),
    this.maxTrackedCompletedIds = 512,
  })  : assert(maxPendingRequests >= 1, 'maxPendingRequests must be >= 1'),
        assert(
          maxTrackedCompletedIds >= 1,
          'maxTrackedCompletedIds must be >= 1',
        );

  /// Default timeout for requests when not overridden per call.
  final Duration defaultTimeout;

  /// Maximum concurrent pending requests allowed before rejecting new ones.
  final int maxPendingRequests;

  /// Default policy controlling how pending requests react to disconnects.
  final RequestRecoveryPolicy defaultRecoveryPolicy;

  /// When true, calling `request()` on a transport that reports neither
  /// `supportsNativeAck` nor `supportsApplicationCorrelation` throws a
  /// `TransportCapabilityException`.
  final bool requireExplicitCorrelationSupport;

  /// How long completed/timed-out/cancelled IDs are remembered to classify
  /// late and duplicate responses accurately.
  final Duration lateResponseRetention;

  /// Upper bound on retained terminal correlation IDs to prevent unbounded memory.
  final int maxTrackedCompletedIds;
}

/// Retry policy for individual queued outbound messages.
@immutable
final class MessageRetryPolicy {
  /// Creates a [MessageRetryPolicy].
  const MessageRetryPolicy({
    this.maxRetries = 3,
    this.retryDelay = const Duration(milliseconds: 500),
    this.backoffFactor = 2.0,
    this.maxRetryDelay = const Duration(seconds: 15),
  })  : assert(maxRetries >= 0, 'maxRetries must be non-negative'),
        assert(backoffFactor >= 1.0, 'backoffFactor must be >= 1.0');

  /// Maximum delivery retry attempts after initial dispatch failure.
  final int maxRetries;

  /// Initial delay before retrying a failed send.
  final Duration retryDelay;

  /// Backoff multiplier across retry attempts.
  final double backoffFactor;

  /// Upper cap on retry delay.
  final Duration maxRetryDelay;

  /// Computes the delay before retry number [attempt] (1-indexed).
  Duration delayForAttempt(int attempt) {
    var ms = retryDelay.inMilliseconds.toDouble();
    for (var i = 1; i < attempt; i++) {
      ms *= backoffFactor;
    }
    final capped = ms.clamp(0, maxRetryDelay.inMilliseconds.toDouble()).round();
    return Duration(milliseconds: capped);
  }
}

/// Configuration for `MessageDeliveryEngine`.
@immutable
final class DeliveryConfig {
  /// Creates a [DeliveryConfig].
  const DeliveryConfig({
    this.defaultPolicy = DeliveryPolicy.buffer,
    this.maxQueueSize = 500,
    this.overflowStrategy = QueueOverflowStrategy.rejectNew,
    this.defaultTtl = const Duration(minutes: 10),
    this.retryPolicy = const MessageRetryPolicy(),
    this.replayOnReconnect = true,
    this.replayBatchSize = 25,
    this.replaySpacing = Duration.zero,
    this.maxTrackedIdempotencyKeys = 1000,
    this.allowPersistenceForSensitiveMessages = false,
  })  : assert(maxQueueSize >= 1, 'maxQueueSize must be >= 1'),
        assert(replayBatchSize >= 1, 'replayBatchSize must be >= 1'),
        assert(
          maxTrackedIdempotencyKeys >= 1,
          'maxTrackedIdempotencyKeys must be >= 1',
        );

  /// Default policy when `send()` does not specify one explicitly.
  final DeliveryPolicy defaultPolicy;

  /// Maximum number of messages buffered in memory/queue.
  final int maxQueueSize;

  /// Behavior when attempting to enqueue while at capacity.
  final QueueOverflowStrategy overflowStrategy;

  /// Default expiration duration for queued/persisted messages.
  final Duration? defaultTtl;

  /// Default retry policy for transient send failures.
  final MessageRetryPolicy retryPolicy;

  /// Whether queued/persisted messages replay automatically after reconnect.
  final bool replayOnReconnect;

  /// Number of messages dispatched per replay batch.
  final int replayBatchSize;

  /// Optional pacing delay inserted between replay batches.
  final Duration replaySpacing;

  /// Maximum number of idempotency keys retained in memory for duplicate guards.
  final int maxTrackedIdempotencyKeys;

  /// Security guardrail: messages marked `sensitive: true` are never persisted
  /// unless explicitly opted in here.
  final bool allowPersistenceForSensitiveMessages;
}

/// Configuration for `SessionRecoveryCoordinator`.
@immutable
final class RecoveryConfig {
  /// Creates a [RecoveryConfig].
  const RecoveryConfig({
    this.enabled = true,
    this.refreshAuth = true,
    this.restoreSubscriptions = true,
    this.replayMessages = true,
    this.reconcileRequests = true,
    this.continueOnSubscriptionFailure = true,
    this.continueOnReplayFailure = true,
  });

  /// Enables coordinated recovery after unexpected disconnections.
  final bool enabled;

  /// Executes stage 3 (authentication refresh check).
  final bool refreshAuth;

  /// Executes stage 5 (channel subscription restoration).
  final bool restoreSubscriptions;

  /// Executes stage 6 (queued/persisted message replay).
  final bool replayMessages;

  /// Executes stage 7 (pending request reconciliation).
  final bool reconcileRequests;

  /// If true, a single failed channel restoration records the error and allows
  /// remaining stages to continue.
  final bool continueOnSubscriptionFailure;

  /// If true, replay failures record diagnostics and allow recovery to finish.
  final bool continueOnReplayFailure;
}

/// Payload safety limits enforced on outgoing and incoming envelopes.
@immutable
final class PayloadLimits {
  /// Creates [PayloadLimits].
  const PayloadLimits({
    this.maxOutgoingBytes = 1024 * 1024, // 1 MiB
    this.maxIncomingBytes = 2 * 1024 * 1024, // 2 MiB
  });

  /// Maximum permitted serialized outgoing payload size in bytes (`null` = unlimited).
  final int? maxOutgoingBytes;

  /// Maximum permitted serialized incoming payload size in bytes (`null` = unlimited).
  final int? maxIncomingBytes;
}

/// Configuration for `DiagnosticsManager`.
@immutable
final class DiagnosticsConfig {
  /// Creates a [DiagnosticsConfig].
  const DiagnosticsConfig({
    this.enabled = true,
    this.logPayloads = false,
    this.emitEventStream = true,
    this.additionalRedactedKeys = const <String>{},
  });

  /// Master switch for diagnostic event recording.
  final bool enabled;

  /// Disabled by default to prevent accidental leakage of sensitive payloads.
  final bool logPayloads;

  /// Whether structured diagnostic events are broadcast on `diagnostics`.
  final bool emitEventStream;

  /// Additional map keys whose values must always be redacted by the logger.
  final Set<String> additionalRedactedKeys;
}

/// Root configuration for a `RealtimeClient` instance.
@immutable
final class RealtimeConfig {
  /// Creates a [RealtimeConfig].
  const RealtimeConfig({
    required this.endpoint,
    this.clientId,
    this.connectTimeout = const Duration(seconds: 15),
    this.disconnectTimeout = const Duration(seconds: 5),
    this.reconnect = const ReconnectConfig(),
    this.heartbeat = const HeartbeatConfig(),
    this.request = const RequestConfig(),
    this.delivery = const DeliveryConfig(),
    this.recovery = const RecoveryConfig(),
    this.diagnostics = const DiagnosticsConfig(),
    this.payloadLimits = const PayloadLimits(),
    this.defaultChannelRecoveryPolicy = SubscriptionRecoveryPolicy.autoRestore,
    this.headers = const <String, String>{},
    this.queryParameters = const <String, String>{},
    this.transportOptions = const <String, Object?>{},
  });

  /// Remote endpoint URI (e.g. `wss://example.com/realtime`).
  final Uri endpoint;

  /// Optional human-readable client identifier for diagnostics & multi-client setups.
  final String? clientId;

  /// Timeout applied to each connection attempt.
  final Duration connectTimeout;

  /// Timeout applied to graceful disconnect calls.
  final Duration disconnectTimeout;

  /// Reconnection configuration.
  final ReconnectConfig reconnect;

  /// Heartbeat and health monitoring configuration.
  final HeartbeatConfig heartbeat;

  /// Request-response engine configuration.
  final RequestConfig request;

  /// Policy-based message delivery configuration.
  final DeliveryConfig delivery;

  /// Session recovery coordinator configuration.
  final RecoveryConfig recovery;

  /// Diagnostics and redaction configuration.
  final DiagnosticsConfig diagnostics;

  /// Payload size validation limits.
  final PayloadLimits payloadLimits;

  /// Default recovery policy for newly subscribed logical channels.
  final SubscriptionRecoveryPolicy defaultChannelRecoveryPolicy;

  /// Static handshake headers passed to transport adapters (sensitive headers
  /// are always redacted from logs).
  final Map<String, String> headers;

  /// Static query parameters passed to transport adapters.
  final Map<String, String> queryParameters;

  /// Escape hatch for transport-specific options.
  final Map<String, Object?> transportOptions;
}
