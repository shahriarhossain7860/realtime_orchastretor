import 'dart:async';

import 'package:meta/meta.dart';

import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import 'logger.dart';
import 'redactor.dart';

/// Event taxonomy emitted on `RealtimeClient.diagnostics`.
enum DiagnosticEventType {
  connectionStateChanged,
  connectionAttempt,
  connectionSucceeded,
  connectionFailed,
  disconnected,
  reconnectScheduled,
  reconnectStarted,
  reconnectSucceeded,
  reconnectFailed,
  reconnectCancelled,
  messageSent,
  messageReceived,
  messageQueued,
  messagePersisted,
  messageReplayed,
  messageDropped,
  messageRejected,
  messageExpired,
  messageAcknowledged,
  messageDuplicateSuppressed,
  requestCreated,
  requestCompleted,
  requestFailed,
  requestTimedOut,
  requestCancelled,
  requestLateResponse,
  requestDuplicateResponse,
  eventDispatched,
  eventListenerError,
  channelSubscribing,
  channelSubscribed,
  channelUnsubscribed,
  channelRestored,
  channelError,
  authCredentialsFetched,
  authRefreshed,
  authFailed,
  authUnauthorized,
  heartbeatPing,
  heartbeatPong,
  heartbeatMissed,
  heartbeatHealthChanged,
  recoveryStageChanged,
  middlewareError,
  error,
}

/// Structured diagnostic notification broadcast by [DiagnosticsManager].
@immutable
final class DiagnosticEvent {
  /// Creates a [DiagnosticEvent].
  const DiagnosticEvent({
    required this.type,
    required this.level,
    required this.timestamp,
    required this.message,
    this.clientId,
    this.attributes = const <String, Object?>{},
    this.error,
  });

  /// Event classification.
  final DiagnosticEventType type;

  /// Severity level.
  final DiagnosticLevel level;

  /// Timestamp when recorded (UTC).
  final DateTime timestamp;

  /// Redacted human-readable description.
  final String message;

  /// Identifier of the originating client, if assigned.
  final String? clientId;

  /// Redacted structured attributes.
  final Map<String, Object?> attributes;

  /// Optional normalized error.
  final RealtimeError? error;

  @override
  String toString() =>
      'DiagnosticEvent(${type.name}, level: ${level.name}, message: $message)';
}

/// Point-in-time statistical snapshot across all orchestration subsystems.
@immutable
final class MetricsSnapshot {
  /// Creates a [MetricsSnapshot].
  const MetricsSnapshot({
    required this.timestamp,
    required this.connectionAttempts,
    required this.successfulConnections,
    required this.failedConnections,
    required this.reconnectAttempts,
    required this.reconnectSuccesses,
    required this.reconnectFailures,
    required this.messagesSent,
    required this.messagesReceived,
    required this.messagesAcknowledged,
    required this.messagesFailed,
    required this.messagesDropped,
    required this.messagesRejected,
    required this.messagesExpired,
    required this.messagesReplayed,
    required this.duplicateMessagesSuppressed,
    required this.deliveryStatusCounts,
    required this.requestsCreated,
    required this.requestsCompleted,
    required this.requestsFailed,
    required this.requestsTimedOut,
    required this.requestsCancelled,
    required this.lateResponses,
    required this.duplicateResponses,
    required this.eventsDispatched,
    required this.eventListenerErrors,
    required this.heartbeatsSent,
    required this.heartbeatsReceived,
    required this.heartbeatsMissed,
    required this.errorCountsByCategory,
    required this.uptime,
    this.lastLatency,
    this.averageLatency,
    this.minLatency,
    this.maxLatency,
    this.lastHeartbeatAt,
  });

  final DateTime timestamp;
  final int connectionAttempts;
  final int successfulConnections;
  final int failedConnections;
  final int reconnectAttempts;
  final int reconnectSuccesses;
  final int reconnectFailures;
  final int messagesSent;
  final int messagesReceived;
  final int messagesAcknowledged;
  final int messagesFailed;
  final int messagesDropped;
  final int messagesRejected;
  final int messagesExpired;
  final int messagesReplayed;
  final int duplicateMessagesSuppressed;
  final Map<DeliveryStatus, int> deliveryStatusCounts;
  final int requestsCreated;
  final int requestsCompleted;
  final int requestsFailed;
  final int requestsTimedOut;
  final int requestsCancelled;
  final int lateResponses;
  final int duplicateResponses;
  final int eventsDispatched;
  final int eventListenerErrors;
  final int heartbeatsSent;
  final int heartbeatsReceived;
  final int heartbeatsMissed;
  final Map<RealtimeErrorCategory, int> errorCountsByCategory;
  final Duration uptime;
  final Duration? lastLatency;
  final Duration? averageLatency;
  final Duration? minLatency;
  final Duration? maxLatency;
  final DateTime? lastHeartbeatAt;

  /// Converts metrics to a JSON-serializable map for telemetry exporters.
  Map<String, Object?> toJson() => <String, Object?>{
        'timestamp': timestamp.toIso8601String(),
        'connectionAttempts': connectionAttempts,
        'successfulConnections': successfulConnections,
        'failedConnections': failedConnections,
        'reconnectAttempts': reconnectAttempts,
        'reconnectSuccesses': reconnectSuccesses,
        'reconnectFailures': reconnectFailures,
        'messagesSent': messagesSent,
        'messagesReceived': messagesReceived,
        'messagesAcknowledged': messagesAcknowledged,
        'messagesFailed': messagesFailed,
        'messagesDropped': messagesDropped,
        'messagesRejected': messagesRejected,
        'messagesExpired': messagesExpired,
        'messagesReplayed': messagesReplayed,
        'duplicateMessagesSuppressed': duplicateMessagesSuppressed,
        'deliveryStatusCounts': <String, int>{
          for (final entry in deliveryStatusCounts.entries)
            entry.key.name: entry.value,
        },
        'requestsCreated': requestsCreated,
        'requestsCompleted': requestsCompleted,
        'requestsFailed': requestsFailed,
        'requestsTimedOut': requestsTimedOut,
        'requestsCancelled': requestsCancelled,
        'lateResponses': lateResponses,
        'duplicateResponses': duplicateResponses,
        'eventsDispatched': eventsDispatched,
        'eventListenerErrors': eventListenerErrors,
        'heartbeatsSent': heartbeatsSent,
        'heartbeatsReceived': heartbeatsReceived,
        'heartbeatsMissed': heartbeatsMissed,
        'errorCountsByCategory': <String, int>{
          for (final entry in errorCountsByCategory.entries)
            entry.key.name: entry.value,
        },
        'uptimeMs': uptime.inMilliseconds,
        'lastLatencyMs': lastLatency?.inMilliseconds,
        'averageLatencyMs': averageLatency?.inMilliseconds,
        'minLatencyMs': minLatency?.inMilliseconds,
        'maxLatencyMs': maxLatency?.inMilliseconds,
        'lastHeartbeatAt': lastHeartbeatAt?.toIso8601String(),
      };
}

/// Lightweight, unified health snapshot exposed via `client.healthSnapshot`.
@immutable
final class HealthSnapshot {
  /// Creates a [HealthSnapshot].
  const HealthSnapshot({
    required this.timestamp,
    required this.connectionState,
    required this.connectionHealth,
    required this.reconnectAttempts,
    required this.pendingRequests,
    required this.queueSize,
    required this.queueCapacity,
    required this.activeSubscriptions,
    required this.uptime,
    required this.sentMessages,
    required this.receivedMessages,
    required this.completedRequests,
    required this.timedOutRequests,
    required this.failedRequests,
    required this.errorCountsByCategory,
    this.clientId,
    this.averageLatency,
    this.lastLatency,
    this.lastHeartbeatAt,
    this.lastError,
  });

  /// Snapshot creation timestamp (UTC).
  final DateTime timestamp;

  /// Optional client identifier.
  final String? clientId;

  /// Current state machine value.
  final RealtimeConnectionState connectionState;

  /// Evaluated heartbeat health.
  final ConnectionHealth connectionHealth;

  /// Reconnection attempts performed during the current/latest cycle.
  final int reconnectAttempts;

  /// Number of in-flight pending requests.
  final int pendingRequests;

  /// Number of messages currently held in the outbound queue/store.
  final int queueSize;

  /// Configured queue capacity.
  final int queueCapacity;

  /// Number of active logical channel subscriptions.
  final int activeSubscriptions;

  /// Current connected session uptime (`Duration.zero` when disconnected).
  final Duration uptime;

  /// Total outbound messages handed to transport.
  final int sentMessages;

  /// Total inbound envelopes received.
  final int receivedMessages;

  /// Total requests completed successfully.
  final int completedRequests;

  /// Total requests timed out.
  final int timedOutRequests;

  /// Total requests failed.
  final int failedRequests;

  /// Rolling error counts keyed by normalized category.
  final Map<RealtimeErrorCategory, int> errorCountsByCategory;

  /// Rolling average heartbeat latency, if available.
  final Duration? averageLatency;

  /// Most recent heartbeat latency sample, if available.
  final Duration? lastLatency;

  /// Timestamp of the last successful heartbeat, if available.
  final DateTime? lastHeartbeatAt;

  /// Most recent error recorded, if any.
  final RealtimeError? lastError;

  /// Fraction of queue capacity currently occupied (`0.0` to `1.0`).
  double get queueUtilization =>
      queueCapacity == 0 ? 0.0 : (queueSize / queueCapacity).clamp(0.0, 1.0);

  /// True when connected and health is not reported as `unhealthy`.
  bool get isHealthy =>
      connectionState == RealtimeConnectionState.connected &&
      connectionHealth != ConnectionHealth.unhealthy;
}

/// Central observability hub collecting metrics, redacted logs, and events.
final class DiagnosticsManager {
  /// Creates a [DiagnosticsManager].
  DiagnosticsManager({
    required this.config,
    required this.clock,
    this.clientId,
    RealtimeLogger? logger,
    SensitiveDataRedactor? redactor,
  })  : _logger = logger ?? const NoOpRealtimeLogger(),
        _redactor = redactor ??
            SensitiveDataRedactor(
              additionalSensitiveKeys: config.additionalRedactedKeys,
            );

  /// Diagnostics configuration.
  final DiagnosticsConfig config;

  /// Clock used for timestamps and uptime calculations.
  final RealtimeClock clock;

  /// Optional client identifier attached to events.
  final String? clientId;

  final RealtimeLogger _logger;
  final SensitiveDataRedactor _redactor;
  final StreamController<DiagnosticEvent> _controller =
      StreamController<DiagnosticEvent>.broadcast();

  bool _disposed = false;

  // Connection counters
  int _connectionAttempts = 0;
  int _successfulConnections = 0;
  int _failedConnections = 0;
  DateTime? _connectedSince;

  // Reconnection counters
  int _reconnectAttempts = 0;
  int _reconnectSuccesses = 0;
  int _reconnectFailures = 0;

  // Message counters
  int _messagesSent = 0;
  int _messagesReceived = 0;
  int _messagesAcknowledged = 0;
  int _messagesFailed = 0;
  int _messagesDropped = 0;
  int _messagesRejected = 0;
  int _messagesExpired = 0;
  int _messagesReplayed = 0;
  int _duplicateMessagesSuppressed = 0;
  final Map<DeliveryStatus, int> _deliveryStatusCounts =
      <DeliveryStatus, int>{};

  // Request counters
  int _requestsCreated = 0;
  int _requestsCompleted = 0;
  int _requestsFailed = 0;
  int _requestsTimedOut = 0;
  int _requestsCancelled = 0;
  int _lateResponses = 0;
  int _duplicateResponses = 0;

  // Event counters
  int _eventsDispatched = 0;
  int _eventListenerErrors = 0;

  // Heartbeat counters & latest values
  int _heartbeatsSent = 0;
  int _heartbeatsReceived = 0;
  int _heartbeatsMissed = 0;
  Duration? _lastLatency;
  Duration? _averageLatency;
  Duration? _minLatency;
  Duration? _maxLatency;
  DateTime? _lastHeartbeatAt;

  // Errors
  final Map<RealtimeErrorCategory, int> _errorCounts =
      <RealtimeErrorCategory, int>{};
  RealtimeError? _lastError;

  /// Broadcast stream of redacted structured diagnostic events.
  Stream<DiagnosticEvent> get stream => _controller.stream;

  /// Redactor instance shared across subsystems.
  SensitiveDataRedactor get redactor => _redactor;

  /// Current session uptime.
  Duration get uptime {
    final since = _connectedSince;
    if (since == null) {
      return Duration.zero;
    }
    final diff = clock.now().difference(since);
    return diff.isNegative ? Duration.zero : diff;
  }

  /// Most recent error recorded.
  RealtimeError? get lastError => _lastError;

  /// Records a structured event, redacting sensitive keys and strings.
  void recordEvent(
    DiagnosticEventType type, {
    required String message,
    DiagnosticLevel level = DiagnosticLevel.info,
    String? component,
    Map<String, Object?> attributes = const <String, Object?>{},
    RealtimeError? error,
  }) {
    if (!config.enabled || _disposed) {
      return;
    }
    final safeMessage = _redactor.redactString(message);
    final sanitizedRaw = _redactor.redact(attributes);
    final safeAttrs = sanitizedRaw is Map<String, Object?>
        ? Map<String, Object?>.unmodifiable(sanitizedRaw)
        : const <String, Object?>{};

    final event = DiagnosticEvent(
      type: type,
      level: level,
      timestamp: clock.now(),
      message: safeMessage,
      clientId: clientId,
      attributes: safeAttrs,
      error: error,
    );

    _logger.log(
      level,
      safeMessage,
      component: component ?? 'orchestrator',
      fields: safeAttrs,
      error: error,
      stackTrace: error?.stackTrace,
    );

    if (config.emitEventStream &&
        _controller.hasListener &&
        !_controller.isClosed) {
      _controller.add(event);
    }
  }

  /// Optionally attaches payload preview only when `config.logPayloads == true`.
  Object? maybePayloadForLog(Object? payload) {
    if (!config.logPayloads) {
      return null;
    }
    return _redactor.redact(payload);
  }

  /// Records a normalized error and increments category counters.
  void recordError(
    RealtimeError error, {
    String? component,
    String? contextMessage,
    DiagnosticEventType type = DiagnosticEventType.error,
  }) {
    _lastError = error;
    _errorCounts[error.category] = (_errorCounts[error.category] ?? 0) + 1;
    recordEvent(
      type,
      level: error.category == RealtimeErrorCategory.cancelled
          ? DiagnosticLevel.debug
          : DiagnosticLevel.error,
      component: component,
      message: contextMessage ?? error.message,
      attributes: <String, Object?>{
        'category': error.category.name,
        if (error.code != null) 'code': error.code,
        if (error.transportName != null) 'transport': error.transportName,
        'retryable': error.retryable,
      },
      error: error,
    );
  }

  /// Updates connection attempt counter.
  void incrementConnectionAttempts() => _connectionAttempts += 1;

  /// Marks session as connected for uptime tracking.
  void markConnected() {
    _successfulConnections += 1;
    _connectedSince = clock.now();
  }

  /// Clears connected timestamp on disconnect or failure.
  void markDisconnected() {
    _connectedSince = null;
  }

  /// Increments failed connection count.
  void incrementFailedConnections() => _failedConnections += 1;

  /// Increments reconnect counters.
  void incrementReconnectAttempts() => _reconnectAttempts += 1;
  void incrementReconnectSuccesses() => _reconnectSuccesses += 1;
  void incrementReconnectFailures() => _reconnectFailures += 1;

  /// Updates delivery counters.
  void recordDeliveryStatus(DeliveryStatus status) {
    _deliveryStatusCounts[status] = (_deliveryStatusCounts[status] ?? 0) + 1;
    switch (status) {
      case DeliveryStatus.sent:
        _messagesSent += 1;
      case DeliveryStatus.acknowledged:
        _messagesAcknowledged += 1;
      case DeliveryStatus.failed:
        _messagesFailed += 1;
      case DeliveryStatus.dropped:
        _messagesDropped += 1;
      case DeliveryStatus.rejected:
        _messagesRejected += 1;
      case DeliveryStatus.expired:
        _messagesExpired += 1;
      case DeliveryStatus.created:
      case DeliveryStatus.queued:
      case DeliveryStatus.persisted:
      case DeliveryStatus.sending:
        break;
    }
  }

  void incrementMessagesReceived() => _messagesReceived += 1;
  void incrementMessagesReplayed() => _messagesReplayed += 1;
  void incrementDuplicateMessagesSuppressed() =>
      _duplicateMessagesSuppressed += 1;

  /// Updates request counters.
  void incrementRequestsCreated() => _requestsCreated += 1;
  void incrementRequestsCompleted() => _requestsCompleted += 1;
  void incrementRequestsFailed() => _requestsFailed += 1;
  void incrementRequestsTimedOut() => _requestsTimedOut += 1;
  void incrementRequestsCancelled() => _requestsCancelled += 1;
  void incrementLateResponses() => _lateResponses += 1;
  void incrementDuplicateResponses() => _duplicateResponses += 1;

  /// Updates event routing counters.
  void incrementEventsDispatched() => _eventsDispatched += 1;
  void incrementEventListenerErrors() => _eventListenerErrors += 1;

  /// Updates heartbeat counters and rolling stats.
  void incrementHeartbeatsSent() => _heartbeatsSent += 1;
  void incrementHeartbeatsMissed() => _heartbeatsMissed += 1;

  void recordHeartbeatPong({
    required DateTime timestamp,
    Duration? latency,
    Duration? averageLatency,
    Duration? minLatency,
    Duration? maxLatency,
  }) {
    _heartbeatsReceived += 1;
    _lastHeartbeatAt = timestamp;
    if (latency != null) {
      _lastLatency = latency;
    }
    if (averageLatency != null) {
      _averageLatency = averageLatency;
    }
    if (minLatency != null) {
      _minLatency = minLatency;
    }
    if (maxLatency != null) {
      _maxLatency = maxLatency;
    }
  }

  /// Returns an immutable metrics snapshot.
  MetricsSnapshot metricsSnapshot() => MetricsSnapshot(
        timestamp: clock.now(),
        connectionAttempts: _connectionAttempts,
        successfulConnections: _successfulConnections,
        failedConnections: _failedConnections,
        reconnectAttempts: _reconnectAttempts,
        reconnectSuccesses: _reconnectSuccesses,
        reconnectFailures: _reconnectFailures,
        messagesSent: _messagesSent,
        messagesReceived: _messagesReceived,
        messagesAcknowledged: _messagesAcknowledged,
        messagesFailed: _messagesFailed,
        messagesDropped: _messagesDropped,
        messagesRejected: _messagesRejected,
        messagesExpired: _messagesExpired,
        messagesReplayed: _messagesReplayed,
        duplicateMessagesSuppressed: _duplicateMessagesSuppressed,
        deliveryStatusCounts:
            Map<DeliveryStatus, int>.unmodifiable(_deliveryStatusCounts),
        requestsCreated: _requestsCreated,
        requestsCompleted: _requestsCompleted,
        requestsFailed: _requestsFailed,
        requestsTimedOut: _requestsTimedOut,
        requestsCancelled: _requestsCancelled,
        lateResponses: _lateResponses,
        duplicateResponses: _duplicateResponses,
        eventsDispatched: _eventsDispatched,
        eventListenerErrors: _eventListenerErrors,
        heartbeatsSent: _heartbeatsSent,
        heartbeatsReceived: _heartbeatsReceived,
        heartbeatsMissed: _heartbeatsMissed,
        errorCountsByCategory:
            Map<RealtimeErrorCategory, int>.unmodifiable(_errorCounts),
        uptime: uptime,
        lastLatency: _lastLatency,
        averageLatency: _averageLatency,
        minLatency: _minLatency,
        maxLatency: _maxLatency,
        lastHeartbeatAt: _lastHeartbeatAt,
      );

  /// Builds a unified [HealthSnapshot] from live subsystem counts.
  HealthSnapshot buildHealthSnapshot({
    required RealtimeConnectionState connectionState,
    required ConnectionHealth connectionHealth,
    required int reconnectAttempts,
    required int pendingRequests,
    required int queueSize,
    required int queueCapacity,
    required int activeSubscriptions,
  }) =>
      HealthSnapshot(
        timestamp: clock.now(),
        clientId: clientId,
        connectionState: connectionState,
        connectionHealth: connectionHealth,
        reconnectAttempts: reconnectAttempts,
        pendingRequests: pendingRequests,
        queueSize: queueSize,
        queueCapacity: queueCapacity,
        activeSubscriptions: activeSubscriptions,
        uptime: uptime,
        sentMessages: _messagesSent,
        receivedMessages: _messagesReceived,
        completedRequests: _requestsCompleted,
        timedOutRequests: _requestsTimedOut,
        failedRequests: _requestsFailed,
        errorCountsByCategory:
            Map<RealtimeErrorCategory, int>.unmodifiable(_errorCounts),
        averageLatency: _averageLatency,
        lastLatency: _lastLatency,
        lastHeartbeatAt: _lastHeartbeatAt,
        lastError: _lastError,
      );

  /// Closes the diagnostics event stream idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    await _controller.close();
  }
}
