import 'dart:async';
import 'dart:collection';

import 'package:meta/meta.dart';

import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import '../transport/realtime_transport.dart';
import 'message_store.dart';

/// Immutable snapshot describing current outbound queue utilization.
@immutable
final class QueueSnapshot {
  /// Creates a [QueueSnapshot].
  const QueueSnapshot({
    required this.size,
    required this.capacity,
    required this.messages,
  });

  /// Number of queued/persisted messages awaiting delivery.
  final int size;

  /// Configured maximum capacity.
  final int capacity;

  /// Immutable copy of messages ordered by dispatch priority and FIFO sequence.
  final List<QueuedMessage> messages;

  /// Occupied fraction (`0.0` to `1.0`).
  double get utilization =>
      capacity == 0 ? 0.0 : (size / capacity).clamp(0.0, 1.0);
}

/// Notification emitted whenever an outbound message transitions status.
@immutable
final class DeliveryStatusEvent {
  /// Creates a [DeliveryStatusEvent].
  const DeliveryStatusEvent({
    required this.messageId,
    required this.event,
    required this.status,
    required this.timestamp,
    this.idempotencyKey,
    this.error,
  });

  final String messageId;
  final String event;
  final DeliveryStatus status;
  final DateTime timestamp;
  final String? idempotencyKey;
  final RealtimeError? error;
}

/// Policy-based outbound message delivery engine.
///
/// Delivery guarantee semantics:
/// - **At-most-once**: With `DeliveryPolicy.drop` or `DeliveryPolicy.reject`.
/// - **At-least-once**: With `DeliveryPolicy.buffer` / `DeliveryPolicy.persist`
///   plus retries and reconnection replay.
/// - **Exactly-once**: Cannot be guaranteed by a client alone. Server-side
///   acknowledgements and idempotency-key deduplication are required in
///   addition to client-side `idempotencyKey` tracking.
final class MessageDeliveryEngine {
  /// Creates a [MessageDeliveryEngine].
  MessageDeliveryEngine({
    required this.config,
    required this.clock,
    required this.idGenerator,
    required this.diagnostics,
    MessageStore? store,
  }) : _store = store ?? InMemoryMessageStore();

  /// Delivery configuration.
  final DeliveryConfig config;

  /// Clock used for TTL expiration and timestamps.
  final RealtimeClock clock;

  /// Unique message ID generator.
  final IdGenerator idGenerator;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  final MessageStore _store;
  final List<QueuedMessage> _queue = <QueuedMessage>[];
  final LinkedHashSet<String> _deliveredIdempotencyKeys =
      LinkedHashSet<String>();
  final Set<String> _inFlightIdempotencyKeys = <String>{};
  final StreamController<DeliveryStatusEvent> _statusController =
      StreamController<DeliveryStatusEvent>.broadcast();

  int _sequence = 0;
  bool _initialized = false;
  bool _replaying = false;
  bool _disposed = false;

  /// Current number of messages held in the queue.
  int get queueSize => _queue.length;

  /// Configured queue capacity.
  int get queueCapacity => config.maxQueueSize;

  /// Broadcast stream of message delivery status updates.
  Stream<DeliveryStatusEvent> get statusStream => _statusController.stream;

  /// Restores persisted messages from the configured [MessageStore].
  Future<void> initialize() async {
    if (_initialized || _disposed) {
      return;
    }
    _initialized = true;
    final persisted = await _store.loadAll();
    final now = clock.now();
    for (final message in persisted) {
      if (message.sequence > _sequence) {
        _sequence = message.sequence;
      }
      if (message.isExpired(now)) {
        await _store.remove(message.id);
        _recordStatus(message, DeliveryStatus.expired);
        continue;
      }
      if (_queue.length < config.maxQueueSize) {
        _queue.add(message);
      } else {
        await _store.remove(message.id);
        _recordStatus(message, DeliveryStatus.dropped);
      }
    }
    _sortQueue();
  }

  /// Returns an immutable snapshot of queued messages in dispatch order.
  QueueSnapshot inspectQueue() {
    _sortQueue();
    return QueueSnapshot(
      size: _queue.length,
      capacity: config.maxQueueSize,
      messages: List<QueuedMessage>.unmodifiable(_queue),
    );
  }

  /// Removes all queued and persisted messages.
  Future<void> clearQueue() async {
    _queue.clear();
    await _store.clear();
  }

  /// Submits an outbound message under the chosen [policy].
  Future<DeliveryReceipt> submit({
    required String event,
    required Object? payload,
    required bool Function() isConnected,
    required Future<TransportSendResult> Function(TransportEnvelope envelope)
        dispatch,
    String? channel,
    DeliveryPolicy? policy,
    MessagePriority priority = MessagePriority.normal,
    Duration? ttl,
    String? idempotencyKey,
    Map<String, Object?> metadata = const <String, Object?>{},
    MessageRetryPolicy? retryPolicy,
    bool sensitive = false,
  }) async {
    if (_disposed) {
      throw const DisposedException();
    }
    await initialize();

    final effectivePolicy = policy ?? config.defaultPolicy;
    final effectiveRetry = retryPolicy ?? config.retryPolicy;
    final now = clock.now();
    final effectiveTtl = ttl ?? config.defaultTtl;
    final expiresAt = effectiveTtl != null ? now.add(effectiveTtl) : null;
    final messageId = idGenerator.nextId(prefix: 'msg');

    // Guard against persisting sensitive messages unless explicitly permitted.
    if (sensitive &&
        effectivePolicy == DeliveryPolicy.persist &&
        !config.allowPersistenceForSensitiveMessages) {
      final error = DeliveryException(
        messageId: messageId,
        code: 'sensitive_persistence_blocked',
        message: 'Refusing to persist sensitive message "$event". Set '
            'allowPersistenceForSensitiveMessages to override.',
      );
      _recordRawStatus(
        messageId: messageId,
        event: event,
        status: DeliveryStatus.rejected,
        idempotencyKey: idempotencyKey,
        error: error,
      );
      throw error;
    }

    // Client-side duplicate idempotency guard.
    if (idempotencyKey != null &&
        (_deliveredIdempotencyKeys.contains(idempotencyKey) ||
            _inFlightIdempotencyKeys.contains(idempotencyKey))) {
      diagnostics.incrementDuplicateMessagesSuppressed();
      diagnostics.recordEvent(
        DiagnosticEventType.messageDuplicateSuppressed,
        level: DiagnosticLevel.warning,
        component: 'delivery',
        message: 'Suppressed duplicate outbound message "$event" '
            '(idempotencyKey: $idempotencyKey).',
        attributes: <String, Object?>{
          'messageId': messageId,
          'event': event,
          'idempotencyKey': idempotencyKey,
        },
      );
      return DeliveryReceipt(
        messageId: messageId,
        status: DeliveryStatus.acknowledged,
        policy: effectivePolicy,
        timestamp: now,
        idempotencyKey: idempotencyKey,
        duplicateSuppressed: true,
      );
    }

    _sequence += 1;
    final message = QueuedMessage(
      id: messageId,
      sequence: _sequence,
      event: event,
      payload: payload,
      channel: channel,
      idempotencyKey: idempotencyKey,
      metadata: Map<String, Object?>.unmodifiable(metadata),
      deliveryPolicy: effectivePolicy,
      priority: priority,
      status: DeliveryStatus.created,
      createdAt: now,
      expiresAt: expiresAt,
      maxRetries: effectiveRetry.maxRetries,
    );

    if (!isConnected()) {
      return _handleUnavailable(message, effectivePolicy);
    }

    return _sendWithRetries(
      message,
      dispatch: dispatch,
      retryPolicy: effectiveRetry,
      isConnectedCheck: isConnected,
    );
  }

  Future<DeliveryReceipt> _handleUnavailable(
    QueuedMessage message,
    DeliveryPolicy policy,
  ) async {
    switch (policy) {
      case DeliveryPolicy.reject:
        final error = DeliveryException(
          messageId: message.id,
          code: 'disconnected_reject',
          message:
              'Message "${message.event}" rejected because client is disconnected.',
        );
        _recordStatus(message, DeliveryStatus.rejected, error: error);
        throw error;

      case DeliveryPolicy.drop:
        _recordStatus(message, DeliveryStatus.dropped);
        return DeliveryReceipt(
          messageId: message.id,
          status: DeliveryStatus.dropped,
          policy: policy,
          timestamp: clock.now(),
          idempotencyKey: message.idempotencyKey,
        );

      case DeliveryPolicy.buffer:
        final queued = await _enqueue(message, persist: false);
        return DeliveryReceipt(
          messageId: queued.id,
          status: DeliveryStatus.queued,
          policy: policy,
          timestamp: clock.now(),
          idempotencyKey: queued.idempotencyKey,
        );

      case DeliveryPolicy.persist:
        final persisted = await _enqueue(message, persist: true);
        return DeliveryReceipt(
          messageId: persisted.id,
          status: DeliveryStatus.persisted,
          policy: policy,
          timestamp: clock.now(),
          idempotencyKey: persisted.idempotencyKey,
        );
    }
  }

  Future<QueuedMessage> _enqueue(
    QueuedMessage message, {
    required bool persist,
  }) async {
    await pruneExpired();

    if (_queue.length >= config.maxQueueSize) {
      switch (config.overflowStrategy) {
        case QueueOverflowStrategy.rejectNew:
          final error = DeliveryException(
            messageId: message.id,
            code: 'queue_overflow',
            message:
                'Delivery queue capacity (${config.maxQueueSize}) exceeded.',
          );
          _recordStatus(message, DeliveryStatus.rejected, error: error);
          throw error;

        case QueueOverflowStrategy.dropOldest:
          _sortQueueBySequence();
          final evicted = _queue.removeAt(0);
          await _store.remove(evicted.id);
          _recordStatus(evicted, DeliveryStatus.dropped);
          _sortQueue();

        case QueueOverflowStrategy.dropLowestPriority:
          _sortQueue();
          final candidate = _queue.last;
          if (candidate.priority.rank > message.priority.rank) {
            final error = DeliveryException(
              messageId: message.id,
              code: 'queue_overflow_higher_priority',
              message: 'Delivery queue is full with higher-priority messages.',
            );
            _recordStatus(message, DeliveryStatus.rejected, error: error);
            throw error;
          }
          _queue.removeLast();
          await _store.remove(candidate.id);
          _recordStatus(candidate, DeliveryStatus.dropped);
      }
    }

    final status = persist ? DeliveryStatus.persisted : DeliveryStatus.queued;
    final stored = message.copyWith(status: status);
    if (persist) {
      await _store.save(stored);
    }
    _queue.add(stored);
    _sortQueue();
    _recordStatus(stored, status);
    return stored;
  }

  Future<DeliveryReceipt> _sendWithRetries(
    QueuedMessage message, {
    required Future<TransportSendResult> Function(TransportEnvelope envelope)
        dispatch,
    required MessageRetryPolicy retryPolicy,
    required bool Function() isConnectedCheck,
  }) async {
    final key = message.idempotencyKey;
    if (key != null) {
      _inFlightIdempotencyKeys.add(key);
    }

    var current = message;
    try {
      while (true) {
        if (current.isExpired(clock.now())) {
          _recordStatus(current, DeliveryStatus.expired);
          return DeliveryReceipt(
            messageId: current.id,
            status: DeliveryStatus.expired,
            policy: current.deliveryPolicy,
            timestamp: clock.now(),
            idempotencyKey: key,
            attempts: current.attempts,
          );
        }

        current = current.copyWith(
          status: DeliveryStatus.sending,
          attempts: current.attempts + 1,
        );
        try {
          final result = await dispatch(current.toEnvelope());
          final terminal = result.acknowledged
              ? DeliveryStatus.acknowledged
              : DeliveryStatus.sent;
          if (terminal == DeliveryStatus.sent) {
            _recordStatus(current, DeliveryStatus.sent);
          } else {
            // Track both sent and acknowledged metrics accurately.
            diagnostics.recordDeliveryStatus(DeliveryStatus.sent);
            _recordStatus(current, DeliveryStatus.acknowledged);
          }
          if (key != null) {
            _rememberIdempotencyKey(key);
          }
          return DeliveryReceipt(
            messageId: current.id,
            status: terminal,
            policy: current.deliveryPolicy,
            timestamp: clock.now(),
            idempotencyKey: key,
            attempts: current.attempts,
            ackPayload: result.ackPayload,
          );
        } catch (error, stackTrace) {
          final normalized = RealtimeError.fromObject(
            error,
            stackTrace: stackTrace,
            fallbackCategory: RealtimeErrorCategory.temporary,
          );
          current = current.copyWith(lastError: normalized);

          final canRetry = normalized.retryable &&
              current.attempts <= retryPolicy.maxRetries &&
              isConnectedCheck();
          if (canRetry) {
            final delay = retryPolicy.delayForAttempt(current.attempts);
            if (delay > Duration.zero) {
              await clock.delay(delay);
            }
            continue;
          }

          if ((current.deliveryPolicy == DeliveryPolicy.buffer ||
                  current.deliveryPolicy == DeliveryPolicy.persist) &&
              normalized.retryable) {
            final queued = await _enqueue(
              current,
              persist: current.deliveryPolicy == DeliveryPolicy.persist,
            );
            return DeliveryReceipt(
              messageId: queued.id,
              status: queued.status,
              policy: queued.deliveryPolicy,
              timestamp: clock.now(),
              idempotencyKey: key,
              attempts: queued.attempts,
              error: normalized,
            );
          }

          _recordStatus(current, DeliveryStatus.failed, error: normalized);
          throw DeliveryException(
            messageId: current.id,
            category: normalized.category,
            code: normalized.code,
            message: normalized.message,
            cause: normalized,
            stackTrace: normalized.stackTrace,
          );
        }
      }
    } finally {
      if (key != null) {
        _inFlightIdempotencyKeys.remove(key);
      }
    }
  }

  /// Drops expired messages from both memory and persistence store.
  Future<int> pruneExpired() async {
    final now = clock.now();
    var pruned = 0;
    for (var i = _queue.length - 1; i >= 0; i--) {
      final item = _queue[i];
      if (item.isExpired(now)) {
        _queue.removeAt(i);
        await _store.remove(item.id);
        _recordStatus(item, DeliveryStatus.expired);
        pruned += 1;
      }
    }
    return pruned;
  }

  /// Replays eligible queued/persisted messages in priority + FIFO order.
  ///
  /// Returns the number of successfully replayed messages.
  Future<int> replayQueued({
    required bool Function() isConnected,
    required Future<TransportSendResult> Function(TransportEnvelope envelope)
        dispatch,
    bool continueOnFailure = true,
  }) async {
    if (_disposed || _replaying || _queue.isEmpty) {
      return 0;
    }
    _replaying = true;
    var replayed = 0;
    var sentInBatch = 0;

    try {
      await pruneExpired();
      _sortQueue();

      while (_queue.isNotEmpty && isConnected() && !_disposed) {
        final message = _queue.removeAt(0);
        if (message.isExpired(clock.now())) {
          await _store.remove(message.id);
          _recordStatus(message, DeliveryStatus.expired);
          continue;
        }

        final key = message.idempotencyKey;
        if (key != null && _deliveredIdempotencyKeys.contains(key)) {
          await _store.remove(message.id);
          diagnostics.incrementDuplicateMessagesSuppressed();
          continue;
        }

        try {
          if (key != null) {
            _inFlightIdempotencyKeys.add(key);
          }
          final result = await dispatch(message.toEnvelope());
          await _store.remove(message.id);
          final terminal = result.acknowledged
              ? DeliveryStatus.acknowledged
              : DeliveryStatus.sent;
          if (terminal == DeliveryStatus.acknowledged) {
            diagnostics.recordDeliveryStatus(DeliveryStatus.sent);
          }
          _recordStatus(message, terminal);
          diagnostics.incrementMessagesReplayed();
          diagnostics.recordEvent(
            DiagnosticEventType.messageReplayed,
            level: DiagnosticLevel.debug,
            component: 'delivery',
            message: 'Replayed message "${message.event}" (${message.id}).',
            attributes: <String, Object?>{
              'messageId': message.id,
              'event': message.event,
              'priority': message.priority.name,
            },
          );
          if (key != null) {
            _rememberIdempotencyKey(key);
          }
          replayed += 1;
          sentInBatch += 1;

          if (sentInBatch >= config.replayBatchSize) {
            sentInBatch = 0;
            if (config.replaySpacing > Duration.zero && _queue.isNotEmpty) {
              await clock.delay(config.replaySpacing);
            }
          }
        } catch (error, stackTrace) {
          final normalized = RealtimeError.fromObject(
            error,
            stackTrace: stackTrace,
            fallbackCategory: RealtimeErrorCategory.temporary,
          );
          final updated = message.copyWith(
            attempts: message.attempts + 1,
            lastError: normalized,
          );
          if (normalized.retryable && updated.attempts <= updated.maxRetries) {
            _queue.insert(0, updated);
            if (updated.deliveryPolicy == DeliveryPolicy.persist) {
              await _store.update(updated);
            }
            if (!continueOnFailure || !isConnected()) {
              break;
            }
          } else {
            await _store.remove(updated.id);
            _recordStatus(updated, DeliveryStatus.failed, error: normalized);
            if (!continueOnFailure) {
              rethrow;
            }
          }
        } finally {
          if (key != null) {
            _inFlightIdempotencyKeys.remove(key);
          }
        }
      }
    } finally {
      _replaying = false;
    }
    return replayed;
  }

  void _sortQueue() {
    _queue.sort((a, b) {
      final byPriority = b.priority.rank.compareTo(a.priority.rank);
      if (byPriority != 0) {
        return byPriority;
      }
      return a.sequence.compareTo(b.sequence);
    });
  }

  void _sortQueueBySequence() {
    _queue.sort((a, b) => a.sequence.compareTo(b.sequence));
  }

  void _rememberIdempotencyKey(String key) {
    _deliveredIdempotencyKeys.remove(key);
    _deliveredIdempotencyKeys.add(key);
    while (
        _deliveredIdempotencyKeys.length > config.maxTrackedIdempotencyKeys) {
      _deliveredIdempotencyKeys.remove(_deliveredIdempotencyKeys.first);
    }
  }

  void _recordStatus(
    QueuedMessage message,
    DeliveryStatus status, {
    RealtimeError? error,
  }) =>
      _recordRawStatus(
        messageId: message.id,
        event: message.event,
        status: status,
        idempotencyKey: message.idempotencyKey,
        error: error,
      );

  void _recordRawStatus({
    required String messageId,
    required String event,
    required DeliveryStatus status,
    String? idempotencyKey,
    RealtimeError? error,
  }) {
    diagnostics.recordDeliveryStatus(status);
    final diagType = switch (status) {
      DeliveryStatus.queued => DiagnosticEventType.messageQueued,
      DeliveryStatus.persisted => DiagnosticEventType.messagePersisted,
      DeliveryStatus.sent => DiagnosticEventType.messageSent,
      DeliveryStatus.acknowledged => DiagnosticEventType.messageAcknowledged,
      DeliveryStatus.dropped => DiagnosticEventType.messageDropped,
      DeliveryStatus.rejected => DiagnosticEventType.messageRejected,
      DeliveryStatus.expired => DiagnosticEventType.messageExpired,
      _ => null,
    };

    if (diagType != null) {
      diagnostics.recordEvent(
        diagType,
        level: status == DeliveryStatus.rejected ||
                status == DeliveryStatus.expired
            ? DiagnosticLevel.warning
            : DiagnosticLevel.debug,
        component: 'delivery',
        message: 'Message "$event" ($messageId) -> ${status.name}.',
        attributes: <String, Object?>{
          'messageId': messageId,
          'event': event,
          'status': status.name,
          if (idempotencyKey != null) 'idempotencyKey': idempotencyKey,
        },
        error: error,
      );
    }

    if (!_statusController.isClosed) {
      _statusController.add(
        DeliveryStatusEvent(
          messageId: messageId,
          event: event,
          status: status,
          timestamp: clock.now(),
          idempotencyKey: idempotencyKey,
          error: error,
        ),
      );
    }
  }

  /// Disposes stream controllers and closes the persistence store idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    await _statusController.close();
    await _store.close();
  }
}
