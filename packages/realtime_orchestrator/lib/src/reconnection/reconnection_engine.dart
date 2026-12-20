import 'dart:async';

import 'package:meta/meta.dart';

import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import 'retry_strategy.dart';

/// Snapshot of reconnection engine metrics.
@immutable
final class ReconnectionMetrics {
  /// Creates [ReconnectionMetrics].
  const ReconnectionMetrics({
    required this.totalAttempts,
    required this.currentCycleAttempts,
    required this.successfulReconnects,
    required this.failedCycles,
    required this.isScheduled,
    required this.isReconnecting,
    this.lastReason,
    this.nextDelay,
    this.cycleStartedAt,
    this.totalReconnectDuration = Duration.zero,
  });

  final int totalAttempts;
  final int currentCycleAttempts;
  final int successfulReconnects;
  final int failedCycles;
  final bool isScheduled;
  final bool isReconnecting;
  final ReconnectReason? lastReason;
  final Duration? nextDelay;
  final DateTime? cycleStartedAt;
  final Duration totalReconnectDuration;
}

/// Adaptive reconnection scheduler coordinating backoff, jitter, cancellation,
/// network restoration hints, and single-flight retry execution.
final class ReconnectionEngine {
  /// Creates a [ReconnectionEngine].
  ReconnectionEngine({
    required this.config,
    required this.clock,
    required this.diagnostics,
    RetryStrategy? retryStrategy,
  }) : _strategy =
            retryStrategy ?? ExponentialBackoffRetryStrategy(config: config);

  /// Reconnection configuration.
  final ReconnectConfig config;

  /// Clock used for timers and elapsed duration checks.
  final RealtimeClock clock;

  /// Diagnostics manager.
  final DiagnosticsManager diagnostics;

  final RetryStrategy _strategy;

  Timer? _scheduledTimer;
  DateTime? _cycleStartedAt;
  Duration? _lastDelay;
  ReconnectReason? _lastReason;
  int _currentCycleAttempts = 0;
  int _totalAttempts = 0;
  int _successfulReconnects = 0;
  int _failedCycles = 0;
  Duration _totalReconnectDuration = Duration.zero;
  bool _isReconnecting = false;
  bool _disposed = false;
  int _generation = 0;

  /// Whether a retry timer is currently pending.
  bool get isScheduled => _scheduledTimer != null;

  /// Whether a reconnect attempt is actively running.
  bool get isReconnecting => _isReconnecting;

  /// Current retry count inside the active or most recent cycle.
  int get currentCycleAttempts => _currentCycleAttempts;

  /// Total attempts across all cycles.
  int get totalAttempts => _totalAttempts;

  /// Most recent reason a reconnect cycle was started.
  ReconnectReason? get lastReason => _lastReason;

  /// Returns an immutable metrics snapshot.
  ReconnectionMetrics get metrics => ReconnectionMetrics(
        totalAttempts: _totalAttempts,
        currentCycleAttempts: _currentCycleAttempts,
        successfulReconnects: _successfulReconnects,
        failedCycles: _failedCycles,
        isScheduled: isScheduled,
        isReconnecting: _isReconnecting,
        lastReason: _lastReason,
        nextDelay: _lastDelay,
        cycleStartedAt: _cycleStartedAt,
        totalReconnectDuration: _totalReconnectDuration,
      );

  /// Schedules the next reconnection attempt using the configured [RetryStrategy].
  ///
  /// Returns `true` if a retry was scheduled, or `false` if policy forbids
  /// retrying (e.g., max attempts exhausted or permanent error).
  bool schedule({
    required ReconnectReason reason,
    required Future<void> Function(int attempt, ReconnectReason reason) onRetry,
    RealtimeError? lastError,
    bool immediate = false,
  }) {
    if (_disposed) {
      return false;
    }

    // Cancel any stale timer so duplicate retry loops can never exist.
    _scheduledTimer?.cancel();
    _scheduledTimer = null;

    _lastReason = reason;
    _cycleStartedAt ??= clock.now();

    final nextAttempt = _currentCycleAttempts + 1;
    final elapsed = clock.now().difference(_cycleStartedAt!);

    final context = RetryContext(
      attempt: nextAttempt,
      elapsed: elapsed,
      reason: reason,
      previousDelay: _lastDelay,
      lastError: lastError,
    );

    if (!_strategy.shouldRetry(context)) {
      _failedCycles += 1;
      diagnostics.incrementReconnectFailures();
      diagnostics.recordEvent(
        DiagnosticEventType.reconnectFailed,
        level: DiagnosticLevel.error,
        component: 'reconnection',
        message: 'Reconnection aborted for reason "${reason.name}" at attempt '
            '$nextAttempt.',
        attributes: <String, Object?>{
          'reason': reason.name,
          'attempt': nextAttempt,
          'elapsedMs': elapsed.inMilliseconds,
          if (lastError != null) 'errorCategory': lastError.category.name,
        },
        error: lastError,
      );
      _resetCycleState();
      return false;
    }

    final delay = immediate ? Duration.zero : _strategy.nextDelay(context);
    _lastDelay = delay;
    _currentCycleAttempts = nextAttempt;
    final gen = _generation;

    diagnostics.recordEvent(
      DiagnosticEventType.reconnectScheduled,
      level: DiagnosticLevel.info,
      component: 'reconnection',
      message: 'Scheduled reconnect attempt #$nextAttempt in '
          '${delay.inMilliseconds}ms (${reason.name}).',
      attributes: <String, Object?>{
        'attempt': nextAttempt,
        'delayMs': delay.inMilliseconds,
        'reason': reason.name,
      },
    );

    _scheduledTimer = clock.createTimer(delay, () {
      _scheduledTimer = null;
      if (_disposed || gen != _generation) {
        return;
      }
      _runAttempt(nextAttempt, reason, gen, onRetry);
    });
    return true;
  }

  /// Expedites an active scheduled reconnect when the OS reports network recovery.
  bool notifyNetworkRestored({
    required Future<void> Function(int attempt, ReconnectReason reason) onRetry,
  }) {
    if (_disposed || _isReconnecting) {
      return false;
    }
    return schedule(
      reason: ReconnectReason.networkRestored,
      onRetry: onRetry,
      immediate: true,
    );
  }

  void _runAttempt(
    int attempt,
    ReconnectReason reason,
    int gen,
    Future<void> Function(int attempt, ReconnectReason reason) onRetry,
  ) {
    _isReconnecting = true;
    _totalAttempts += 1;
    diagnostics.incrementReconnectAttempts();
    diagnostics.recordEvent(
      DiagnosticEventType.reconnectStarted,
      component: 'reconnection',
      message: 'Starting reconnect attempt #$attempt (${reason.name}).',
      attributes: <String, Object?>{
        'attempt': attempt,
        'reason': reason.name,
      },
    );

    unawaited(
      onRetry(attempt, reason).whenComplete(() {
        if (gen == _generation) {
          _isReconnecting = false;
        }
      }),
    );
  }

  /// Marks the active reconnection cycle as succeeded and resets counters.
  void markSucceeded() {
    if (_cycleStartedAt != null) {
      final elapsed = clock.now().difference(_cycleStartedAt!);
      if (!elapsed.isNegative) {
        _totalReconnectDuration += elapsed;
      }
      _successfulReconnects += 1;
      diagnostics.incrementReconnectSuccesses();
      diagnostics.recordEvent(
        DiagnosticEventType.reconnectSucceeded,
        component: 'reconnection',
        message:
            'Reconnection succeeded after $_currentCycleAttempts attempt(s).',
        attributes: <String, Object?>{
          'attempts': _currentCycleAttempts,
          'durationMs': elapsed.inMilliseconds,
          if (_lastReason != null) 'reason': _lastReason!.name,
        },
      );
    }
    _resetCycleState();
  }

  /// Cancels any pending retry timer and invalidates in-flight callbacks.
  void cancel({String reason = 'cancelled'}) {
    final hadPending = _scheduledTimer != null || _isReconnecting;
    _generation += 1;
    _scheduledTimer?.cancel();
    _scheduledTimer = null;
    _isReconnecting = false;
    _resetCycleState();

    if (hadPending) {
      diagnostics.recordEvent(
        DiagnosticEventType.reconnectCancelled,
        level: DiagnosticLevel.info,
        component: 'reconnection',
        message: 'Pending reconnection cancelled ($reason).',
      );
    }
  }

  void _resetCycleState() {
    _cycleStartedAt = null;
    _lastDelay = null;
    _currentCycleAttempts = 0;
  }

  /// Disposes timers idempotently.
  void dispose() {
    if (_disposed) {
      return;
    }
    cancel(reason: 'disposed');
    _disposed = true;
  }
}
