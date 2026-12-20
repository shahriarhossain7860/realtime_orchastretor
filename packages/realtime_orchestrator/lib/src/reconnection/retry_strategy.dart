import 'dart:math';

import 'package:meta/meta.dart';

import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';

/// Input provided to [RetryStrategy] when deciding whether and when to retry.
@immutable
final class RetryContext {
  /// Creates a [RetryContext].
  const RetryContext({
    required this.attempt,
    required this.elapsed,
    required this.reason,
    this.previousDelay,
    this.lastError,
  });

  /// 1-indexed upcoming reconnection attempt number.
  final int attempt;

  /// Total elapsed time since the current reconnection cycle began.
  final Duration elapsed;

  /// Reason triggering this reconnection cycle.
  final ReconnectReason reason;

  /// Delay used prior to the previous attempt, if any.
  final Duration? previousDelay;

  /// Normalized error from the latest failed attempt or disconnect.
  final RealtimeError? lastError;
}

/// Pluggable strategy determining retry eligibility and backoff delay.
abstract interface class RetryStrategy {
  /// Returns `true` if a retry should be attempted under [context].
  bool shouldRetry(RetryContext context);

  /// Returns the delay to wait before executing [context.attempt].
  Duration nextDelay(RetryContext context);
}

/// Default exponential backoff retry strategy with configurable jitter.
final class ExponentialBackoffRetryStrategy implements RetryStrategy {
  /// Creates an [ExponentialBackoffRetryStrategy].
  ExponentialBackoffRetryStrategy({
    required this.config,
    Random? random,
  }) : _random = random ?? Random();

  /// Reconnection configuration bounds.
  final ReconnectConfig config;
  final Random _random;

  @override
  bool shouldRetry(RetryContext context) {
    if (!config.enabled) {
      return false;
    }
    if (config.maxAttempts > 0 && context.attempt > config.maxAttempts) {
      return false;
    }
    if (config.maxAttempts == 0) {
      return false;
    }
    if (context.elapsed >= config.maxTotalDuration) {
      return false;
    }
    final error = context.lastError;
    if (error != null) {
      // Never auto-retry permanent configuration or authorization failures.
      if (error.category == RealtimeErrorCategory.configuration ||
          error.category == RealtimeErrorCategory.authorization ||
          error.category == RealtimeErrorCategory.disposed ||
          error.category == RealtimeErrorCategory.cancelled) {
        return false;
      }
      // Auth failures are only retried when refresh-before-retry is enabled
      // and the error was not explicitly marked non-retryable after refresh.
      if (error.category == RealtimeErrorCategory.authentication) {
        return config.refreshAuthBeforeRetry && (error.isRetryable ?? false);
      }
      return error.retryable;
    }
    return true;
  }

  @override
  Duration nextDelay(RetryContext context) {
    final minMs = config.minInterval.inMilliseconds.toDouble();
    final maxMs = config.maxInterval.inMilliseconds.toDouble();

    final expMs =
        minMs * pow(config.backoffFactor, max(0, context.attempt - 1));
    final cappedMs = expMs.clamp(minMs, maxMs);

    final double jitteredMs;
    switch (config.jitter) {
      case JitterStrategy.none:
        jitteredMs = cappedMs;
      case JitterStrategy.full:
        jitteredMs = _random.nextDouble() * cappedMs;
      case JitterStrategy.equal:
        final half = cappedMs / 2.0;
        jitteredMs = half + (_random.nextDouble() * half);
      case JitterStrategy.decorrelated:
        final prevMs =
            (context.previousDelay?.inMilliseconds.toDouble() ?? minMs)
                .clamp(minMs, maxMs);
        final upper = max(minMs, prevMs * 3.0);
        final candidate = minMs + (_random.nextDouble() * (upper - minMs));
        jitteredMs = candidate.clamp(minMs, maxMs);
    }

    final finalMs = jitteredMs.clamp(0.0, maxMs).round();
    return Duration(milliseconds: finalMs);
  }
}
