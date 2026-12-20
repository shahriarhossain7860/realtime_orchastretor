import 'dart:async';

import 'package:meta/meta.dart';

import '../auth/auth_lifecycle_manager.dart';
import '../auth/auth_provider.dart';
import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';

/// Event emitted at each stage of the 8-stage session recovery workflow.
@immutable
final class RecoveryEvent {
  /// Creates a [RecoveryEvent].
  const RecoveryEvent({
    required this.stage,
    required this.timestamp,
    required this.attempt,
    this.reason,
    this.message,
    this.restoredSubscriptions = 0,
    this.replayedMessages = 0,
    this.reconciledRequests = 0,
    this.subscriptionErrors = const <String, RealtimeError>{},
    this.error,
  });

  final RecoveryStage stage;
  final DateTime timestamp;
  final int attempt;
  final ReconnectReason? reason;
  final String? message;
  final int restoredSubscriptions;
  final int replayedMessages;
  final int reconciledRequests;
  final Map<String, RealtimeError> subscriptionErrors;
  final RealtimeError? error;

  @override
  String toString() =>
      'RecoveryEvent(stage: ${stage.name}, attempt: $attempt, message: $message)';
}

/// Summary outcome returned when a session recovery run completes.
@immutable
final class RecoveryResult {
  /// Creates a [RecoveryResult].
  const RecoveryResult({
    required this.succeeded,
    required this.finalStage,
    required this.restoredSubscriptions,
    required this.replayedMessages,
    required this.reconciledRequests,
    this.subscriptionErrors = const <String, RealtimeError>{},
    this.error,
  });

  final bool succeeded;
  final RecoveryStage finalStage;
  final int restoredSubscriptions;
  final int replayedMessages;
  final int reconciledRequests;
  final Map<String, RealtimeError> subscriptionErrors;
  final RealtimeError? error;
}

/// Coordinates application-level recovery after unexpected disconnection.
///
/// Enforces the ordered 8-stage sequence:
/// 1. Detect connection interruption.
/// 2. Evaluate recovery eligibility.
/// 3. Refresh authentication if necessary.
/// 4. Re-establish the transport connection.
/// 5. Restore eligible channel subscriptions.
/// 6. Process eligible queued/persisted outbound messages.
/// 7. Reconcile pending requests per their configured policies.
/// 8. Publish recovery completion status.
final class SessionRecoveryCoordinator {
  /// Creates a [SessionRecoveryCoordinator].
  SessionRecoveryCoordinator({
    required this.config,
    required this.clock,
    required this.diagnostics,
    required this.authManager,
  });

  /// Recovery stage configuration.
  final RecoveryConfig config;

  /// Clock used for event timestamps.
  final RealtimeClock clock;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  /// Authentication lifecycle manager.
  final AuthLifecycleManager authManager;

  final StreamController<RecoveryEvent> _controller =
      StreamController<RecoveryEvent>.broadcast();

  int _runGeneration = 0;
  bool _recovering = false;
  bool _disposed = false;
  RecoveryStage _currentStage = RecoveryStage.completed;

  /// Broadcast stream of recovery lifecycle events.
  Stream<RecoveryEvent> get events => _controller.stream;

  /// Whether a recovery sequence is actively running.
  bool get isRecovering => _recovering;

  /// Most recent recovery stage emitted.
  RecoveryStage get currentStage => _currentStage;

  /// Executes the full 8-stage recovery sequence.
  Future<RecoveryResult> runRecovery({
    required int attempt,
    required ReconnectReason reason,
    required bool isIntentionalDisconnect,
    required Future<void> Function(AuthCredentials? credentials) reconnect,
    required Future<({int restoredCount, Map<String, RealtimeError> errors})>
            Function()
        restoreSubscriptions,
    required Future<int> Function() replayMessages,
    required Future<int> Function() reconcileRequests,
    RealtimeError? cause,
  }) async {
    if (_disposed) {
      return const RecoveryResult(
        succeeded: false,
        finalStage: RecoveryStage.cancelled,
        restoredSubscriptions: 0,
        replayedMessages: 0,
        reconciledRequests: 0,
      );
    }

    final gen = ++_runGeneration;
    _recovering = true;
    var restoredSubs = 0;
    var replayedMsgs = 0;
    var reconciledReqs = 0;
    var subErrors = const <String, RealtimeError>{};

    bool isCancelled() => _disposed || gen != _runGeneration;

    try {
      // Stage 1: Interruption detected
      _emit(
        RecoveryStage.interruptionDetected,
        attempt: attempt,
        reason: reason,
        message: 'Connection interruption detected (${reason.name}).',
        error: cause,
      );

      // Stage 2: Evaluate eligibility
      _emit(
        RecoveryStage.evaluatingEligibility,
        attempt: attempt,
        reason: reason,
        message: 'Evaluating recovery eligibility.',
      );

      if (!config.enabled || isIntentionalDisconnect) {
        final msg = isIntentionalDisconnect
            ? 'Recovery skipped due to intentional disconnect.'
            : 'Session recovery is disabled by configuration.';
        _emit(
          RecoveryStage.cancelled,
          attempt: attempt,
          reason: reason,
          message: msg,
        );
        return const RecoveryResult(
          succeeded: false,
          finalStage: RecoveryStage.cancelled,
          restoredSubscriptions: 0,
          replayedMessages: 0,
          reconciledRequests: 0,
        );
      }

      if (cause != null &&
          (cause.category == RealtimeErrorCategory.configuration ||
              cause.category == RealtimeErrorCategory.authorization)) {
        _emit(
          RecoveryStage.failed,
          attempt: attempt,
          reason: reason,
          message:
              'Recovery aborted due to non-retryable ${cause.category.name} error.',
          error: cause,
        );
        return RecoveryResult(
          succeeded: false,
          finalStage: RecoveryStage.failed,
          restoredSubscriptions: 0,
          replayedMessages: 0,
          reconciledRequests: 0,
          error: cause,
        );
      }

      // Stage 3: Refresh authentication if necessary
      AuthCredentials? credentials;
      if (config.refreshAuth && authManager.hasAuth) {
        _emit(
          RecoveryStage.refreshingAuth,
          attempt: attempt,
          reason: reason,
          message: 'Checking and refreshing authentication credentials.',
        );
        if (cause?.category == RealtimeErrorCategory.authentication ||
            !authManager.hasValidCachedCredentials) {
          credentials = await authManager.refresh(
            cause?.category == RealtimeErrorCategory.authentication
                ? AuthRefreshReason.unauthorized
                : AuthRefreshReason.reconnecting,
          );
        } else {
          credentials = await authManager.prepareCredentials(isReconnect: true);
        }
        if (isCancelled()) {
          return _cancelledResult(attempt, reason);
        }
      }

      // Stage 4: Re-establish transport connection
      _emit(
        RecoveryStage.reconnecting,
        attempt: attempt,
        reason: reason,
        message: 'Re-establishing transport connection.',
      );
      await reconnect(credentials);
      if (isCancelled()) {
        return _cancelledResult(attempt, reason);
      }

      // Stage 5: Restore eligible subscriptions
      if (config.restoreSubscriptions) {
        _emit(
          RecoveryStage.restoringSubscriptions,
          attempt: attempt,
          reason: reason,
          message: 'Restoring eligible channel subscriptions.',
        );
        final report = await restoreSubscriptions();
        restoredSubs = report.restoredCount;
        subErrors = report.errors;
        if (subErrors.isNotEmpty && !config.continueOnSubscriptionFailure) {
          final firstError = subErrors.values.first;
          _emit(
            RecoveryStage.failed,
            attempt: attempt,
            reason: reason,
            message: 'Subscription restoration failed.',
            subscriptionErrors: subErrors,
            error: firstError,
          );
          return RecoveryResult(
            succeeded: false,
            finalStage: RecoveryStage.failed,
            restoredSubscriptions: restoredSubs,
            replayedMessages: 0,
            reconciledRequests: 0,
            subscriptionErrors: subErrors,
            error: firstError,
          );
        }
        if (isCancelled()) {
          return _cancelledResult(attempt, reason);
        }
      }

      // Stage 6: Replay eligible queued/persisted messages
      if (config.replayMessages) {
        _emit(
          RecoveryStage.replayingMessages,
          attempt: attempt,
          reason: reason,
          message: 'Processing eligible queued messages.',
        );
        try {
          replayedMsgs = await replayMessages();
        } catch (error, stackTrace) {
          if (!config.continueOnReplayFailure) {
            rethrow;
          }
          diagnostics.recordError(
            RealtimeError.fromObject(error, stackTrace: stackTrace),
            component: 'recovery',
          );
        }
        if (isCancelled()) {
          return _cancelledResult(attempt, reason);
        }
      }

      // Stage 7: Reconcile pending requests per policy
      if (config.reconcileRequests) {
        _emit(
          RecoveryStage.reconcilingRequests,
          attempt: attempt,
          reason: reason,
          message: 'Reconciling pending requests.',
        );
        reconciledReqs = await reconcileRequests();
        if (isCancelled()) {
          return _cancelledResult(attempt, reason);
        }
      }

      // Stage 8: Completion
      _emit(
        RecoveryStage.completed,
        attempt: attempt,
        reason: reason,
        message: 'Session recovery completed.',
        restoredSubscriptions: restoredSubs,
        replayedMessages: replayedMsgs,
        reconciledRequests: reconciledReqs,
        subscriptionErrors: subErrors,
      );
      return RecoveryResult(
        succeeded: true,
        finalStage: RecoveryStage.completed,
        restoredSubscriptions: restoredSubs,
        replayedMessages: replayedMsgs,
        reconciledRequests: reconciledReqs,
        subscriptionErrors: subErrors,
      );
    } catch (error, stackTrace) {
      if (isCancelled()) {
        return _cancelledResult(attempt, reason);
      }
      final normalized = RealtimeError.fromObject(
        error,
        stackTrace: stackTrace,
        fallbackCategory: RealtimeErrorCategory.temporary,
      );
      _emit(
        RecoveryStage.failed,
        attempt: attempt,
        reason: reason,
        message: 'Session recovery failed: ${normalized.message}',
        error: normalized,
      );
      return RecoveryResult(
        succeeded: false,
        finalStage: RecoveryStage.failed,
        restoredSubscriptions: restoredSubs,
        replayedMessages: replayedMsgs,
        reconciledRequests: reconciledReqs,
        subscriptionErrors: subErrors,
        error: normalized,
      );
    } finally {
      if (gen == _runGeneration) {
        _recovering = false;
      }
    }
  }

  /// Cancels any active recovery sequence.
  void cancel({String reason = 'Recovery cancelled.'}) {
    final wasRecovering = _recovering;
    _runGeneration += 1;
    _recovering = false;
    if (wasRecovering && !_disposed) {
      _emit(
        RecoveryStage.cancelled,
        attempt: 0,
        message: reason,
      );
    }
  }

  RecoveryResult _cancelledResult(int attempt, ReconnectReason reason) {
    _emit(
      RecoveryStage.cancelled,
      attempt: attempt,
      reason: reason,
      message: 'Session recovery cancelled.',
    );
    return const RecoveryResult(
      succeeded: false,
      finalStage: RecoveryStage.cancelled,
      restoredSubscriptions: 0,
      replayedMessages: 0,
      reconciledRequests: 0,
    );
  }

  void _emit(
    RecoveryStage stage, {
    required int attempt,
    ReconnectReason? reason,
    String? message,
    int restoredSubscriptions = 0,
    int replayedMessages = 0,
    int reconciledRequests = 0,
    Map<String, RealtimeError> subscriptionErrors =
        const <String, RealtimeError>{},
    RealtimeError? error,
  }) {
    _currentStage = stage;
    diagnostics.recordEvent(
      DiagnosticEventType.recoveryStageChanged,
      level: stage == RecoveryStage.failed
          ? DiagnosticLevel.error
          : stage == RecoveryStage.cancelled
              ? DiagnosticLevel.warning
              : DiagnosticLevel.info,
      component: 'recovery',
      message: message ?? 'Recovery stage: ${stage.name}',
      attributes: <String, Object?>{
        'stage': stage.name,
        'attempt': attempt,
        if (reason != null) 'reason': reason.name,
        if (replayedMessages > 0) 'replayedMessages': replayedMessages,
        if (reconciledRequests > 0) 'reconciledRequests': reconciledRequests,
        if (subscriptionErrors.isNotEmpty)
          'subscriptionErrorCount': subscriptionErrors.length,
      },
      error: error,
    );
    if (!_controller.isClosed) {
      _controller.add(
        RecoveryEvent(
          stage: stage,
          timestamp: clock.now(),
          attempt: attempt,
          reason: reason,
          message: message,
          restoredSubscriptions: restoredSubscriptions,
          replayedMessages: replayedMessages,
          reconciledRequests: reconciledRequests,
          subscriptionErrors: subscriptionErrors,
          error: error,
        ),
      );
    }
  }

  /// Closes the recovery stream idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    _runGeneration += 1;
    _recovering = false;
    await _controller.close();
  }
}
