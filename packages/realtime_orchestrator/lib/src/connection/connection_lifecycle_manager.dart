import 'dart:async';

import '../core/clock.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';

/// Centralized connection state machine enforcing legal lifecycle transitions,
/// duplicate-connection prevention, intentional disconnect protection, and
/// attempt tracking.
final class ConnectionLifecycleManager {
  /// Creates a [ConnectionLifecycleManager].
  ConnectionLifecycleManager({
    required this.clock,
    required this.diagnostics,
  });

  /// Legal transitions enforced by the explicit state machine.
  static const Map<RealtimeConnectionState, Set<RealtimeConnectionState>>
      allowedTransitions =
      <RealtimeConnectionState, Set<RealtimeConnectionState>>{
    RealtimeConnectionState.disconnected: <RealtimeConnectionState>{
      RealtimeConnectionState.connecting,
      RealtimeConnectionState.reconnecting,
      RealtimeConnectionState.failed,
    },
    RealtimeConnectionState.connecting: <RealtimeConnectionState>{
      RealtimeConnectionState.connected,
      RealtimeConnectionState.disconnecting,
      RealtimeConnectionState.disconnected,
      RealtimeConnectionState.reconnecting,
      RealtimeConnectionState.failed,
    },
    RealtimeConnectionState.connected: <RealtimeConnectionState>{
      RealtimeConnectionState.disconnecting,
      RealtimeConnectionState.disconnected,
      RealtimeConnectionState.reconnecting,
      RealtimeConnectionState.failed,
    },
    RealtimeConnectionState.reconnecting: <RealtimeConnectionState>{
      RealtimeConnectionState.connected,
      RealtimeConnectionState.disconnecting,
      RealtimeConnectionState.disconnected,
      RealtimeConnectionState.failed,
    },
    RealtimeConnectionState.disconnecting: <RealtimeConnectionState>{
      RealtimeConnectionState.disconnected,
      RealtimeConnectionState.failed,
    },
    RealtimeConnectionState.failed: <RealtimeConnectionState>{
      RealtimeConnectionState.connecting,
      RealtimeConnectionState.reconnecting,
      RealtimeConnectionState.disconnected,
    },
  };

  /// Clock used for transition timestamps.
  final RealtimeClock clock;

  /// Diagnostics sink for lifecycle transitions.
  final DiagnosticsManager diagnostics;

  final StreamController<RealtimeConnectionState> _stateController =
      StreamController<RealtimeConnectionState>.broadcast();
  final StreamController<ConnectionStateChange> _changeController =
      StreamController<ConnectionStateChange>.broadcast();

  RealtimeConnectionState _state = RealtimeConnectionState.disconnected;
  int _connectionAttemptCount = 0;
  bool _intentionalDisconnect = false;
  bool _disposed = false;
  Future<void>? _inFlightConnect;
  Future<void>? _inFlightDisconnect;

  /// Current connection state.
  RealtimeConnectionState get state => _state;

  /// Whether the client is currently connected.
  bool get isConnected => _state == RealtimeConnectionState.connected;

  /// Whether a manual disconnect is currently protecting against auto-reconnect.
  bool get isIntentionalDisconnect => _intentionalDisconnect;

  /// Number of connect attempts recorded since creation or reset.
  int get connectionAttemptCount => _connectionAttemptCount;

  /// True when an active connect operation is in flight.
  bool get hasInFlightConnect => _inFlightConnect != null;

  /// Broadcast stream of connection state changes.
  Stream<RealtimeConnectionState> get stateStream => _stateController.stream;

  /// Broadcast stream of detailed transition records.
  Stream<ConnectionStateChange> get changes => _changeController.stream;

  /// Checks whether transitioning from [from] to [to] is valid.
  bool canTransition(
    RealtimeConnectionState from,
    RealtimeConnectionState to,
  ) =>
      from == to || (allowedTransitions[from]?.contains(to) ?? false);

  /// Performs a validated transition to [nextState].
  ///
  /// Throws [InvalidStateTransitionException] if the transition violates
  /// [allowedTransitions].
  void transitionTo(
    RealtimeConnectionState nextState, {
    String? reason,
    RealtimeError? error,
  }) {
    if (_disposed) {
      return;
    }
    if (_state == nextState) {
      return;
    }
    if (!canTransition(_state, nextState)) {
      throw InvalidStateTransitionException(
        fromState: _state.name,
        toState: nextState.name,
        message:
            'Illegal connection state transition: ${_state.name} -> ${nextState.name}',
      );
    }

    final previous = _state;
    _state = nextState;

    if (nextState == RealtimeConnectionState.connecting ||
        nextState == RealtimeConnectionState.reconnecting) {
      _connectionAttemptCount += 1;
      diagnostics.incrementConnectionAttempts();
    }

    if (nextState == RealtimeConnectionState.connected) {
      _intentionalDisconnect = false;
      diagnostics.markConnected();
    } else if (previous == RealtimeConnectionState.connected) {
      diagnostics.markDisconnected();
    }

    final change = ConnectionStateChange(
      previousState: previous,
      currentState: nextState,
      timestamp: clock.now(),
      reason: reason,
      error: error,
    );

    diagnostics.recordEvent(
      DiagnosticEventType.connectionStateChanged,
      level: nextState == RealtimeConnectionState.failed
          ? DiagnosticLevel.error
          : DiagnosticLevel.info,
      component: 'connection',
      message: 'State changed: ${previous.name} -> ${nextState.name}'
          '${reason != null ? ' ($reason)' : ''}',
      attributes: <String, Object?>{
        'from': previous.name,
        'to': nextState.name,
        if (reason != null) 'reason': reason,
        'attemptCount': _connectionAttemptCount,
      },
      error: error,
    );

    if (!_stateController.isClosed) {
      _stateController.add(nextState);
    }
    if (!_changeController.isClosed) {
      _changeController.add(change);
    }
  }

  /// Marks that the caller intentionally requested disconnect.
  void markIntentionalDisconnect() {
    _intentionalDisconnect = true;
  }

  /// Clears intentional disconnect flag when starting a manual connect/reconnect.
  void clearIntentionalDisconnect() {
    _intentionalDisconnect = false;
  }

  /// Coalesces duplicate concurrent connect invocations into one in-flight future.
  Future<void> runExclusiveConnect(Future<void> Function() action) {
    final existing = _inFlightConnect;
    if (existing != null) {
      return existing;
    }
    final completer = Completer<void>();
    final future = completer.future;
    _inFlightConnect = future;

    () async {
      try {
        await action();
        if (!completer.isCompleted) {
          completer.complete();
        }
      } catch (error, stackTrace) {
        if (!completer.isCompleted) {
          completer.completeError(error, stackTrace);
        }
      } finally {
        if (identical(_inFlightConnect, future)) {
          _inFlightConnect = null;
        }
      }
    }();

    return future;
  }

  /// Coalesces duplicate concurrent disconnect invocations into one future.
  Future<void> runExclusiveDisconnect(Future<void> Function() action) {
    final existing = _inFlightDisconnect;
    if (existing != null) {
      return existing;
    }
    final completer = Completer<void>();
    final future = completer.future;
    _inFlightDisconnect = future;

    () async {
      try {
        await action();
        if (!completer.isCompleted) {
          completer.complete();
        }
      } catch (error, stackTrace) {
        if (!completer.isCompleted) {
          completer.completeError(error, stackTrace);
        }
      } finally {
        if (identical(_inFlightDisconnect, future)) {
          _inFlightDisconnect = null;
        }
      }
    }();

    return future;
  }

  /// Disposes stream controllers idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    await _stateController.close();
    await _changeController.close();
  }
}
