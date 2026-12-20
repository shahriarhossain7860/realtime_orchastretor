import 'dart:async';
import 'dart:collection';

import 'package:meta/meta.dart';

import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import '../transport/transport_capabilities.dart';

/// Current evaluated snapshot from [HeartbeatMonitor].
@immutable
final class HeartbeatStatus {
  /// Creates a [HeartbeatStatus].
  const HeartbeatStatus({
    required this.health,
    required this.missedCount,
    this.lastHeartbeatAt,
    this.lastLatency,
    this.averageLatency,
    this.minLatency,
    this.maxLatency,
    this.lastSource,
  });

  final ConnectionHealth health;
  final int missedCount;
  final DateTime? lastHeartbeatAt;
  final Duration? lastLatency;
  final Duration? averageLatency;
  final Duration? minLatency;
  final Duration? maxLatency;
  final HeartbeatSource? lastSource;
}

/// Protocol-aware heartbeat and connection health monitor.
///
/// Respects transport [HeartbeatMode] so WebSocket native keepalives,
/// application-level JSON pings, and Socket.IO Engine.IO heartbeats are never
/// falsely treated as interchangeable.
final class HeartbeatMonitor {
  /// Creates a [HeartbeatMonitor].
  HeartbeatMonitor({
    required this.config,
    required this.clock,
    required this.diagnostics,
  });

  /// Heartbeat configuration.
  final HeartbeatConfig config;

  /// Clock used for timers and timestamps.
  final RealtimeClock clock;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  final ListQueue<Duration> _latencySamples = ListQueue<Duration>();
  final StreamController<HeartbeatStatus> _statusController =
      StreamController<HeartbeatStatus>.broadcast();

  Timer? _intervalTimer;
  Timer? _timeoutTimer;
  ConnectionHealth _health = ConnectionHealth.stale;
  int _missedCount = 0;
  DateTime? _lastHeartbeatAt;
  DateTime? _lastPingSentAt;
  Duration? _lastLatency;
  HeartbeatSource? _lastSource;
  bool _running = false;
  bool _disposed = false;

  /// Current evaluated connection health.
  ConnectionHealth get health => _health;

  /// Timestamp of the last successful heartbeat.
  DateTime? get lastHeartbeatAt => _lastHeartbeatAt;

  /// Consecutive missed heartbeats.
  int get missedCount => _missedCount;

  /// Rolling average RTT latency, if measured.
  Duration? get averageLatency {
    if (_latencySamples.isEmpty) {
      return null;
    }
    var totalUs = 0;
    for (final sample in _latencySamples) {
      totalUs += sample.inMicroseconds;
    }
    return Duration(microseconds: totalUs ~/ _latencySamples.length);
  }

  /// Minimum RTT latency in the rolling window.
  Duration? get minLatency {
    if (_latencySamples.isEmpty) {
      return null;
    }
    var min = _latencySamples.first;
    for (final sample in _latencySamples) {
      if (sample < min) {
        min = sample;
      }
    }
    return min;
  }

  /// Maximum RTT latency in the rolling window.
  Duration? get maxLatency {
    if (_latencySamples.isEmpty) {
      return null;
    }
    var max = _latencySamples.first;
    for (final sample in _latencySamples) {
      if (sample > max) {
        max = sample;
      }
    }
    return max;
  }

  /// Current status snapshot.
  HeartbeatStatus get status => HeartbeatStatus(
        health: _health,
        missedCount: _missedCount,
        lastHeartbeatAt: _lastHeartbeatAt,
        lastLatency: _lastLatency,
        averageLatency: averageLatency,
        minLatency: minLatency,
        maxLatency: maxLatency,
        lastSource: _lastSource,
      );

  /// Stream of heartbeat status transitions.
  Stream<HeartbeatStatus> get statusStream => _statusController.stream;

  /// Starts monitoring while connected.
  ///
  /// When [capabilities.supportsClientInitiatedPing] is true, [sendPing] is
  /// invoked every [config.interval]. For passive transports (such as Socket.IO
  /// Engine.IO heartbeats reported via [recordTransportHeartbeat]), the monitor
  /// tracks incoming heartbeat freshness without sending redundant probes.
  void start({
    required TransportCapabilities capabilities,
    required Future<Duration?> Function(Duration timeout) sendPing,
    required void Function(RealtimeError error) onUnhealthy,
  }) {
    stop();
    if (_disposed || !config.enabled) {
      return;
    }
    _running = true;
    _missedCount = 0;
    _setHealth(ConnectionHealth.unknown);

    if (capabilities.heartbeatMode == HeartbeatMode.none) {
      return;
    }

    if (capabilities.supportsClientInitiatedPing) {
      _intervalTimer = clock.createPeriodicTimer(config.interval, (_) {
        unawaited(
            _executeActivePing(sendPing: sendPing, onUnhealthy: onUnhealthy));
      });
    } else if (capabilities.heartbeatMode == HeartbeatMode.nativeWithLatency) {
      // Passive heartbeat watchdog for transports that push heartbeat events
      // (e.g. Socket.IO Engine.IO ping/pong).
      _resetPassiveWatchdog(onUnhealthy);
    }
  }

  Future<void> _executeActivePing({
    required Future<Duration?> Function(Duration timeout) sendPing,
    required void Function(RealtimeError error) onUnhealthy,
  }) async {
    if (!_running || _disposed) {
      return;
    }
    _lastPingSentAt = clock.now();
    diagnostics.incrementHeartbeatsSent();
    diagnostics.recordEvent(
      DiagnosticEventType.heartbeatPing,
      level: DiagnosticLevel.debug,
      component: 'heartbeat',
      message: 'Sending heartbeat ping probe.',
    );

    _timeoutTimer?.cancel();
    var timedOut = false;
    _timeoutTimer = clock.createTimer(config.timeout, () {
      timedOut = true;
      _handleMissedHeartbeat(
        onUnhealthy: onUnhealthy,
        reason:
            'Heartbeat response timed out after ${config.timeout.inMilliseconds}ms.',
      );
    });

    try {
      final latency = await sendPing(config.timeout);
      if (!_running || _disposed || timedOut) {
        return;
      }
      _timeoutTimer?.cancel();
      _timeoutTimer = null;
      _recordPong(
        source: HeartbeatSource.applicationLevel,
        timestamp: clock.now(),
        latency: latency ??
            (_lastPingSentAt != null
                ? clock.now().difference(_lastPingSentAt!)
                : null),
      );
    } catch (error, stackTrace) {
      if (!_running || _disposed || timedOut) {
        return;
      }
      _timeoutTimer?.cancel();
      _timeoutTimer = null;
      _handleMissedHeartbeat(
        onUnhealthy: onUnhealthy,
        reason: 'Heartbeat probe failed: $error',
        cause: error,
        stackTrace: stackTrace,
      );
    }
  }

  void _resetPassiveWatchdog(void Function(RealtimeError error) onUnhealthy) {
    _timeoutTimer?.cancel();
    final window = config.interval + config.timeout;
    _timeoutTimer = clock.createTimer(window, () {
      if (!_running || _disposed) {
        return;
      }
      _handleMissedHeartbeat(
        onUnhealthy: onUnhealthy,
        reason:
            'No transport heartbeat received within ${window.inMilliseconds}ms.',
      );
      if (_running && _health != ConnectionHealth.unhealthy) {
        _resetPassiveWatchdog(onUnhealthy);
      }
    });
  }

  /// Processes a heartbeat event emitted by the active [RealtimeTransport].
  void recordTransportHeartbeat(
    TransportHeartbeatEvent event, {
    void Function(RealtimeError error)? onUnhealthy,
  }) {
    if (_disposed) {
      return;
    }
    _lastSource = event.source;
    if (event.isPing) {
      _lastPingSentAt = event.timestamp;
      diagnostics.incrementHeartbeatsSent();
      if (_running && onUnhealthy != null) {
        _resetPassiveWatchdog(onUnhealthy);
      }
      return;
    }

    _timeoutTimer?.cancel();
    _timeoutTimer = null;
    final computedLatency = event.latency ??
        (_lastPingSentAt != null
            ? event.timestamp.difference(_lastPingSentAt!)
            : null);
    _recordPong(
      source: event.source,
      timestamp: event.timestamp,
      latency: computedLatency,
    );
    if (_running && onUnhealthy != null) {
      _resetPassiveWatchdog(onUnhealthy);
    }
  }

  void _recordPong({
    required HeartbeatSource source,
    required DateTime timestamp,
    Duration? latency,
  }) {
    _missedCount = 0;
    _lastHeartbeatAt = timestamp;
    _lastSource = source;

    Duration? safeLatency;
    if (latency != null && !latency.isNegative) {
      safeLatency = latency;
      _lastLatency = latency;
      _latencySamples.addLast(latency);
      while (_latencySamples.length > config.latencyWindowSize) {
        _latencySamples.removeFirst();
      }
    }

    diagnostics.recordHeartbeatPong(
      timestamp: timestamp,
      latency: safeLatency,
      averageLatency: averageLatency,
      minLatency: minLatency,
      maxLatency: maxLatency,
    );
    diagnostics.recordEvent(
      DiagnosticEventType.heartbeatPong,
      level: DiagnosticLevel.debug,
      component: 'heartbeat',
      message: 'Heartbeat acknowledged (${source.name}).',
      attributes: <String, Object?>{
        'source': source.name,
        if (safeLatency != null) 'latencyMs': safeLatency.inMilliseconds,
      },
    );

    final nextHealth =
        safeLatency != null && safeLatency > config.degradedLatencyThreshold
            ? ConnectionHealth.degraded
            : ConnectionHealth.healthy;
    _setHealth(nextHealth);
  }

  void _handleMissedHeartbeat({
    required void Function(RealtimeError error) onUnhealthy,
    required String reason,
    Object? cause,
    StackTrace? stackTrace,
  }) {
    _missedCount += 1;
    diagnostics.incrementHeartbeatsMissed();
    diagnostics.recordEvent(
      DiagnosticEventType.heartbeatMissed,
      level: DiagnosticLevel.warning,
      component: 'heartbeat',
      message: '$reason (missed: $_missedCount/${config.maxMissedHeartbeats})',
      attributes: <String, Object?>{
        'missedCount': _missedCount,
        'maxMissedHeartbeats': config.maxMissedHeartbeats,
      },
    );

    if (_missedCount >= config.maxMissedHeartbeats) {
      _setHealth(ConnectionHealth.unhealthy);
      final error = ConnectionException(
        category: RealtimeErrorCategory.timeout,
        code: 'heartbeat_timeout',
        message: reason,
        cause: cause,
        stackTrace: stackTrace,
      );
      onUnhealthy(error);
    } else {
      _setHealth(ConnectionHealth.degraded);
    }
  }

  void _setHealth(ConnectionHealth next) {
    final changed = _health != next;
    _health = next;
    if (changed) {
      diagnostics.recordEvent(
        DiagnosticEventType.heartbeatHealthChanged,
        level: next == ConnectionHealth.unhealthy
            ? DiagnosticLevel.error
            : next == ConnectionHealth.degraded
                ? DiagnosticLevel.warning
                : DiagnosticLevel.info,
        component: 'heartbeat',
        message: 'Connection health changed to ${next.name}.',
        attributes: <String, Object?>{
          'health': next.name,
          'missedCount': _missedCount,
        },
      );
    }
    if (!_statusController.isClosed) {
      _statusController.add(status);
    }
  }

  /// Stops active heartbeat timers and marks health as `stale`.
  void stop() {
    _running = false;
    _intervalTimer?.cancel();
    _intervalTimer = null;
    _timeoutTimer?.cancel();
    _timeoutTimer = null;
    _lastPingSentAt = null;
    _missedCount = 0;
    if (!_disposed) {
      _setHealth(ConnectionHealth.stale);
    }
  }

  /// Disposes timers and stream controllers idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    stop();
    _disposed = true;
    await _statusController.close();
  }
}
