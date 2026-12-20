import 'dart:async';

import '../core/clock.dart';

/// Deterministic [RealtimeClock] for testing timeouts, TTL expiration,
/// exponential backoff, heartbeats, and uptime without real delays.
final class FakeClock implements RealtimeClock {
  /// Creates a [FakeClock] initialized to [initialTime].
  FakeClock({DateTime? initialTime})
      : _now = (initialTime ?? DateTime.utc(2026, 1, 1)).toUtc();

  DateTime _now;
  final List<_FakeTimer> _timers = <_FakeTimer>[];

  @override
  DateTime now() => _now;

  /// Advances virtual time by [duration], firing all due timers in order.
  void advance(Duration duration) {
    final target = _now.add(duration);
    while (true) {
      _timers.removeWhere((timer) => !timer.isActive);
      if (_timers.isEmpty) {
        break;
      }
      _timers.sort((a, b) => a.nextFire.compareTo(b.nextFire));
      final next = _timers.first;
      if (next.nextFire.isAfter(target)) {
        break;
      }
      _now = next.nextFire;
      next.fire();
    }
    _now = target;
  }

  /// Number of currently active scheduled timers.
  int get activeTimerCount => _timers.where((t) => t.isActive).length;

  @override
  Timer createTimer(Duration duration, void Function() callback) {
    late final _FakeTimer timer;
    timer = _FakeTimer(
      nextFire: _now.add(duration),
      callback: (_) {
        timer._active = false;
        callback();
      },
      onCancel: () => _timers.remove(timer),
    );
    _timers.add(timer);
    if (duration <= Duration.zero) {
      // Allow callers to finish assigning references before synchronous fires.
      scheduleMicrotask(() {
        if (timer.isActive) {
          timer.fire();
        }
      });
    }
    return timer;
  }

  @override
  Timer createPeriodicTimer(
    Duration duration,
    void Function(Timer timer) callback,
  ) {
    late final _FakeTimer timer;
    timer = _FakeTimer(
      nextFire: _now.add(duration),
      period: duration,
      callback: callback,
      onCancel: () => _timers.remove(timer),
    );
    _timers.add(timer);
    return timer;
  }

  @override
  Future<void> delay(Duration duration) {
    final completer = Completer<void>();
    createTimer(duration, completer.complete);
    return completer.future;
  }
}

final class _FakeTimer implements Timer {
  _FakeTimer({
    required this.nextFire,
    required this.callback,
    required this.onCancel,
    this.period,
  });

  DateTime nextFire;
  final Duration? period;
  final void Function(Timer timer) callback;
  final void Function() onCancel;
  bool _active = true;
  int _tick = 0;

  @override
  int get tick => _tick;

  @override
  bool get isActive => _active;

  void fire() {
    if (!_active) {
      return;
    }
    _tick += 1;
    final p = period;
    if (p != null) {
      nextFire = nextFire.add(p);
    } else {
      _active = false;
    }
    callback(this);
  }

  @override
  void cancel() {
    _active = false;
    onCancel();
  }
}
