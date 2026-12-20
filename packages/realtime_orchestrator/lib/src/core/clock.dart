import 'dart:async';
import 'dart:math';

/// Clock abstraction enabling deterministic timing in unit and contract tests.
abstract interface class RealtimeClock {
  /// Returns the current timestamp.
  DateTime now();

  /// Schedules [callback] to run after [duration].
  Timer createTimer(Duration duration, void Function() callback);

  /// Schedules [callback] to run periodically every [duration].
  Timer createPeriodicTimer(
      Duration duration, void Function(Timer timer) callback);

  /// Completes after [duration].
  Future<void> delay(Duration duration);
}

/// Default production [RealtimeClock] backed by `DateTime.now` and `Timer`.
final class SystemClock implements RealtimeClock {
  /// Creates a [SystemClock].
  const SystemClock();

  @override
  DateTime now() => DateTime.now().toUtc();

  @override
  Timer createTimer(Duration duration, void Function() callback) =>
      Timer(duration, callback);

  @override
  Timer createPeriodicTimer(
    Duration duration,
    void Function(Timer timer) callback,
  ) =>
      Timer.periodic(duration, callback);

  @override
  Future<void> delay(Duration duration) => Future<void>.delayed(duration);
}

/// Generates unique identifiers for requests, messages, and sessions.
abstract interface class IdGenerator {
  /// Returns a unique identifier string, optionally prefixed with [prefix].
  String nextId({String prefix = 'rt'});
}

/// Default collision-resistant ID generator combining a monotonic counter,
/// timestamp, and cryptographically seeded random entropy.
final class DefaultIdGenerator implements IdGenerator {
  /// Creates a [DefaultIdGenerator].
  DefaultIdGenerator({Random? random}) : _random = random ?? _createRandom();

  static Random _createRandom() {
    try {
      return Random.secure();
    } on UnsupportedError {
      return Random();
    }
  }

  final Random _random;
  int _counter = 0;

  @override
  String nextId({String prefix = 'rt'}) {
    _counter += 1;
    final micros =
        DateTime.now().toUtc().microsecondsSinceEpoch.toRadixString(36);
    final seq = _counter.toRadixString(36);
    final randA = _random.nextInt(0x100000).toRadixString(36).padLeft(4, '0');
    final randB = _random.nextInt(0x100000).toRadixString(36).padLeft(4, '0');
    return '${prefix}_${micros}_${seq}_$randA$randB';
  }
}
