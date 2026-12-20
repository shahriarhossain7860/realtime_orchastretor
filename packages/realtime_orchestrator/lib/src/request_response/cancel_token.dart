/// Cooperative cancellation token for in-flight requests and recovery tasks.
final class CancelToken {
  /// Creates an active [CancelToken].
  CancelToken();

  bool _isCancelled = false;
  String? _reason;
  final List<void Function(String? reason)> _listeners =
      <void Function(String? reason)>[];

  /// Whether [cancel] has been called.
  bool get isCancelled => _isCancelled;

  /// Optional reason supplied when cancelled.
  String? get reason => _reason;

  /// Triggers cancellation and notifies registered listeners exactly once.
  void cancel([String? reason]) {
    if (_isCancelled) {
      return;
    }
    _isCancelled = true;
    _reason = reason;
    final snapshot = List<void Function(String? reason)>.of(_listeners);
    _listeners.clear();
    for (final listener in snapshot) {
      listener(reason);
    }
  }

  /// Registers a callback invoked immediately if already cancelled, or once
  /// when [cancel] is invoked. Returns a disposer function.
  void Function() addListener(void Function(String? reason) listener) {
    if (_isCancelled) {
      listener(_reason);
      return () {};
    }
    _listeners.add(listener);
    return () => _listeners.remove(listener);
  }
}
