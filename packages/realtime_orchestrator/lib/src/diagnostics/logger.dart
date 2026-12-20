import 'dart:developer' as developer;

import 'redactor.dart';

/// Severity levels for structured logging.
enum DiagnosticLevel {
  /// Fine-grained internal trace information.
  debug(10),

  /// Informational lifecycle events.
  info(20),

  /// Recoverable anomalies and degraded health signals.
  warning(30),

  /// Failures requiring attention or recovery.
  error(40);

  const DiagnosticLevel(this.severity);

  /// Numeric severity for filtering.
  final int severity;
}

/// Pluggable logger contract used by `DiagnosticsManager` and middleware.
///
/// Implementations must treat [fields] as already sanitized when called via
/// `DiagnosticsManager`, though custom callers should always avoid passing
/// raw credentials.
abstract interface class RealtimeLogger {
  /// Logs a structured message at [level].
  void log(
    DiagnosticLevel level,
    String message, {
    String? component,
    Map<String, Object?> fields = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  });
}

/// Silent default logger that incurs zero I/O overhead.
final class NoOpRealtimeLogger implements RealtimeLogger {
  /// Creates a [NoOpRealtimeLogger].
  const NoOpRealtimeLogger();

  @override
  void log(
    DiagnosticLevel level,
    String message, {
    String? component,
    Map<String, Object?> fields = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) {}
}

/// Logger writing redacted entries via `dart:developer` `log` or a custom sink.
final class DeveloperRealtimeLogger implements RealtimeLogger {
  /// Creates a [DeveloperRealtimeLogger].
  DeveloperRealtimeLogger({
    this.minLevel = DiagnosticLevel.info,
    SensitiveDataRedactor? redactor,
    void Function(String line)? sink,
  })  : _redactor = redactor ?? SensitiveDataRedactor(),
        _sink = sink;

  /// Minimum level emitted.
  final DiagnosticLevel minLevel;
  final SensitiveDataRedactor _redactor;
  final void Function(String line)? _sink;

  @override
  void log(
    DiagnosticLevel level,
    String message, {
    String? component,
    Map<String, Object?> fields = const <String, Object?>{},
    Object? error,
    StackTrace? stackTrace,
  }) {
    if (level.severity < minLevel.severity) {
      return;
    }
    final safeMessage = _redactor.redactString(message);
    final safeFields = _redactor.redact(fields);
    final prefix = component == null
        ? '[${level.name.toUpperCase()}]'
        : '[${level.name.toUpperCase()}][$component]';
    final line = fields.isEmpty
        ? '$prefix $safeMessage'
        : '$prefix $safeMessage $safeFields';

    if (_sink != null) {
      _sink(line);
      return;
    }
    developer.log(
      line,
      name: 'realtime_orchestrator',
      level: level.severity * 30,
      error: error == null ? null : _redactor.redactString(error.toString()),
      stackTrace: stackTrace,
    );
  }
}
