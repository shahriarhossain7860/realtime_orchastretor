import 'dart:async';
import 'dart:convert';

import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';

/// Direction of an envelope passing through the middleware pipeline.
enum MessageDirection {
  /// Moving from application code toward the transport adapter.
  outgoing,

  /// Moving from the transport adapter toward application event listeners.
  incoming,
}

/// Mutable execution context flowing through [RealtimeMiddleware].
final class MiddlewareContext {
  /// Creates a [MiddlewareContext].
  MiddlewareContext({
    required this.direction,
    required this.envelope,
    required this.startedAt,
    Map<String, Object?>? metadata,
  }) : metadata = metadata ?? <String, Object?>{};

  /// Traffic direction.
  final MessageDirection direction;

  /// Envelope currently being processed (may be replaced by middleware).
  TransportEnvelope envelope;

  /// Timestamp when pipeline execution started.
  final DateTime startedAt;

  /// Shared per-call metadata bag (never store secrets here).
  final Map<String, Object?> metadata;

  /// Set to `true` to short-circuit remaining middleware and transport/dispatch.
  bool aborted = false;

  /// Optional reason explaining why execution was aborted.
  String? abortReason;
}

/// Extensible application-level communication middleware.
abstract interface class RealtimeMiddleware {
  /// Unique human-readable middleware name.
  String get name;

  /// Ordering priority (higher executes first / outermost).
  int get priority => 0;

  /// Processes [context] and optionally delegates to [next].
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  );
}

/// Handle returned upon registering middleware, supporting clean removal.
final class MiddlewareHandle {
  MiddlewareHandle._(this._onRemove);

  final void Function() _onRemove;
  bool _removed = false;

  /// Removes this middleware from the pipeline idempotently.
  void remove() {
    if (_removed) {
      return;
    }
    _removed = true;
    _onRemove();
  }
}

/// Ordered asynchronous onion-style middleware pipeline with error isolation.
final class MiddlewarePipeline {
  /// Creates a [MiddlewarePipeline].
  MiddlewarePipeline({required this.diagnostics});

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  final List<RealtimeMiddleware> _entries = <RealtimeMiddleware>[];

  /// Immutable view of registered middlewares in execution order.
  List<RealtimeMiddleware> get middlewares =>
      List<RealtimeMiddleware>.unmodifiable(_entries);

  /// Registers [middleware] ordered by descending [RealtimeMiddleware.priority].
  MiddlewareHandle add(RealtimeMiddleware middleware) {
    _entries.add(middleware);
    _entries.sort((a, b) => b.priority.compareTo(a.priority));
    return MiddlewareHandle._(() => remove(middleware));
  }

  /// Removes [middleware] instance.
  bool remove(RealtimeMiddleware middleware) => _entries.remove(middleware);

  /// Removes all middlewares matching [name].
  int removeByName(String name) {
    final before = _entries.length;
    _entries.removeWhere((m) => m.name == name);
    return before - _entries.length;
  }

  /// Executes all registered middlewares around [terminal].
  Future<MiddlewareContext> execute(
    MiddlewareContext context,
    Future<void> Function(MiddlewareContext context) terminal,
  ) async {
    final snapshot = List<RealtimeMiddleware>.of(_entries);

    Future<void> dispatch(int index) async {
      if (context.aborted) {
        return;
      }
      if (index >= snapshot.length) {
        await terminal(context);
        return;
      }
      final current = snapshot[index];
      try {
        await current.execute(context, () => dispatch(index + 1));
      } catch (error, stackTrace) {
        final normalized = RealtimeError.fromObject(
          error,
          stackTrace: stackTrace,
          contextMessage: 'Middleware "${current.name}" threw an error: $error',
        );
        diagnostics.recordError(
          normalized,
          component: 'middleware',
          type: DiagnosticEventType.middlewareError,
        );
        rethrow;
      }
    }

    await dispatch(0);
    return context;
  }
}

/// Built-in middleware logging envelope metadata without exposing credentials.
final class LoggingMiddleware implements RealtimeMiddleware {
  /// Creates a [LoggingMiddleware].
  const LoggingMiddleware({
    required this.diagnostics,
    this.level = DiagnosticLevel.debug,
    this.priority = 100,
  });

  final DiagnosticsManager diagnostics;
  final DiagnosticLevel level;

  @override
  String get name => 'logging';

  @override
  final int priority;

  @override
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  ) async {
    final preview = diagnostics.maybePayloadForLog(context.envelope.payload);
    diagnostics.recordEvent(
      context.direction == MessageDirection.outgoing
          ? DiagnosticEventType.messageSent
          : DiagnosticEventType.messageReceived,
      level: level,
      component: 'middleware.logging',
      message: '${context.direction.name} "${context.envelope.event}"',
      attributes: <String, Object?>{
        'event': context.envelope.event,
        'direction': context.direction.name,
        if (context.envelope.channel != null)
          'channel': context.envelope.channel,
        if (context.envelope.correlationId != null)
          'correlationId': context.envelope.correlationId,
        if (preview != null) 'payload': preview,
      },
    );
    await next();
  }
}

/// Built-in middleware injecting non-sensitive static/dynamic metadata into
/// outgoing envelopes.
final class RequestMetadataMiddleware implements RealtimeMiddleware {
  /// Creates a [RequestMetadataMiddleware].
  const RequestMetadataMiddleware({
    required this.metadataProvider,
    this.priority = 50,
  });

  /// Returns metadata merged onto each outgoing envelope.
  final Map<String, Object?> Function(TransportEnvelope envelope)
      metadataProvider;

  @override
  String get name => 'request_metadata';

  @override
  final int priority;

  @override
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  ) async {
    if (context.direction == MessageDirection.outgoing) {
      final extra = metadataProvider(context.envelope);
      context.envelope = context.envelope.copyWith(
        metadata: <String, Object?>{
          ...context.envelope.metadata,
          ...extra,
        },
      );
    }
    await next();
  }
}

/// Built-in middleware validating payload size limits and custom validators.
final class MessageValidationMiddleware implements RealtimeMiddleware {
  /// Creates a [MessageValidationMiddleware].
  const MessageValidationMiddleware({
    required this.limits,
    this.validator,
    this.priority = 80,
  });

  /// Byte-size payload limits.
  final PayloadLimits limits;

  /// Optional custom application validator.
  final void Function(TransportEnvelope envelope, MessageDirection direction)?
      validator;

  @override
  String get name => 'message_validation';

  @override
  final int priority;

  @override
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  ) async {
    final maxBytes = context.direction == MessageDirection.outgoing
        ? limits.maxOutgoingBytes
        : limits.maxIncomingBytes;
    if (maxBytes != null) {
      final size = _estimateByteSize(context.envelope.payload);
      if (size > maxBytes) {
        throw PayloadValidationException(
          code: 'payload_too_large',
          message:
              '${context.direction.name} payload for "${context.envelope.event}" '
              '($size bytes) exceeds configured limit ($maxBytes bytes).',
        );
      }
    }
    validator?.call(context.envelope, context.direction);
    await next();
  }

  int _estimateByteSize(Object? payload) {
    if (payload == null) {
      return 0;
    }
    if (payload is List<int>) {
      return payload.length;
    }
    if (payload is String) {
      return utf8.encode(payload).length;
    }
    try {
      return utf8.encode(jsonEncode(payload)).length;
    } on JsonUnsupportedObjectError {
      return 0;
    }
  }
}

/// Built-in middleware normalizing or transforming envelope payloads before
/// serialization or after deserialization.
final class SerializationMiddleware implements RealtimeMiddleware {
  /// Creates a [SerializationMiddleware].
  const SerializationMiddleware({
    this.encode,
    this.decode,
    this.priority = 40,
  });

  /// Transforms outgoing payloads.
  final Object? Function(TransportEnvelope envelope)? encode;

  /// Transforms incoming payloads.
  final Object? Function(TransportEnvelope envelope)? decode;

  @override
  String get name => 'serialization';

  @override
  final int priority;

  @override
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  ) async {
    if (context.direction == MessageDirection.outgoing && encode != null) {
      context.envelope = context.envelope.copyWith(
        payload: encode!(context.envelope),
      );
    } else if (context.direction == MessageDirection.incoming &&
        decode != null) {
      context.envelope = context.envelope.copyWith(
        payload: decode!(context.envelope),
      );
    }
    await next();
  }
}

/// Built-in middleware measuring pipeline processing latency.
final class PerformanceMiddleware implements RealtimeMiddleware {
  /// Creates a [PerformanceMiddleware].
  const PerformanceMiddleware({
    required this.onMeasured,
    this.priority = 90,
  });

  /// Invoked with event metadata and elapsed duration after processing.
  final void Function({
    required String event,
    required MessageDirection direction,
    required Duration elapsed,
  }) onMeasured;

  @override
  String get name => 'performance';

  @override
  final int priority;

  @override
  Future<void> execute(
    MiddlewareContext context,
    Future<void> Function() next,
  ) async {
    final stopwatch = Stopwatch()..start();
    try {
      await next();
    } finally {
      stopwatch.stop();
      onMeasured(
        event: context.envelope.event,
        direction: context.direction,
        elapsed: stopwatch.elapsed,
      );
    }
  }
}
