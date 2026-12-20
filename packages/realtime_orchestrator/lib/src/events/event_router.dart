import 'dart:async';

import 'package:meta/meta.dart';

import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';

/// Context passed through event middleware prior to listener dispatch.
final class EventContext {
  /// Creates an [EventContext].
  EventContext({
    required this.envelope,
    Map<String, Object?>? metadata,
  }) : metadata = metadata ?? <String, Object?>{...envelope.metadata};

  /// Current envelope (can be transformed by middleware).
  TransportEnvelope envelope;

  /// Mutable per-dispatch metadata shared between middleware stages.
  final Map<String, Object?> metadata;

  /// Set to `true` by middleware to suppress downstream dispatch.
  bool suppressed = false;
}

/// Middleware executed before an inbound event is dispatched to listeners.
///
/// Event middleware operates strictly on application-level envelopes and never
/// receives authentication credentials or bypasses protocol validation.
typedef EventMiddleware = FutureOr<void> Function(
  EventContext context,
  Future<void> Function() next,
);

/// Handle allowing callers to cancel a registered event listener.
abstract interface class EventSubscription {
  /// Event name this subscription listens to.
  String get event;

  /// True once [cancel] has been called.
  bool get isCancelled;

  /// Cancels the registration idempotently.
  void cancel();
}

final class _EventListenerEntry implements EventSubscription {
  _EventListenerEntry({
    required this.event,
    required this.onRemove,
    required this.invoke,
  });

  @override
  final String event;
  final void Function(_EventListenerEntry entry) onRemove;
  final void Function(Object? rawPayload) invoke;

  bool _cancelled = false;

  @override
  bool get isCancelled => _cancelled;

  @override
  void cancel() {
    if (_cancelled) {
      return;
    }
    _cancelled = true;
    onRemove(this);
  }
}

/// Metadata summary describing active listeners registered on [EventRouter].
@immutable
final class EventSubscriptionSnapshot {
  /// Creates an [EventSubscriptionSnapshot].
  const EventSubscriptionSnapshot({
    required this.listenerCountsByEvent,
    required this.totalListeners,
    required this.dispatchedCount,
    required this.listenerErrorCount,
  });

  final Map<String, int> listenerCountsByEvent;
  final int totalListeners;
  final int dispatchedCount;
  final int listenerErrorCount;
}

/// Centralized typed event router with custom decoders, filters, transforms,
/// middleware, listener error isolation, and dispatch metrics.
final class EventRouter {
  /// Creates an [EventRouter].
  EventRouter({required this.diagnostics});

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  final Map<String, List<_EventListenerEntry>> _listeners =
      <String, List<_EventListenerEntry>>{};
  final List<_EventListenerEntry> _wildcardListeners = <_EventListenerEntry>[];
  final List<EventMiddleware> _middleware = <EventMiddleware>[];

  int _dispatchedCount = 0;
  int _listenerErrorCount = 0;

  /// Total registered listeners across all events (including wildcard listeners).
  int get listenerCount {
    var count = _wildcardListeners.length;
    for (final list in _listeners.values) {
      count += list.length;
    }
    return count;
  }

  /// Snapshot of subscription tracking and dispatch metrics.
  EventSubscriptionSnapshot get snapshot => EventSubscriptionSnapshot(
        listenerCountsByEvent: Map<String, int>.unmodifiable(<String, int>{
          for (final entry in _listeners.entries) entry.key: entry.value.length,
          if (_wildcardListeners.isNotEmpty) '*': _wildcardListeners.length,
        }),
        totalListeners: listenerCount,
        dispatchedCount: _dispatchedCount,
        listenerErrorCount: _listenerErrorCount,
      );

  /// Registers event middleware executed in insertion order before dispatch.
  void addMiddleware(EventMiddleware middleware) {
    _middleware.add(middleware);
  }

  /// Removes a previously registered [EventMiddleware].
  bool removeMiddleware(EventMiddleware middleware) =>
      _middleware.remove(middleware);

  /// Registers a typed event listener for [event].
  EventSubscription on<T>(
    String event,
    void Function(T data) handler, {
    T Function(Object? raw)? decoder,
    bool Function(T data)? filter,
    T Function(T data)? transform,
  }) {
    final entry = _EventListenerEntry(
      event: event,
      invoke: (rawPayload) {
        final decoded = decoder != null ? decoder(rawPayload) : rawPayload as T;
        final transformed = transform != null ? transform(decoded) : decoded;
        if (filter != null && !filter(transformed)) {
          return;
        }
        handler(transformed);
      },
      onRemove: (removed) {
        if (event == '*') {
          _wildcardListeners.remove(removed);
          return;
        }
        final list = _listeners[event];
        if (list == null) {
          return;
        }
        list.remove(removed);
        if (list.isEmpty) {
          _listeners.remove(event);
        }
      },
    );

    if (event == '*') {
      _wildcardListeners.add(entry);
    } else {
      _listeners.putIfAbsent(event, () => <_EventListenerEntry>[]).add(entry);
    }
    return entry;
  }

  /// Exposes a broadcast-like [Stream] of typed events for [event].
  Stream<T> streamOf<T>(
    String event, {
    T Function(Object? raw)? decoder,
    bool Function(T data)? filter,
    T Function(T data)? transform,
  }) {
    EventSubscription? sub;
    // Lifecycle managed by the returned broadcast stream's listeners.
    // ignore: close_sinks
    late final StreamController<T> controller;
    controller = StreamController<T>.broadcast(
      onListen: () {
        sub = on<T>(
          event,
          (data) {
            if (!controller.isClosed) {
              controller.add(data);
            }
          },
          decoder: decoder,
          filter: filter,
          transform: transform,
        );
      },
      onCancel: () {
        sub?.cancel();
        sub = null;
      },
    );
    return controller.stream;
  }

  /// Runs registered event middleware and dispatches [envelope] to matching
  /// listeners with per-listener error isolation.
  Future<void> dispatch(TransportEnvelope envelope) async {
    final context = EventContext(envelope: envelope);

    Future<void> runChain(int index) async {
      if (context.suppressed) {
        return;
      }
      if (index < _middleware.length) {
        await _middleware[index](context, () => runChain(index + 1));
        return;
      }
      _deliverToListeners(context.envelope);
    }

    try {
      await runChain(0);
    } catch (error, stackTrace) {
      final normalized = RealtimeError.fromObject(
        error,
        stackTrace: stackTrace,
        fallbackCategory: RealtimeErrorCategory.unknown,
        contextMessage:
            'Event middleware error while dispatching "${envelope.event}".',
      );
      diagnostics.incrementEventListenerErrors();
      _listenerErrorCount += 1;
      diagnostics.recordError(
        normalized,
        component: 'event_router',
        type: DiagnosticEventType.eventListenerError,
      );
    }
  }

  void _deliverToListeners(TransportEnvelope envelope) {
    final eventListeners = _listeners[envelope.event];
    final targets = <_EventListenerEntry>[
      if (eventListeners != null) ...eventListeners,
      ..._wildcardListeners,
    ];

    if (targets.isEmpty) {
      return;
    }

    for (final listener in targets) {
      if (listener.isCancelled) {
        continue;
      }
      try {
        final raw = listener.event == '*' ? envelope : envelope.payload;
        listener.invoke(raw);
        _dispatchedCount += 1;
        diagnostics.incrementEventsDispatched();
      } catch (error, stackTrace) {
        _listenerErrorCount += 1;
        diagnostics.incrementEventListenerErrors();
        diagnostics.recordEvent(
          DiagnosticEventType.eventListenerError,
          level: DiagnosticLevel.error,
          component: 'event_router',
          message: 'Listener error for event "${envelope.event}": $error',
          attributes: <String, Object?>{
            'event': envelope.event,
          },
          error: RealtimeError.fromObject(
            error,
            stackTrace: stackTrace,
            fallbackCategory: RealtimeErrorCategory.unknown,
          ),
        );
      }
    }

    diagnostics.recordEvent(
      DiagnosticEventType.eventDispatched,
      level: DiagnosticLevel.debug,
      component: 'event_router',
      message:
          'Dispatched "${envelope.event}" to ${targets.length} listener(s).',
      attributes: <String, Object?>{
        'event': envelope.event,
        'listenerCount': targets.length,
        if (envelope.channel != null) 'channel': envelope.channel,
      },
    );
  }

  /// Clears all registered listeners and middleware.
  void clear() {
    for (final list in _listeners.values) {
      for (final entry in list) {
        entry._cancelled = true;
      }
    }
    for (final entry in _wildcardListeners) {
      entry._cancelled = true;
    }
    _listeners.clear();
    _wildcardListeners.clear();
    _middleware.clear();
  }
}
