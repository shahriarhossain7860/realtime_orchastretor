import 'dart:async';

import 'package:flutter/widgets.dart';
import 'package:realtime_orchestrator/realtime_orchestrator.dart';

import 'realtime_client_scope.dart';

/// Rebuilds when a [RealtimeClient]'s connection state changes.
class RealtimeConnectionBuilder extends StatelessWidget {
  /// Creates a [RealtimeConnectionBuilder].
  const RealtimeConnectionBuilder({
    super.key,
    this.client,
    required this.builder,
  });

  /// Optional explicit client; falls back to [RealtimeClientScope.of].
  final RealtimeClient? client;

  /// Builder invoked with the latest [RealtimeConnectionState].
  final Widget Function(BuildContext context, RealtimeConnectionState state)
      builder;

  @override
  Widget build(BuildContext context) {
    final target = client ?? RealtimeClientScope.of(context);
    return StreamBuilder<RealtimeConnectionState>(
      stream: target.connectionStates,
      initialData: target.connectionState,
      builder: (context, snapshot) =>
          builder(context, snapshot.data ?? target.connectionState),
    );
  }
}

/// Rebuilds periodically and on key lifecycle/heartbeat/diagnostic events with
/// a fresh [HealthSnapshot].
class RealtimeHealthBuilder extends StatefulWidget {
  /// Creates a [RealtimeHealthBuilder].
  const RealtimeHealthBuilder({
    super.key,
    this.client,
    this.refreshInterval = const Duration(seconds: 1),
    required this.builder,
  });

  /// Optional explicit client; falls back to [RealtimeClientScope.of].
  final RealtimeClient? client;

  /// Periodic refresh cadence for uptime and rolling snapshot updates.
  final Duration refreshInterval;

  /// Builder invoked with the latest [HealthSnapshot].
  final Widget Function(BuildContext context, HealthSnapshot snapshot) builder;

  @override
  State<RealtimeHealthBuilder> createState() => _RealtimeHealthBuilderState();
}

class _RealtimeHealthBuilderState extends State<RealtimeHealthBuilder> {
  RealtimeClient? _client;
  Timer? _timer;
  StreamSubscription<RealtimeConnectionState>? _stateSub;
  StreamSubscription<HeartbeatStatus>? _hbSub;
  HealthSnapshot? _snapshot;

  @override
  void didChangeDependencies() {
    super.didChangeDependencies();
    final next = widget.client ?? RealtimeClientScope.of(context);
    if (!identical(_client, next)) {
      _detach();
      _client = next;
      _attach(next);
    }
  }

  @override
  void didUpdateWidget(RealtimeHealthBuilder oldWidget) {
    super.didUpdateWidget(oldWidget);
    if (!identical(widget.client, oldWidget.client) ||
        widget.refreshInterval != oldWidget.refreshInterval) {
      final next = widget.client ?? RealtimeClientScope.of(context);
      _detach();
      _client = next;
      _attach(next);
    }
  }

  void _attach(RealtimeClient client) {
    _snapshot = client.healthSnapshot;
    _stateSub = client.connectionStates.listen((_) => _refresh());
    _hbSub = client.heartbeatStatus.listen((_) => _refresh());
    _timer = Timer.periodic(widget.refreshInterval, (_) => _refresh());
  }

  void _refresh() {
    final client = _client;
    if (!mounted || client == null) {
      return;
    }
    setState(() {
      _snapshot = client.healthSnapshot;
    });
  }

  void _detach() {
    _timer?.cancel();
    _timer = null;
    unawaited(_stateSub?.cancel());
    _stateSub = null;
    unawaited(_hbSub?.cancel());
    _hbSub = null;
  }

  @override
  void dispose() {
    _detach();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final snapshot = _snapshot ?? _client!.healthSnapshot;
    return widget.builder(context, snapshot);
  }
}

/// Rebuilds when session recovery advances through its 8 lifecycle stages.
class RealtimeRecoveryBuilder extends StatelessWidget {
  /// Creates a [RealtimeRecoveryBuilder].
  const RealtimeRecoveryBuilder({
    super.key,
    this.client,
    required this.builder,
  });

  /// Optional explicit client; falls back to [RealtimeClientScope.of].
  final RealtimeClient? client;

  /// Builder receiving the latest [RecoveryEvent] (or `null` before recovery).
  final Widget Function(BuildContext context, RecoveryEvent? event) builder;

  @override
  Widget build(BuildContext context) {
    final target = client ?? RealtimeClientScope.of(context);
    return StreamBuilder<RecoveryEvent>(
      stream: target.recoveryEvents,
      builder: (context, snapshot) => builder(context, snapshot.data),
    );
  }
}

/// Subscribes declaratively to a typed event on [RealtimeClient] and rebuilds
/// on every matching payload.
class RealtimeEventBuilder<T> extends StatefulWidget {
  /// Creates a [RealtimeEventBuilder].
  const RealtimeEventBuilder({
    super.key,
    this.client,
    required this.event,
    this.decoder,
    this.filter,
    this.initialData,
    required this.builder,
  });

  /// Optional explicit client; falls back to [RealtimeClientScope.of].
  final RealtimeClient? client;

  /// Event name to listen for.
  final String event;

  /// Optional typed payload decoder.
  final T Function(Object? raw)? decoder;

  /// Optional predicate filtering events.
  final bool Function(T data)? filter;

  /// Optional initial value before the first event arrives.
  final T? initialData;

  /// Builder receiving the latest decoded event payload (or `null`).
  final Widget Function(BuildContext context, T? data) builder;

  @override
  State<RealtimeEventBuilder<T>> createState() =>
      _RealtimeEventBuilderState<T>();
}

class _RealtimeEventBuilderState<T> extends State<RealtimeEventBuilder<T>> {
  RealtimeClient? _client;
  EventSubscription? _subscription;
  T? _latest;

  @override
  void initState() {
    super.initState();
    _latest = widget.initialData;
  }

  @override
  void didChangeDependencies() {
    super.didChangeDependencies();
    final next = widget.client ?? RealtimeClientScope.of(context);
    if (!identical(_client, next)) {
      _unsubscribe();
      _client = next;
      _subscribe(next);
    }
  }

  @override
  void didUpdateWidget(RealtimeEventBuilder<T> oldWidget) {
    super.didUpdateWidget(oldWidget);
    if (!identical(widget.client, oldWidget.client) ||
        widget.event != oldWidget.event) {
      final next = widget.client ?? RealtimeClientScope.of(context);
      _unsubscribe();
      _client = next;
      _subscribe(next);
    }
  }

  void _subscribe(RealtimeClient client) {
    _subscription = client.on<T>(
      widget.event,
      (data) {
        if (!mounted) {
          return;
        }
        setState(() {
          _latest = data;
        });
      },
      decoder: widget.decoder,
      filter: widget.filter,
    );
  }

  void _unsubscribe() {
    _subscription?.cancel();
    _subscription = null;
  }

  @override
  void dispose() {
    _unsubscribe();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) => widget.builder(context, _latest);
}
