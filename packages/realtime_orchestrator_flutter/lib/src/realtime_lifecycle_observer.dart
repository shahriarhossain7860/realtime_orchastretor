import 'dart:async';

import 'package:flutter/widgets.dart';
import 'package:realtime_orchestrator/realtime_orchestrator.dart';

/// Behavior applied when the Flutter app transitions between foreground and
/// background lifecycle states.
enum AppBackgroundPolicy {
  /// Leave connections untouched; rely on OS/socket keepalives.
  keepConnected,

  /// Gracefully disconnect after entering `paused` and reconnect on `resumed`.
  disconnectInBackground,

  /// Keep connected when backgrounded, but issue a network restoration hint
  /// when returning to `resumed` if disconnected.
  hintReconnectOnResume,
}

/// Coordinates Flutter [AppLifecycleState] transitions with a [RealtimeClient]
/// (or [MultiClientOrchestrator]).
final class RealtimeLifecycleObserver with WidgetsBindingObserver {
  /// Creates a [RealtimeLifecycleObserver].
  RealtimeLifecycleObserver({
    required this.client,
    this.policy = AppBackgroundPolicy.hintReconnectOnResume,
  });

  /// Observed client instance.
  final RealtimeClient client;

  /// Policy applied on background/foreground transitions.
  final AppBackgroundPolicy policy;

  bool _attached = false;
  bool _disconnectedByObserver = false;

  /// Begins listening to Flutter's `WidgetsBinding` lifecycle notifications.
  void attach() {
    if (_attached) {
      return;
    }
    _attached = true;
    WidgetsBinding.instance.addObserver(this);
  }

  /// Stops listening to Flutter's `WidgetsBinding` lifecycle notifications.
  void detach() {
    if (!_attached) {
      return;
    }
    _attached = false;
    WidgetsBinding.instance.removeObserver(this);
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (client.isDisposed) {
      return;
    }
    switch (state) {
      case AppLifecycleState.resumed:
        if (_disconnectedByObserver) {
          _disconnectedByObserver = false;
          unawaited(client.reconnect(reason: ReconnectReason.networkRestored));
        } else if (!client.isConnected &&
            policy != AppBackgroundPolicy.keepConnected) {
          client.notifyNetworkRestored();
        }
      case AppLifecycleState.paused:
        if (policy == AppBackgroundPolicy.disconnectInBackground &&
            client.isConnected) {
          _disconnectedByObserver = true;
          unawaited(client.disconnect(reason: 'app_backgrounded'));
        }
      case AppLifecycleState.inactive:
      case AppLifecycleState.hidden:
      case AppLifecycleState.detached:
        break;
    }
  }
}

/// Lightweight pluggable source of OS connectivity transitions.
///
/// Applications can adapt packages like `connectivity_plus` or custom platform
/// channels without adding plugin dependencies to `realtime_orchestrator_flutter`.
abstract interface class NetworkStatusSource {
  /// Broadcast stream emitting `true` when network connectivity is available.
  Stream<bool> get onConnectivityChanged;
}

/// Forwards network restoration events from a [NetworkStatusSource] to one or
/// more [RealtimeClient] instances (or a [MultiClientOrchestrator]).
final class NetworkRestorationBridge {
  /// Creates a [NetworkRestorationBridge].
  NetworkRestorationBridge({
    required this.source,
    this.onNetworkRestored,
    RealtimeClient? client,
    MultiClientOrchestrator? orchestrator,
  })  : _client = client,
        _orchestrator = orchestrator;

  /// Connectivity event source.
  final NetworkStatusSource source;

  /// Optional custom callback invoked when connectivity returns.
  final VoidCallback? onNetworkRestored;

  final RealtimeClient? _client;
  final MultiClientOrchestrator? _orchestrator;
  StreamSubscription<bool>? _subscription;
  bool _wasOffline = false;

  /// Begins forwarding connectivity restoration hints.
  void start() {
    _subscription ??= source.onConnectivityChanged.listen((isOnline) {
      if (!isOnline) {
        _wasOffline = true;
        return;
      }
      if (_wasOffline) {
        _wasOffline = false;
        _client?.notifyNetworkRestored();
        _orchestrator?.notifyNetworkRestoredAll();
        onNetworkRestored?.call();
      }
    });
  }

  /// Stops listening to connectivity events.
  Future<void> dispose() async {
    await _subscription?.cancel();
    _subscription = null;
  }
}
