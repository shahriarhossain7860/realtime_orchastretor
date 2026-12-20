import 'package:flutter/widgets.dart';
import 'package:realtime_orchestrator/realtime_orchestrator.dart';

/// Exposes a single [RealtimeClient] to descendant widgets without imposing
/// any external state-management dependency.
class RealtimeClientScope extends InheritedWidget {
  /// Creates a [RealtimeClientScope].
  const RealtimeClientScope({
    super.key,
    required this.client,
    required super.child,
  });

  /// Provided client instance.
  final RealtimeClient client;

  /// Returns the nearest [RealtimeClient] in the widget tree, or `null`.
  static RealtimeClient? maybeOf(BuildContext context) =>
      context.dependOnInheritedWidgetOfExactType<RealtimeClientScope>()?.client;

  /// Returns the nearest [RealtimeClient] or throws a descriptive [FlutterError].
  static RealtimeClient of(BuildContext context) {
    final client = maybeOf(context);
    if (client == null) {
      throw FlutterError(
        'RealtimeClientScope.of() called without a RealtimeClientScope ancestor.',
      );
    }
    return client;
  }

  @override
  bool updateShouldNotify(RealtimeClientScope oldWidget) =>
      !identical(client, oldWidget.client);
}

/// Exposes a [MultiClientOrchestrator] holding multiple independent clients
/// (e.g., chat, notifications, analytics, live tracking).
class MultiRealtimeClientScope extends InheritedWidget {
  /// Creates a [MultiRealtimeClientScope].
  const MultiRealtimeClientScope({
    super.key,
    required this.orchestrator,
    required super.child,
  });

  /// Provided multi-client orchestrator.
  final MultiClientOrchestrator orchestrator;

  /// Returns the nearest [MultiClientOrchestrator], or `null`.
  static MultiClientOrchestrator? maybeOf(BuildContext context) => context
      .dependOnInheritedWidgetOfExactType<MultiRealtimeClientScope>()
      ?.orchestrator;

  /// Returns the nearest [MultiClientOrchestrator] or throws a [FlutterError].
  static MultiClientOrchestrator of(BuildContext context) {
    final orchestrator = maybeOf(context);
    if (orchestrator == null) {
      throw FlutterError(
        'MultiRealtimeClientScope.of() called without a '
        'MultiRealtimeClientScope ancestor.',
      );
    }
    return orchestrator;
  }

  /// Looks up a named [RealtimeClient] from the nearest scope.
  static RealtimeClient clientOf(BuildContext context, String name) =>
      of(context).require(name);

  @override
  bool updateShouldNotify(MultiRealtimeClientScope oldWidget) =>
      !identical(orchestrator, oldWidget.orchestrator);
}
