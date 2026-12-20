import 'dart:async';

import '../core/errors.dart';
import '../diagnostics/diagnostics.dart';
import 'realtime_client.dart';

/// Coordinates multiple independent [RealtimeClient] instances (for example:
/// chat, notifications, live tracking, and analytics) with full resource
/// isolation and unified health/lifecycle control.
final class MultiClientOrchestrator {
  /// Creates a [MultiClientOrchestrator].
  MultiClientOrchestrator();

  final Map<String, RealtimeClient> _clients = <String, RealtimeClient>{};
  final Map<String, StreamSubscription<DiagnosticEvent>> _diagSubs =
      <String, StreamSubscription<DiagnosticEvent>>{};
  final StreamController<({String name, DiagnosticEvent event})>
      _aggregatedDiagnostics =
      StreamController<({String name, DiagnosticEvent event})>.broadcast();
  bool _disposed = false;

  /// Immutable list of registered client names.
  List<String> get names => List<String>.unmodifiable(_clients.keys);

  /// Immutable view of all registered clients.
  Map<String, RealtimeClient> get clients =>
      Map<String, RealtimeClient>.unmodifiable(_clients);

  /// Aggregated stream of diagnostic events across all registered clients.
  Stream<({String name, DiagnosticEvent event})> get diagnostics =>
      _aggregatedDiagnostics.stream;

  /// Registers [client] under a unique [name].
  void register(String name, RealtimeClient client) {
    if (_disposed) {
      throw const DisposedException();
    }
    if (_clients.containsKey(name)) {
      throw ConfigurationException(
        code: 'duplicate_client_name',
        message: 'A client named "$name" is already registered.',
      );
    }
    _clients[name] = client;
    _diagSubs[name] = client.diagnosticEvents.listen((event) {
      if (!_aggregatedDiagnostics.isClosed) {
        _aggregatedDiagnostics.add((name: name, event: event));
      }
    });
  }

  /// Looks up a registered client by [name].
  RealtimeClient? operator [](String name) => _clients[name];

  /// Returns the client registered under [name], or throws if absent.
  RealtimeClient require(String name) {
    final client = _clients[name];
    if (client == null) {
      throw ConfigurationException(
        code: 'unknown_client_name',
        message: 'No client registered under "$name".',
      );
    }
    return client;
  }

  /// Removes and optionally disposes the client registered under [name].
  Future<void> unregister(String name, {bool dispose = true}) async {
    await _diagSubs.remove(name)?.cancel();
    final client = _clients.remove(name);
    if (dispose && client != null) {
      await client.dispose();
    }
  }

  /// Connects all registered clients concurrently.
  Future<Map<String, Object?>> connectAll() async {
    final errors = <String, Object?>{};
    await Future.wait(
      _clients.entries.map((entry) async {
        try {
          await entry.value.connect();
        } catch (error) {
          errors[entry.key] = error;
        }
      }),
    );
    return errors;
  }

  /// Disconnects all registered clients concurrently.
  Future<void> disconnectAll({String? reason}) async {
    await Future.wait(
      _clients.values.map((client) => client.disconnect(reason: reason)),
    );
  }

  /// Propagates a connectivity restoration hint to all clients.
  void notifyNetworkRestoredAll() {
    for (final client in _clients.values) {
      client.notifyNetworkRestored();
    }
  }

  /// Collects a point-in-time health snapshot from every registered client.
  Map<String, HealthSnapshot> get healthSnapshots =>
      Map<String, HealthSnapshot>.unmodifiable(<String, HealthSnapshot>{
        for (final entry in _clients.entries)
          entry.key: entry.value.healthSnapshot,
      });

  /// Disposes every managed client and closes aggregated diagnostics idempotently.
  Future<void> disposeAll() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    final subs = _diagSubs.values.toList(growable: false);
    _diagSubs.clear();
    for (final sub in subs) {
      await sub.cancel();
    }
    final clientList = _clients.values.toList(growable: false);
    _clients.clear();
    await Future.wait(clientList.map((c) => c.dispose()));
    await _aggregatedDiagnostics.close();
  }
}
