import 'dart:async';

import '../client/realtime_client.dart';
import '../core/config.dart';
import '../core/models.dart';
import '../transport/realtime_transport.dart';

/// Describes a contract check run against any [RealtimeTransport] adapter.
final class TransportContractResult {
  /// Creates a [TransportContractResult].
  const TransportContractResult({
    required this.testName,
    required this.passed,
    this.error,
  });

  final String testName;
  final bool passed;
  final Object? error;
}

/// Runs the shared orchestration transport contract checks against an adapter
/// built by [createTransport] targeting [endpoint].
///
/// Package authors implementing custom adapters can invoke this helper inside
/// their `package:test` suite to validate compliance with core contracts:
/// - Does not run competing native auto-reconnection.
/// - Connects, reports `isConnected == true`, sends, and disconnects cleanly.
/// - Rejects sending while disconnected.
/// - Exposes valid broadcast streams.
/// - Supports idempotent `dispose()`.
Future<List<TransportContractResult>> runTransportContractTests({
  required RealtimeTransport Function() createTransport,
  required Uri endpoint,
  Duration timeout = const Duration(seconds: 5),
}) async {
  final results = <TransportContractResult>[];

  Future<void> runCase(String name, Future<void> Function() body) async {
    try {
      await body();
      results.add(TransportContractResult(testName: name, passed: true));
    } catch (error) {
      results.add(
        TransportContractResult(testName: name, passed: false, error: error),
      );
    }
  }

  await runCase('disables competing native reconnection', () async {
    final transport = createTransport();
    try {
      if (transport.capabilities.managesOwnReconnection) {
        throw StateError(
          'Adapter "${transport.name}" reported managesOwnReconnection=true.',
        );
      }
      if (transport.capabilities.protocolName.isEmpty) {
        throw StateError('Adapter must declare a non-empty protocolName.');
      }
    } finally {
      await transport.dispose();
    }
  });

  await runCase('exposes broadcast streams and idempotent dispose', () async {
    final transport = createTransport();
    final sub1 = transport.incoming.listen((_) {});
    final sub2 = transport.incoming.listen((_) {});
    await sub1.cancel();
    await sub2.cancel();
    await transport.dispose();
    await transport.dispose();
  });

  await runCase('connects, sends envelope, and disconnects cleanly', () async {
    final transport = createTransport();
    try {
      await transport.connect(
        TransportConnectionRequest(endpoint: endpoint, timeout: timeout),
      );
      if (!transport.isConnected) {
        throw StateError('Expected isConnected == true after connect().');
      }
      await transport.send(
        const TransportEnvelope(
          event: 'contract.ping',
          payload: <String, Object?>{'hello': 'world'},
        ),
      );
      await transport.disconnect(reason: 'contract_complete');
      if (transport.isConnected) {
        throw StateError('Expected isConnected == false after disconnect().');
      }
    } finally {
      await transport.dispose();
    }
  });

  await runCase('rejects send while disconnected', () async {
    final transport = createTransport();
    try {
      var threw = false;
      try {
        await transport.send(
          const TransportEnvelope(event: 'contract.should_fail'),
        );
      } catch (_) {
        threw = true;
      }
      if (!threw) {
        throw StateError('Expected send() while disconnected to throw.');
      }
    } finally {
      await transport.dispose();
    }
  });

  await runCase('works through RealtimeClient orchestration API', () async {
    final transport = createTransport();
    final client = RealtimeClient(
      transport: transport,
      config: RealtimeConfig(
        endpoint: endpoint,
        connectTimeout: timeout,
        disconnectTimeout: timeout,
      ),
    );
    try {
      await client.connect();
      if (!client.isConnected) {
        throw StateError(
            'Expected client.isConnected == true after connect().');
      }
      await client.send(
        'contract.client_ping',
        const <String, Object?>{'source': 'contract'},
      );
      await client.disconnect(reason: 'contract_verify');
      if (client.isConnected) {
        throw StateError(
          'Expected client.isConnected == false after disconnect().',
        );
      }
    } finally {
      await client.dispose();
    }
  });

  return results;
}
