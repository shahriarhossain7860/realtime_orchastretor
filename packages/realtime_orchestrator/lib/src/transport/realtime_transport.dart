import 'dart:async';

import 'package:meta/meta.dart';

import '../auth/auth_provider.dart';
import '../core/errors.dart';
import '../core/models.dart';
import 'transport_capabilities.dart';

/// Connection parameters handed to a [RealtimeTransport] during connect.
@immutable
final class TransportConnectionRequest {
  /// Creates a [TransportConnectionRequest].
  const TransportConnectionRequest({
    required this.endpoint,
    required this.timeout,
    this.headers = const <String, String>{},
    this.queryParameters = const <String, String>{},
    this.credentials,
    this.transportOptions = const <String, Object?>{},
    this.isReconnect = false,
  });

  /// Target endpoint URI.
  final Uri endpoint;

  /// Per-attempt connection timeout.
  final Duration timeout;

  /// Merged static headers (excluding secret logging).
  final Map<String, String> headers;

  /// Merged static query parameters.
  final Map<String, String> queryParameters;

  /// Dynamic credentials fetched from `AuthLifecycleManager`, if configured.
  final AuthCredentials? credentials;

  /// Transport-specific configuration options.
  final Map<String, Object?> transportOptions;

  /// True when called as part of a reconnection attempt.
  final bool isReconnect;

  /// Merges static and credential query parameters without mutating inputs.
  Map<String, String> get effectiveQueryParameters => <String, String>{
        ...queryParameters,
        if (credentials != null) ...credentials!.queryParameters,
      };

  /// Merges static and credential headers without mutating inputs.
  Map<String, String> get effectiveHeaders => <String, String>{
        ...headers,
        if (credentials != null) ...credentials!.headers,
      };

  @override
  String toString() =>
      'TransportConnectionRequest(endpoint: $endpoint, isReconnect: $isReconnect, '
      'hasCredentials: ${credentials != null})';
}

/// Result returned from a transport send operation.
@immutable
final class TransportSendResult {
  /// Creates a [TransportSendResult].
  const TransportSendResult({
    this.acknowledged = false,
    this.ackPayload,
  });

  /// True if the transport received an explicit server acknowledgement.
  final bool acknowledged;

  /// Optional acknowledgement payload from the server.
  final Object? ackPayload;
}

/// Result returned from a native transport request-with-ACK operation.
@immutable
final class TransportAckResult {
  /// Creates a [TransportAckResult].
  const TransportAckResult({
    required this.payload,
    this.isError = false,
    this.error,
  });

  /// Raw acknowledgement payload returned by the server.
  final Object? payload;

  /// True if the acknowledgement payload represents a server-side error.
  final bool isError;

  /// Optional normalized error if [isError] is true.
  final RealtimeError? error;
}

/// Optional protocol hook that converts transport-specific errors into
/// normalized [RealtimeError] instances.
abstract interface class TransportErrorNormalizer {
  /// Normalizes [error] thrown by the underlying transport SDK.
  RealtimeError normalizeError(Object error, [StackTrace? stackTrace]);
}

/// Unified transport abstraction implemented by protocol adapters such as
/// `WebSocketTransport` and `SocketIoTransport`.
///
/// Important contract rules:
/// 1. Adapters MUST disable any native SDK auto-reconnection loop so retry
///    scheduling is coordinated exclusively by `realtime_orchestrator`.
/// 2. Adapters MUST accurately advertise their capabilities via [capabilities].
/// 3. Adapters MUST be safe to `dispose()` multiple times (idempotent).
/// 4. Adapters MUST normalize protocol-specific errors into [RealtimeError].
abstract interface class RealtimeTransport {
  /// Unique human-readable adapter name (e.g., `'websocket'`, `'socket_io'`).
  String get name;

  /// Capability descriptor for this adapter instance.
  TransportCapabilities get capabilities;

  /// Whether the underlying socket currently considers itself connected.
  bool get isConnected;

  /// Broadcast stream of normalized inbound envelopes.
  Stream<TransportEnvelope> get incoming;

  /// Broadcast stream of unexpected or completed disconnect notifications.
  Stream<TransportDisconnectEvent> get disconnects;

  /// Broadcast stream of normalized transport errors.
  Stream<RealtimeError> get errors;

  /// Broadcast stream of protocol-specific heartbeat events.
  Stream<TransportHeartbeatEvent> get heartbeats;

  /// Establishes the transport connection.
  ///
  /// Throws a normalized [RealtimeError] on failure or timeout.
  Future<void> connect(TransportConnectionRequest request);

  /// Gracefully disconnects the transport.
  Future<void> disconnect({int? code, String? reason});

  /// Sends an outbound [envelope] over the connected transport.
  Future<TransportSendResult> send(TransportEnvelope envelope);

  /// Sends a request using native transport acknowledgements (only called when
  /// [TransportCapabilities.supportsNativeAck] is `true`).
  Future<TransportAckResult> sendRequestWithAck(
    TransportEnvelope envelope, {
    required Duration timeout,
  });

  /// Sends a protocol-level or adapter-level heartbeat ping probe (only called
  /// when [TransportCapabilities.supportsClientInitiatedPing] is `true`).
  ///
  /// Returns measured RTT if the adapter resolves it inline, or `null` when
  /// reported asynchronously on [heartbeats].
  Future<Duration?> sendPing({required Duration timeout});

  /// Releases all underlying sockets, timers, and stream controllers.
  /// Must be idempotent.
  Future<void> dispose();
}

/// Helper mixin providing safe default [sendRequestWithAck] and [sendPing]
/// error behavior for adapters that do not support them natively.
mixin RealtimeTransportDefaults implements RealtimeTransport {
  @override
  Future<TransportAckResult> sendRequestWithAck(
    TransportEnvelope envelope, {
    required Duration timeout,
  }) =>
      Future<TransportAckResult>.error(
        TransportCapabilityException(
          capability: 'supportsNativeAck',
          transportName: name,
          message:
              'Transport "$name" does not support native request acknowledgements.',
        ),
      );

  @override
  Future<Duration?> sendPing({required Duration timeout}) =>
      Future<Duration?>.error(
        TransportCapabilityException(
          capability: 'supportsClientInitiatedPing',
          transportName: name,
          message:
              'Transport "$name" does not support client-initiated ping probes.',
        ),
      );
}
