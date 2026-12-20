import 'package:meta/meta.dart';

/// Optional application-level JSON ping/pong heartbeat protocol configuration
/// for WebSocket servers that support application heartbeat envelopes.
///
/// This is distinct from RFC 6455 protocol-level ping/pong frames (which on
/// IO platforms are configured via [WebSocketTransportConfig.nativePingInterval]).
@immutable
final class WebSocketHeartbeatProtocol {
  /// Creates a [WebSocketHeartbeatProtocol].
  const WebSocketHeartbeatProtocol({
    this.pingEvent = '__ping__',
    this.pongEvent = '__pong__',
    this.timestampField = 'timestamp',
  });

  /// Event name sent by the client for ping probes.
  final String pingEvent;

  /// Event name expected back from the server as pong reply.
  final String pongEvent;

  /// Payload field carrying UTC epoch milliseconds for RTT measurement.
  final String timestampField;
}

/// Configuration specific to `WebSocketTransport`.
@immutable
final class WebSocketTransportConfig {
  /// Creates a [WebSocketTransportConfig].
  const WebSocketTransportConfig({
    this.protocols,
    this.enableCorrelationProtocol = false,
    this.nativePingInterval = const Duration(seconds: 25),
    this.heartbeatProtocol,
    this.eventField = 'event',
    this.payloadField = 'payload',
    this.channelField = 'channel',
    this.correlationIdField = 'correlationId',
    this.idempotencyKeyField = 'idempotencyKey',
    this.metadataField = 'metadata',
    this.typeField = 'type',
    this.errorField = 'error',
  });

  /// Optional WebSocket subprotocols negotiated during handshake.
  final Iterable<String>? protocols;

  /// Explicitly enables application-level request-response correlation framing.
  ///
  /// Defaults to `false` because not every WebSocket server implements
  /// correlated request-response semantics automatically.
  final bool enableCorrelationProtocol;

  /// Protocol-level keepalive interval supported on `dart:io` platforms.
  ///
  /// Ignored on Web browsers where the browser controls keepalive frames.
  final Duration? nativePingInterval;

  /// Optional application-level JSON ping/pong protocol for RTT measurement.
  final WebSocketHeartbeatProtocol? heartbeatProtocol;

  /// JSON key for the logical event name.
  final String eventField;

  /// JSON key for the message payload.
  final String payloadField;

  /// JSON key for the logical channel name.
  final String channelField;

  /// JSON key for request/response correlation ID.
  final String correlationIdField;

  /// JSON key for idempotency keys.
  final String idempotencyKeyField;

  /// JSON key for non-sensitive message metadata.
  final String metadataField;

  /// JSON key indicating envelope type (`event`, `request`, `response`, `error`).
  final String typeField;

  /// JSON key carrying normalized server error objects on error responses.
  final String errorField;
}
