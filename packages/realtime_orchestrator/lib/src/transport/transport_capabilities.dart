import 'package:meta/meta.dart';

/// Describes how a transport handles heartbeats and keepalives.
enum HeartbeatMode {
  /// Transport provides no heartbeat support.
  none,

  /// Transport relies on protocol-level keepalive frames (e.g., IO WebSocket
  /// `pingInterval`) without exposing incoming pong RTT callbacks.
  nativeKeepaliveOnly,

  /// Transport emits explicit ping/pong events and can report RTT latency
  /// (e.g., Engine.IO heartbeat packets).
  nativeWithLatency,

  /// Transport exchanges application-level ping/pong envelopes to measure RTT.
  applicationLevel,
}

/// Declares the exact capabilities of a [RealtimeTransport] implementation.
///
/// The orchestration layer inspects these flags instead of making unsafe
/// assumptions (for example, assuming every WebSocket server supports ACKs
/// or assuming Web browsers allow custom WebSocket handshake headers).
@immutable
final class TransportCapabilities {
  /// Creates a [TransportCapabilities] descriptor.
  const TransportCapabilities({
    required this.protocolName,
    this.supportsNativeAck = false,
    this.supportsApplicationCorrelation = false,
    this.supportsCustomHandshakeHeaders = false,
    this.supportsAuthPayload = false,
    this.supportsServerRooms = false,
    this.supportsBinaryPayloads = false,
    this.supportsProtocolDisconnectCodes = false,
    this.supportsClientInitiatedPing = false,
    this.heartbeatMode = HeartbeatMode.none,
    this.managesOwnReconnection = false,
    this.supportsNamespaces = false,
  });

  /// Canonical transport protocol identifier (e.g., `websocket`, `socket_io`).
  final String protocolName;

  /// True if the protocol supports native per-message acknowledgements
  /// (e.g., Socket.IO `emitWithAck`).
  final bool supportsNativeAck;

  /// True if the adapter is configured with an application-level correlation
  /// protocol for request-response envelopes over a bidirectional stream.
  final bool supportsApplicationCorrelation;

  /// True if the current runtime/protocol can send custom HTTP handshake headers.
  final bool supportsCustomHandshakeHeaders;

  /// True if the protocol supports a structured auth object during handshake
  /// (e.g., Socket.IO `auth` payload).
  final bool supportsAuthPayload;

  /// True if the underlying protocol exposes server-side rooms/namespaces
  /// through an adapter subscription handler.
  final bool supportsServerRooms;

  /// True if binary payloads (`List<int>` / `Uint8List`) are supported.
  final bool supportsBinaryPayloads;

  /// True if numeric protocol disconnect codes are reported on close.
  final bool supportsProtocolDisconnectCodes;

  /// True if the adapter can send an explicit ping probe when requested by
  /// `HeartbeatMonitor`.
  final bool supportsClientInitiatedPing;

  /// Heartbeat mode supported by the transport adapter.
  final HeartbeatMode heartbeatMode;

  /// Must remain `false` when orchestrated by `realtime_orchestrator`.
  /// If an adapter reports `true`, the orchestrator refuses duplicate retry loops.
  final bool managesOwnReconnection;

  /// True if the protocol natively supports multiplexed namespaces.
  final bool supportsNamespaces;

  /// True if either native ACK or application-level correlation is supported.
  bool get supportsRequestResponse =>
      supportsNativeAck || supportsApplicationCorrelation;
}
