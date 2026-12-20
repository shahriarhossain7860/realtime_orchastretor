import 'dart:async';
import 'dart:collection';

import '../core/errors.dart';
import '../core/models.dart';
import '../transport/realtime_transport.dart';
import '../transport/transport_capabilities.dart';

/// Deterministic controllable [RealtimeTransport] for unit, recovery, retry,
/// request-response, and message-replay tests.
final class FakeTransport implements RealtimeTransport {
  /// Creates a [FakeTransport].
  FakeTransport({
    this.name = 'fake',
    TransportCapabilities? capabilities,
  }) : capabilities = capabilities ??
            const TransportCapabilities(
              protocolName: 'fake',
              supportsNativeAck: false,
              supportsApplicationCorrelation: true,
              supportsCustomHandshakeHeaders: true,
              supportsAuthPayload: true,
              supportsBinaryPayloads: true,
              supportsProtocolDisconnectCodes: true,
              supportsClientInitiatedPing: true,
              heartbeatMode: HeartbeatMode.applicationLevel,
            );

  @override
  final String name;

  @override
  final TransportCapabilities capabilities;

  final StreamController<TransportEnvelope> _incomingController =
      StreamController<TransportEnvelope>.broadcast();
  final StreamController<TransportDisconnectEvent> _disconnectController =
      StreamController<TransportDisconnectEvent>.broadcast();
  final StreamController<RealtimeError> _errorController =
      StreamController<RealtimeError>.broadcast();
  final StreamController<TransportHeartbeatEvent> _heartbeatController =
      StreamController<TransportHeartbeatEvent>.broadcast();

  /// Scripted errors thrown in FIFO order by [connect].
  final Queue<RealtimeError> connectFailures = Queue<RealtimeError>();

  /// Scripted errors thrown in FIFO order by [send].
  final Queue<RealtimeError> sendFailures = Queue<RealtimeError>();

  /// Captured connection requests passed to [connect].
  final List<TransportConnectionRequest> connectionRequests =
      <TransportConnectionRequest>[];

  /// Captured outbound envelopes handed to [send].
  final List<TransportEnvelope> sentEnvelopes = <TransportEnvelope>[];

  /// Captured native ACK requests handed to [sendRequestWithAck].
  final List<TransportEnvelope> sentAckRequests = <TransportEnvelope>[];

  /// Optional custom responder for [send].
  Future<TransportSendResult> Function(TransportEnvelope envelope)? onSend;

  /// Optional custom responder for [sendRequestWithAck].
  Future<TransportAckResult> Function(
    TransportEnvelope envelope,
    Duration timeout,
  )? onRequestWithAck;

  /// Optional custom responder for [sendPing].
  Future<Duration?> Function(Duration timeout)? onPing;

  /// Optional simulated delay added to [connect].
  Duration connectDelay = Duration.zero;

  /// Total number of [connect] calls.
  int connectCalls = 0;

  /// Total number of [disconnect] calls.
  int disconnectCalls = 0;

  /// Total number of [dispose] calls.
  int disposeCalls = 0;

  bool _connected = false;
  bool _disposed = false;

  @override
  bool get isConnected => _connected;

  /// Whether [dispose] has been called.
  bool get isDisposed => _disposed;

  @override
  Stream<TransportEnvelope> get incoming => _incomingController.stream;

  @override
  Stream<TransportDisconnectEvent> get disconnects =>
      _disconnectController.stream;

  @override
  Stream<RealtimeError> get errors => _errorController.stream;

  @override
  Stream<TransportHeartbeatEvent> get heartbeats => _heartbeatController.stream;

  @override
  Future<void> connect(TransportConnectionRequest request) async {
    if (_disposed) {
      throw const DisposedException();
    }
    connectCalls += 1;
    connectionRequests.add(request);
    if (connectDelay > Duration.zero) {
      await Future<void>.delayed(connectDelay);
    }
    if (connectFailures.isNotEmpty) {
      throw connectFailures.removeFirst();
    }
    _connected = true;
  }

  @override
  Future<void> disconnect({int? code, String? reason}) async {
    disconnectCalls += 1;
    final wasConnected = _connected;
    _connected = false;
    if (wasConnected && !_disconnectController.isClosed) {
      _disconnectController.add(
        TransportDisconnectEvent(
          wasIntentional: true,
          code: code,
          reason: reason,
        ),
      );
    }
  }

  @override
  Future<TransportSendResult> send(TransportEnvelope envelope) async {
    if (!_connected) {
      throw ConnectionException(
        transportName: name,
        message: 'FakeTransport is not connected.',
      );
    }
    if (sendFailures.isNotEmpty) {
      throw sendFailures.removeFirst();
    }
    sentEnvelopes.add(envelope);
    if (onSend != null) {
      return onSend!(envelope);
    }
    return const TransportSendResult();
  }

  @override
  Future<TransportAckResult> sendRequestWithAck(
    TransportEnvelope envelope, {
    required Duration timeout,
  }) async {
    if (!capabilities.supportsNativeAck) {
      throw TransportCapabilityException(
        capability: 'supportsNativeAck',
        transportName: name,
        message: 'FakeTransport does not support native ACKs.',
      );
    }
    if (!_connected) {
      throw ConnectionException(
        transportName: name,
        message: 'FakeTransport is not connected.',
      );
    }
    sentAckRequests.add(envelope);
    if (onRequestWithAck != null) {
      return onRequestWithAck!(envelope, timeout);
    }
    return const TransportAckResult(payload: <String, Object?>{'ok': true});
  }

  @override
  Future<Duration?> sendPing({required Duration timeout}) async {
    if (!capabilities.supportsClientInitiatedPing) {
      throw TransportCapabilityException(
        capability: 'supportsClientInitiatedPing',
        transportName: name,
        message: 'FakeTransport does not support ping probes.',
      );
    }
    if (onPing != null) {
      return onPing!(timeout);
    }
    return const Duration(milliseconds: 12);
  }

  /// Injects an inbound envelope as if received from the server.
  void emitIncoming(TransportEnvelope envelope) {
    if (!_incomingController.isClosed) {
      _incomingController.add(envelope);
    }
  }

  /// Simulates a correlated server response for a prior request.
  void emitResponse(
    String correlationId,
    Object? payload, {
    String event = 'response',
    bool isError = false,
    RealtimeError? error,
  }) {
    emitIncoming(
      TransportEnvelope(
        event: event,
        payload: payload,
        correlationId: correlationId,
        isResponse: true,
        isErrorResponse: isError,
        error: error,
      ),
    );
  }

  /// Simulates an unexpected server-side disconnection.
  void simulateDisconnect({
    int? code = 1006,
    String? reason = 'network_lost',
    RealtimeError? error,
    bool wasIntentional = false,
  }) {
    _connected = false;
    if (!_disconnectController.isClosed) {
      _disconnectController.add(
        TransportDisconnectEvent(
          wasIntentional: wasIntentional,
          code: code,
          reason: reason,
          error: error ??
              const ConnectionException(
                category: RealtimeErrorCategory.temporary,
                message: 'Simulated unexpected disconnect.',
              ),
        ),
      );
    }
  }

  /// Simulates a normalized transport error.
  void emitError(RealtimeError error) {
    if (!_errorController.isClosed) {
      _errorController.add(error);
    }
  }

  /// Simulates a protocol heartbeat event (e.g., Engine.IO ping/pong).
  void emitHeartbeat(TransportHeartbeatEvent event) {
    if (!_heartbeatController.isClosed) {
      _heartbeatController.add(event);
    }
  }

  @override
  Future<void> dispose() async {
    disposeCalls += 1;
    if (_disposed) {
      return;
    }
    _disposed = true;
    _connected = false;
    await _incomingController.close();
    await _disconnectController.close();
    await _errorController.close();
    await _heartbeatController.close();
  }
}
