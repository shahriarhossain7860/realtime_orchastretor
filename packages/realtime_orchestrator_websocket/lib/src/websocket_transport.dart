import 'dart:async';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import 'platform_connector_stub.dart'
    if (dart.library.io) 'platform_connector_io.dart'
    if (dart.library.js_interop) 'platform_connector_web.dart';
import 'websocket_codec.dart';
import 'websocket_config.dart';
import 'websocket_error_normalizer.dart';

/// Signature allowing custom [WebSocketChannel] creation (for custom TLS
/// `HttpClient` setup or deterministic testing with in-memory channels).
typedef WebSocketChannelFactory = Future<WebSocketChannel> Function(
  Uri uri,
  TransportConnectionRequest request,
  WebSocketTransportConfig config,
);

/// Cross-platform WebSocket adapter implementing [RealtimeTransport].
///
/// Retains authentic WebSocket protocol semantics:
/// - Handshake headers are sent on IO platforms; on Web browsers,
///   [capabilities] accurately sets `supportsCustomHandshakeHeaders: false`.
/// - Application-level request-response correlation is opt-in via
///   [WebSocketTransportConfig.enableCorrelationProtocol].
/// - RFC 6455 keepalive (`nativePingInterval`) and optional application-level
///   JSON ping/pong (`heartbeatProtocol`) are modeled separately and never
///   conflated with Socket.IO Engine.IO heartbeats.
final class WebSocketTransport
    with RealtimeTransportDefaults
    implements RealtimeTransport {
  /// Creates a [WebSocketTransport].
  WebSocketTransport({
    this.config = const WebSocketTransportConfig(),
    WebSocketEnvelopeCodec? codec,
    WebSocketErrorNormalizer? errorNormalizer,
    WebSocketChannelFactory? channelFactory,
  })  : _codec = codec ?? JsonWebSocketEnvelopeCodec(config: config),
        _errorNormalizer = errorNormalizer ?? const WebSocketErrorNormalizer(),
        _channelFactory = channelFactory;

  /// Adapter configuration.
  final WebSocketTransportConfig config;

  final WebSocketEnvelopeCodec _codec;
  final WebSocketErrorNormalizer _errorNormalizer;
  final WebSocketChannelFactory? _channelFactory;

  final StreamController<TransportEnvelope> _incomingController =
      StreamController<TransportEnvelope>.broadcast();
  final StreamController<TransportDisconnectEvent> _disconnectController =
      StreamController<TransportDisconnectEvent>.broadcast();
  final StreamController<RealtimeError> _errorController =
      StreamController<RealtimeError>.broadcast();
  final StreamController<TransportHeartbeatEvent> _heartbeatController =
      StreamController<TransportHeartbeatEvent>.broadcast();

  WebSocketChannel? _channel;
  // Cancelled inside _cleanupChannel and dispose.
  // ignore: cancel_subscriptions
  StreamSubscription<Object?>? _streamSub;
  Completer<Duration>? _pendingPong;
  DateTime? _lastPingSentAt;
  bool _connected = false;
  bool _intentionalClose = false;
  bool _disposed = false;

  @override
  String get name => 'websocket';

  @override
  TransportCapabilities get capabilities {
    final hb = config.heartbeatProtocol;
    final HeartbeatMode hbMode;
    if (hb != null) {
      hbMode = HeartbeatMode.applicationLevel;
    } else if (platformSupportsNativeKeepalive &&
        config.nativePingInterval != null) {
      hbMode = HeartbeatMode.nativeKeepaliveOnly;
    } else {
      hbMode = HeartbeatMode.none;
    }

    return TransportCapabilities(
      protocolName: 'websocket',
      supportsNativeAck: false,
      supportsApplicationCorrelation: config.enableCorrelationProtocol,
      supportsCustomHandshakeHeaders: platformSupportsCustomHandshakeHeaders,
      supportsAuthPayload: false,
      supportsServerRooms: false,
      supportsBinaryPayloads: true,
      supportsProtocolDisconnectCodes: true,
      supportsClientInitiatedPing: hb != null,
      heartbeatMode: hbMode,
      managesOwnReconnection: false,
      supportsNamespaces: false,
    );
  }

  @override
  bool get isConnected => _connected;

  @override
  Stream<TransportEnvelope> get incoming => _incomingController.stream;

  @override
  Stream<TransportDisconnectEvent> get disconnects =>
      _disconnectController.stream;

  @override
  Stream<RealtimeError> get errors => _errorController.stream;

  @override
  Stream<TransportHeartbeatEvent> get heartbeats => _heartbeatController.stream;

  Uri _buildUri(TransportConnectionRequest request) {
    final params = request.effectiveQueryParameters;
    if (params.isEmpty) {
      return request.endpoint;
    }
    return request.endpoint.replace(
      queryParameters: <String, String>{
        ...request.endpoint.queryParameters,
        ...params,
      },
    );
  }

  @override
  Future<void> connect(TransportConnectionRequest request) async {
    if (_disposed) {
      throw const DisposedException(
        message: 'WebSocketTransport has already been disposed.',
      );
    }
    final scheme = request.endpoint.scheme.toLowerCase();
    if (scheme != 'ws' && scheme != 'wss') {
      throw ConfigurationException(
        code: 'invalid_ws_scheme',
        transportName: name,
        message:
            'WebSocketTransport requires a "ws" or "wss" endpoint URI, got '
            '"${request.endpoint.scheme}".',
      );
    }

    await _cleanupChannel();
    _intentionalClose = false;

    final uri = _buildUri(request);
    final headers = <String, String>{
      ...request.effectiveHeaders,
      if (request.credentials != null) ...request.credentials!.buildHeaders(),
    };

    try {
      final channel = _channelFactory != null
          ? await _channelFactory(uri, request, config)
          : await connectPlatformWebSocket(
              uri: uri,
              headers: headers,
              timeout: request.timeout,
              protocols: config.protocols,
              pingInterval: config.nativePingInterval,
            );

      if (_disposed) {
        await channel.sink.close(1000, 'disposed');
        throw const DisposedException();
      }

      _channel = channel;
      _connected = true;

      _streamSub = channel.stream.listen(
        _handleRawMessage,
        onError: (Object error, StackTrace stackTrace) {
          final normalized = _errorNormalizer.normalizeError(error, stackTrace);
          if (!_errorController.isClosed) {
            _errorController.add(normalized);
          }
        },
        onDone: () {
          unawaited(_handleSocketClosed(channel));
        },
        cancelOnError: false,
      );
    } catch (error, stackTrace) {
      _connected = false;
      throw _errorNormalizer.normalizeError(error, stackTrace);
    }
  }

  void _handleRawMessage(Object? rawFrame) {
    final TransportEnvelope envelope;
    try {
      envelope = _codec.decode(rawFrame);
    } catch (error, stackTrace) {
      final normalized = _errorNormalizer.normalizeError(error, stackTrace);
      if (!_errorController.isClosed) {
        _errorController.add(normalized);
      }
      return;
    }

    final hb = config.heartbeatProtocol;
    if (hb != null && envelope.event == hb.pongEvent) {
      final now = DateTime.now().toUtc();
      final latency = _lastPingSentAt != null
          ? now.difference(_lastPingSentAt!)
          : Duration.zero;
      _lastPingSentAt = null;
      final pending = _pendingPong;
      _pendingPong = null;
      if (pending != null && !pending.isCompleted) {
        pending.complete(latency);
      }
      if (!_heartbeatController.isClosed) {
        _heartbeatController.add(
          TransportHeartbeatEvent(
            source: HeartbeatSource.applicationLevel,
            timestamp: now,
            latency: latency,
            isPing: false,
          ),
        );
      }
      return;
    }

    if (!_incomingController.isClosed) {
      _incomingController.add(envelope);
    }
  }

  Future<void> _handleSocketClosed(WebSocketChannel channel) async {
    if (!identical(_channel, channel)) {
      return;
    }
    final wasIntentional = _intentionalClose;
    final closeCode = channel.closeCode;
    final closeReason = channel.closeReason;
    _connected = false;
    _channel = null;

    final pending = _pendingPong;
    _pendingPong = null;
    if (pending != null && !pending.isCompleted) {
      pending.completeError(
        const ConnectionException(
          code: 'ws_closed_during_ping',
          message: 'WebSocket closed before pong response arrived.',
          transportName: 'websocket',
        ),
      );
    }

    final error = wasIntentional
        ? null
        : _errorNormalizer.classifyCloseCode(closeCode, closeReason);

    if (!_disconnectController.isClosed) {
      _disconnectController.add(
        TransportDisconnectEvent(
          wasIntentional: wasIntentional,
          code: closeCode,
          reason: closeReason,
          error: error,
        ),
      );
    }
  }

  @override
  Future<void> disconnect({int? code, String? reason}) async {
    _intentionalClose = true;
    final channel = _channel;
    _connected = false;
    await _cleanupChannel(code: code ?? 1000, reason: reason ?? 'normal');
    if (channel != null && !_disconnectController.isClosed) {
      _disconnectController.add(
        TransportDisconnectEvent(
          wasIntentional: true,
          code: code ?? 1000,
          reason: reason ?? 'normal',
        ),
      );
    }
  }

  @override
  Future<TransportSendResult> send(TransportEnvelope envelope) async {
    final channel = _channel;
    if (!_connected || channel == null) {
      throw const ConnectionException(
        code: 'ws_not_connected',
        message: 'Cannot send message: WebSocket is not connected.',
        transportName: 'websocket',
      );
    }
    try {
      final encoded = _codec.encode(envelope);
      channel.sink.add(encoded);
      return const TransportSendResult(acknowledged: false);
    } catch (error, stackTrace) {
      throw _errorNormalizer.normalizeError(error, stackTrace);
    }
  }

  @override
  Future<Duration?> sendPing({required Duration timeout}) async {
    final hb = config.heartbeatProtocol;
    if (hb == null) {
      throw const TransportCapabilityException(
        capability: 'supportsClientInitiatedPing',
        transportName: 'websocket',
        message:
            'Configure WebSocketTransportConfig.heartbeatProtocol to enable '
            'application-level ping/pong latency probes.',
      );
    }
    final channel = _channel;
    if (!_connected || channel == null) {
      throw const ConnectionException(
        code: 'ws_not_connected',
        message: 'Cannot send ping: WebSocket is not connected.',
        transportName: 'websocket',
      );
    }

    final completer = Completer<Duration>();
    _pendingPong = completer;
    final now = DateTime.now().toUtc();
    _lastPingSentAt = now;

    final envelope = TransportEnvelope(
      event: hb.pingEvent,
      payload: <String, Object?>{
        hb.timestampField: now.millisecondsSinceEpoch,
      },
      timestamp: now,
    );

    if (!_heartbeatController.isClosed) {
      _heartbeatController.add(
        TransportHeartbeatEvent(
          source: HeartbeatSource.applicationLevel,
          timestamp: now,
          isPing: true,
        ),
      );
    }

    channel.sink.add(_codec.encode(envelope));

    try {
      return await completer.future.timeout(timeout);
    } on TimeoutException {
      if (identical(_pendingPong, completer)) {
        _pendingPong = null;
      }
      throw const ConnectionException(
        category: RealtimeErrorCategory.timeout,
        code: 'ws_ping_timeout',
        message: 'Application heartbeat pong timed out.',
        transportName: 'websocket',
      );
    }
  }

  Future<void> _cleanupChannel({int? code, String? reason}) async {
    final sub = _streamSub;
    _streamSub = null;
    await sub?.cancel();

    final channel = _channel;
    _channel = null;
    if (channel != null) {
      try {
        await channel.sink.close(code, reason);
      } catch (_) {
        // Ignore close errors during teardown.
      }
    }

    final pending = _pendingPong;
    _pendingPong = null;
    if (pending != null && !pending.isCompleted) {
      pending.completeError(
        const ConnectionException(
          category: RealtimeErrorCategory.cancelled,
          code: 'ws_ping_cancelled',
          message: 'Ping cancelled during disconnect.',
          transportName: 'websocket',
        ),
      );
    }
  }

  @override
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    _intentionalClose = true;
    _connected = false;
    await _cleanupChannel(code: 1000, reason: 'disposed');
    await _incomingController.close();
    await _disconnectController.close();
    await _errorController.close();
    await _heartbeatController.close();
  }
}
