import 'dart:async';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';

import 'socket_io_adapter.dart';
import 'socket_io_config.dart';
import 'socket_io_error_normalizer.dart';

/// Socket.IO transport adapter implementing [RealtimeTransport].
///
/// Architectural guarantees:
/// - Uses authentic Engine.IO / Socket.IO semantics (`socket_io_client`).
/// - Explicitly disables native Socket.IO automatic reconnection so retry
///   scheduling is owned exclusively by `realtime_orchestrator`.
/// - Uses native Socket.IO acknowledgements (`emitWithAck`) with timeout and
///   duplicate/late-ACK protection.
/// - Forwards Engine.IO `ping`/`pong` heartbeats distinctly from WebSocket
///   keepalive frames.
final class SocketIoTransport
    with RealtimeTransportDefaults
    implements RealtimeTransport {
  /// Creates a [SocketIoTransport].
  SocketIoTransport({
    this.config = const SocketIoTransportConfig(),
    SocketIoClientFactory? clientFactory,
    SocketIoErrorNormalizer? errorNormalizer,
  })  : _clientFactory = clientFactory ?? DefaultSocketIoSocketAdapter.create,
        _errorNormalizer = errorNormalizer ?? const SocketIoErrorNormalizer();

  /// Reserved Socket.IO lifecycle events never forwarded as application events.
  static const Set<String> _reservedEvents = <String>{
    'connect',
    'disconnect',
    'connect_error',
    'connect_timeout',
    'error',
    'reconnect',
    'reconnect_attempt',
    'reconnecting',
    'reconnect_error',
    'reconnect_failed',
  };

  /// Socket.IO configuration.
  final SocketIoTransportConfig config;

  final SocketIoClientFactory _clientFactory;
  final SocketIoErrorNormalizer _errorNormalizer;

  final StreamController<TransportEnvelope> _incomingController =
      StreamController<TransportEnvelope>.broadcast();
  final StreamController<TransportDisconnectEvent> _disconnectController =
      StreamController<TransportDisconnectEvent>.broadcast();
  final StreamController<RealtimeError> _errorController =
      StreamController<RealtimeError>.broadcast();
  final StreamController<TransportHeartbeatEvent> _heartbeatController =
      StreamController<TransportHeartbeatEvent>.broadcast();

  SocketIoSocketAdapter? _socket;
  Completer<void>? _connectCompleter;
  bool _connected = false;
  bool _intentionalDisconnect = false;
  bool _disconnectEmitted = false;
  bool _disposed = false;

  @override
  String get name => 'socket_io';

  @override
  TransportCapabilities get capabilities => TransportCapabilities(
        protocolName: 'socket_io',
        supportsNativeAck: true,
        supportsApplicationCorrelation: false,
        supportsCustomHandshakeHeaders: config.supportsCustomHandshakeHeaders,
        supportsAuthPayload: true,
        supportsServerRooms: true,
        supportsBinaryPayloads: true,
        supportsProtocolDisconnectCodes: false,
        supportsClientInitiatedPing: false,
        heartbeatMode: HeartbeatMode.nativeWithLatency,
        managesOwnReconnection: false,
        supportsNamespaces: true,
      );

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

  Uri _buildUri(Uri endpoint) {
    final ns = config.namespace;
    if (ns == null || ns.isEmpty || ns == '/') {
      return endpoint;
    }
    final normalized = ns.startsWith('/') ? ns : '/$ns';
    return endpoint.replace(path: normalized);
  }

  @override
  Future<void> connect(TransportConnectionRequest request) async {
    if (_disposed) {
      throw const DisposedException(
        message: 'SocketIoTransport has already been disposed.',
      );
    }

    final scheme = request.endpoint.scheme.toLowerCase();
    if (scheme != 'http' &&
        scheme != 'https' &&
        scheme != 'ws' &&
        scheme != 'wss') {
      throw ConfigurationException(
        code: 'invalid_socket_io_scheme',
        transportName: name,
        message: 'SocketIoTransport requires an http/https/ws/wss URI, got '
            '"${request.endpoint.scheme}".',
      );
    }

    _disposeSocket();
    _intentionalDisconnect = false;
    _disconnectEmitted = false;

    final query = request.effectiveQueryParameters;
    final headers = <String, String>{
      ...request.effectiveHeaders,
      if (request.credentials != null)
        ...request.credentials!.buildHeaders(includeBearerHeader: true),
    };
    final auth =
        request.credentials?.buildAuthPayload() ?? const <String, Object?>{};

    final options = <String, Object?>{
      ...config.extraOptions,
      'transports': config.transports,
      'path': config.path,
      'autoConnect': false,
      // Critical: always disable native reconnection so the orchestration
      // ReconnectionEngine never competes with Socket.IO retries.
      'reconnection': false,
      'forceNew': config.forceNew,
      if (query.isNotEmpty) 'query': query,
      if (headers.isNotEmpty) 'extraHeaders': headers,
      if (auth.isNotEmpty) 'auth': auth,
    };

    final uri = _buildUri(request.endpoint);
    final socket = _clientFactory(uri, options);
    _socket = socket;

    final completer = Completer<void>();
    _connectCompleter = completer;

    socket
      ..onConnect(() {
        if (!identical(_socket, socket)) {
          return;
        }
        _connected = true;
        if (!completer.isCompleted) {
          completer.complete();
        }
      })
      ..onConnectError((error) {
        if (!identical(_socket, socket)) {
          return;
        }
        final normalized = _errorNormalizer.normalizeError(
          error ?? 'Socket.IO connection error.',
        );
        if (!completer.isCompleted) {
          completer.completeError(normalized);
        } else if (!_errorController.isClosed) {
          _errorController.add(normalized);
        }
      })
      ..onError((error) {
        if (!identical(_socket, socket)) {
          return;
        }
        final normalized = _errorNormalizer.normalizeError(
          error ?? 'Socket.IO runtime error.',
        );
        if (!_errorController.isClosed) {
          _errorController.add(normalized);
        }
      })
      ..onDisconnect((reason) {
        if (!identical(_socket, socket)) {
          return;
        }
        _connected = false;
        final classified = _errorNormalizer.classifyDisconnectReason(reason);
        final wasIntentional =
            _intentionalDisconnect || classified.wasIntentional;
        if (!completer.isCompleted && !wasIntentional) {
          completer.completeError(
            classified.error ??
                const ConnectionException(
                  code: 'socket_io_disconnected_during_connect',
                  message: 'Socket.IO disconnected during handshake.',
                  transportName: 'socket_io',
                ),
          );
        }
        if (!_disconnectEmitted && !_disconnectController.isClosed) {
          _disconnectEmitted = true;
          _disconnectController.add(
            TransportDisconnectEvent(
              wasIntentional: wasIntentional,
              reason: reason,
              error: wasIntentional ? null : classified.error,
            ),
          );
        }
      })
      ..onAny((event, data) {
        if (!identical(_socket, socket) || _reservedEvents.contains(event)) {
          return;
        }
        if (!_incomingController.isClosed) {
          _incomingController.add(
            TransportEnvelope(
              event: event,
              payload: data,
              timestamp: DateTime.now().toUtc(),
            ),
          );
        }
      })
      ..onEnginePing(() {
        if (!identical(_socket, socket)) {
          return;
        }
        if (!_heartbeatController.isClosed) {
          _heartbeatController.add(
            TransportHeartbeatEvent(
              source: HeartbeatSource.socketIoEngine,
              timestamp: DateTime.now().toUtc(),
              isPing: true,
            ),
          );
        }
      })
      ..onEnginePong((rawLatency) {
        if (!identical(_socket, socket)) {
          return;
        }
        final latency = rawLatency is num
            ? Duration(milliseconds: rawLatency.round())
            : null;
        if (!_heartbeatController.isClosed) {
          _heartbeatController.add(
            TransportHeartbeatEvent(
              source: HeartbeatSource.socketIoEngine,
              timestamp: DateTime.now().toUtc(),
              latency: latency,
              isPing: false,
            ),
          );
        }
      });

    socket.connect();

    try {
      await completer.future.timeout(
        request.timeout,
        onTimeout: () => throw ConnectionException(
          category: RealtimeErrorCategory.timeout,
          code: 'socket_io_connect_timeout',
          message: 'Socket.IO connection timed out after '
              '${request.timeout.inMilliseconds}ms.',
          transportName: name,
        ),
      );
    } catch (_) {
      _connected = false;
      _disposeSocket();
      rethrow;
    } finally {
      if (identical(_connectCompleter, completer)) {
        _connectCompleter = null;
      }
    }
  }

  @override
  Future<void> disconnect({int? code, String? reason}) async {
    _intentionalDisconnect = true;
    final socket = _socket;
    final wasConnected = _connected;
    _connected = false;
    final pendingConnect = _connectCompleter;
    _connectCompleter = null;
    if (pendingConnect != null && !pendingConnect.isCompleted) {
      pendingConnect.completeError(
        const ConnectionException(
          category: RealtimeErrorCategory.cancelled,
          code: 'socket_io_connect_cancelled',
          message: 'Socket.IO connect cancelled by disconnect.',
          isRetryable: false,
          transportName: 'socket_io',
        ),
      );
    }
    if (socket != null) {
      socket.disconnect();
      if (wasConnected &&
          !_disconnectEmitted &&
          !_disconnectController.isClosed) {
        _disconnectEmitted = true;
        _disconnectController.add(
          TransportDisconnectEvent(
            wasIntentional: true,
            code: code,
            reason: reason ?? 'io client disconnect',
          ),
        );
      }
    }
  }

  @override
  Future<TransportSendResult> send(TransportEnvelope envelope) async {
    final socket = _socket;
    if (!_connected || socket == null) {
      throw const ConnectionException(
        code: 'socket_io_not_connected',
        message: 'Cannot emit event: Socket.IO is not connected.',
        transportName: 'socket_io',
      );
    }
    try {
      socket.emit(envelope.event, _buildOutgoingPayload(envelope));
      return const TransportSendResult(acknowledged: false);
    } catch (error, stackTrace) {
      throw _errorNormalizer.normalizeError(error, stackTrace);
    }
  }

  @override
  Future<TransportAckResult> sendRequestWithAck(
    TransportEnvelope envelope, {
    required Duration timeout,
  }) async {
    final socket = _socket;
    if (!_connected || socket == null) {
      throw const ConnectionException(
        code: 'socket_io_not_connected',
        message: 'Cannot emit ACK request: Socket.IO is not connected.',
        transportName: 'socket_io',
      );
    }

    final completer = Completer<TransportAckResult>();
    final timer = Timer(timeout, () {
      if (!completer.isCompleted) {
        completer.completeError(
          ConnectionException(
            category: RealtimeErrorCategory.timeout,
            code: 'socket_io_ack_timeout',
            message:
                'Socket.IO acknowledgement for "${envelope.event}" timed out '
                'after ${timeout.inMilliseconds}ms.',
            transportName: name,
          ),
        );
      }
    });

    try {
      socket.emitWithAck(
        envelope.event,
        _buildOutgoingPayload(envelope),
        ack: (response) {
          timer.cancel();
          if (completer.isCompleted) {
            return; // Ignore late/duplicate Socket.IO ACK callbacks safely.
          }
          final isError = config.ackErrorDetector?.call(response) ?? false;
          if (isError) {
            completer.complete(
              TransportAckResult(
                payload: response,
                isError: true,
                error: _errorNormalizer.normalizeError(
                  response ?? 'Socket.IO ACK error.',
                ),
              ),
            );
          } else {
            completer.complete(TransportAckResult(payload: response));
          }
        },
      );
      return await completer.future;
    } catch (error, stackTrace) {
      timer.cancel();
      throw _errorNormalizer.normalizeError(error, stackTrace);
    }
  }

  Object? _buildOutgoingPayload(TransportEnvelope envelope) {
    final payload = envelope.payload;
    if (envelope.idempotencyKey == null &&
        envelope.correlationId == null &&
        envelope.channel == null) {
      return payload;
    }
    if (payload is Map<Object?, Object?>) {
      return <String, Object?>{
        for (final entry in payload.entries) entry.key.toString(): entry.value,
        if (envelope.idempotencyKey != null)
          'idempotencyKey': envelope.idempotencyKey,
      };
    }
    return payload;
  }

  void _disposeSocket() {
    final socket = _socket;
    _socket = null;
    socket?.dispose();
  }

  @override
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    _intentionalDisconnect = true;
    _connected = false;
    final pendingConnect = _connectCompleter;
    _connectCompleter = null;
    if (pendingConnect != null && !pendingConnect.isCompleted) {
      pendingConnect.completeError(const DisposedException());
    }
    _disposeSocket();
    await _incomingController.close();
    await _disconnectController.close();
    await _errorController.close();
    await _heartbeatController.close();
  }
}
