import 'package:socket_io_client/socket_io_client.dart' as io;

/// Minimal typed adapter over `socket_io_client`'s [io.Socket], enabling
/// deterministic unit/contract testing without bypassing real Socket.IO
/// semantics in production.
abstract interface class SocketIoSocketAdapter {
  /// Whether the socket currently considers itself connected.
  bool get connected;

  /// Connects the socket (auto-connect MUST be disabled).
  void connect();

  /// Disconnects the socket intentionally.
  void disconnect();

  /// Disposes the underlying socket and listeners.
  void dispose();

  /// Emits an event without waiting for an acknowledgement.
  void emit(String event, Object? data);

  /// Emits an event with a native Socket.IO acknowledgement callback.
  void emitWithAck(
    String event,
    Object? data, {
    required void Function(Object? response) ack,
  });

  /// Registers lifecycle and Engine.IO handlers.
  void onConnect(void Function() handler);
  void onDisconnect(void Function(String? reason) handler);
  void onConnectError(void Function(Object? error) handler);
  void onError(void Function(Object? error) handler);
  void onAny(void Function(String event, Object? data) handler);
  void onEnginePing(void Function() handler);
  void onEnginePong(void Function(Object? latency) handler);
}

/// Factory creating a configured [SocketIoSocketAdapter] with native
/// auto-reconnection explicitly disabled.
typedef SocketIoClientFactory = SocketIoSocketAdapter Function(
  Uri uri,
  Map<String, Object?> options,
);

/// Default production adapter backed by `package:socket_io_client`.
final class DefaultSocketIoSocketAdapter implements SocketIoSocketAdapter {
  /// Creates a [DefaultSocketIoSocketAdapter] around [socket].
  DefaultSocketIoSocketAdapter(this._socket);

  /// Builds a production Socket.IO client with `autoConnect: false` and
  /// `reconnection: false` strictly enforced so reconnection is coordinated
  /// exclusively by `realtime_orchestrator`.
  factory DefaultSocketIoSocketAdapter.create(
    Uri uri,
    Map<String, Object?> options,
  ) {
    final effectiveOptions = <String, Object?>{
      ...options,
      'autoConnect': false,
      'reconnection': false,
    };
    final socket = io.io(uri.toString(), effectiveOptions);
    return DefaultSocketIoSocketAdapter(socket);
  }

  final io.Socket _socket;

  @override
  bool get connected => _socket.connected;

  @override
  void connect() => _socket.connect();

  @override
  void disconnect() => _socket.disconnect();

  @override
  void dispose() {
    _socket
      ..clearListeners()
      ..dispose();
  }

  @override
  void emit(String event, Object? data) {
    if (data == null) {
      _socket.emit(event);
    } else {
      _socket.emit(event, data);
    }
  }

  @override
  void emitWithAck(
    String event,
    Object? data, {
    required void Function(Object? response) ack,
  }) {
    _socket.emitWithAck(event, data, ack: ack);
  }

  @override
  void onConnect(void Function() handler) {
    _socket.onConnect((_) => handler());
  }

  @override
  void onDisconnect(void Function(String? reason) handler) {
    _socket.onDisconnect((reason) => handler(reason?.toString()));
  }

  @override
  void onConnectError(void Function(Object? error) handler) {
    _socket.onConnectError(handler);
  }

  @override
  void onError(void Function(Object? error) handler) {
    _socket.onError(handler);
  }

  @override
  void onAny(void Function(String event, Object? data) handler) {
    _socket.onAny((event, [data]) => handler(event, data));
  }

  @override
  void onEnginePing(void Function() handler) {
    _socket.io.on('ping', (_) => handler());
  }

  @override
  void onEnginePong(void Function(Object? latency) handler) {
    _socket.io.on('pong', handler);
  }
}
