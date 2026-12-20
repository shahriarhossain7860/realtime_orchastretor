import 'package:meta/meta.dart';

/// Configuration specific to `SocketIoTransport`.
@immutable
final class SocketIoTransportConfig {
  /// Creates a [SocketIoTransportConfig].
  const SocketIoTransportConfig({
    this.path = '/socket.io/',
    this.namespace,
    this.transports = const <String>['websocket'],
    this.extraOptions = const <String, Object?>{},
    this.forceNew = true,
    this.ackErrorDetector,
    this.supportsCustomHandshakeHeaders = true,
  });

  /// Custom Engine.IO/Socket.IO handshake path.
  final String path;

  /// Optional Socket.IO namespace (e.g., `'/chat'`).
  final String? namespace;

  /// Allowed Engine.IO transports (defaults to `['websocket']` for mobile/desktop
  /// stability; pass `['polling', 'websocket']` to enable HTTP long-polling).
  final List<String> transports;

  /// Additional Socket.IO client options passed straight to `OptionBuilder`.
  final Map<String, Object?> extraOptions;

  /// Whether to create a fresh Manager per client instance so multiple
  /// `RealtimeClient` instances remain completely isolated.
  final bool forceNew;

  /// Optional predicate identifying server error payloads returned inside a
  /// Socket.IO acknowledgement callback (e.g. `{'error': 'unauthorized'}`).
  final bool Function(Object? ackPayload)? ackErrorDetector;

  /// Set `false` when running on Flutter Web where browser APIs block custom
  /// handshake headers on WebSocket upgrades.
  final bool supportsCustomHandshakeHeaders;
}
