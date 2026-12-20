import 'package:web_socket_channel/web_socket_channel.dart';

/// Browser WebSocket APIs do not permit custom HTTP handshake headers.
const bool platformSupportsCustomHandshakeHeaders = false;

/// Browser WebSocket APIs manage keepalives internally and do not expose
/// custom `pingInterval` controls or pong RTT callbacks.
const bool platformSupportsNativeKeepalive = false;

/// Connects a browser [WebSocketChannel] using query parameters / subprotocols.
Future<WebSocketChannel> connectPlatformWebSocket({
  required Uri uri,
  required Map<String, String> headers,
  required Duration timeout,
  Iterable<String>? protocols,
  Duration? pingInterval,
}) async {
  final channel = WebSocketChannel.connect(uri, protocols: protocols);
  await channel.ready.timeout(timeout);
  return channel;
}
