import 'package:web_socket_channel/web_socket_channel.dart';

/// Platform capability metadata for WebSocket connections.
const bool platformSupportsCustomHandshakeHeaders = false;

/// Whether the current platform supports RFC 6455 native `pingInterval`.
const bool platformSupportsNativeKeepalive = false;

/// Connects a [WebSocketChannel] using default cross-platform APIs.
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
