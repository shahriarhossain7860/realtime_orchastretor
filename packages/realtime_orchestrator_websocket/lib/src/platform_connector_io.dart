import 'dart:io';

import 'package:web_socket_channel/io.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

/// IO platforms support custom HTTP handshake headers.
const bool platformSupportsCustomHandshakeHeaders = true;

/// `dart:io` `WebSocket` supports native RFC 6455 `pingInterval` keepalives.
const bool platformSupportsNativeKeepalive = true;

/// Connects an [IOWebSocketChannel] with custom headers and `pingInterval`.
Future<WebSocketChannel> connectPlatformWebSocket({
  required Uri uri,
  required Map<String, String> headers,
  required Duration timeout,
  Iterable<String>? protocols,
  Duration? pingInterval,
}) async {
  // Ownership is transferred to the returned IOWebSocketChannel.
  // ignore: close_sinks
  final socket = await WebSocket.connect(
    uri.toString(),
    protocols: protocols,
    headers: headers.isEmpty ? null : headers,
  ).timeout(timeout);
  if (pingInterval != null) {
    socket.pingInterval = pingInterval;
  }
  return IOWebSocketChannel(socket);
}
