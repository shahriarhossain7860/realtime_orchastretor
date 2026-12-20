import 'dart:async';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

/// Normalizes WebSocket exceptions and RFC 6455 close codes into [RealtimeError].
final class WebSocketErrorNormalizer implements TransportErrorNormalizer {
  /// Creates a [WebSocketErrorNormalizer].
  const WebSocketErrorNormalizer();

  @override
  RealtimeError normalizeError(Object error, [StackTrace? stackTrace]) {
    if (error is RealtimeError) {
      return error.transportName == null
          ? error.copyWith(transportName: 'websocket')
          : error;
    }

    if (error is TimeoutException) {
      return ConnectionException(
        category: RealtimeErrorCategory.timeout,
        code: 'ws_timeout',
        message: error.message ?? 'WebSocket operation timed out.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }

    if (error is WebSocketChannelException) {
      final inner = error.inner;
      final message = error.message ?? inner?.toString() ?? 'WebSocket error.';
      final lower = message.toLowerCase();

      if (lower.contains('401') || lower.contains('unauthorized')) {
        return AuthenticationException(
          code: 'ws_unauthorized',
          message: 'WebSocket handshake rejected (unauthorized).',
          cause: error,
          stackTrace: stackTrace,
          transportName: 'websocket',
        );
      }
      if (lower.contains('403') || lower.contains('forbidden')) {
        return AuthorizationException(
          code: 'ws_forbidden',
          message: 'WebSocket handshake rejected (forbidden).',
          cause: error,
          stackTrace: stackTrace,
          transportName: 'websocket',
        );
      }
      return ConnectionException(
        category: RealtimeErrorCategory.temporary,
        code: 'ws_channel_error',
        message: message,
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }

    if (error is FormatException) {
      return RealtimeError(
        category: RealtimeErrorCategory.protocol,
        code: 'ws_format_error',
        message: error.message,
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
        isRetryable: false,
      );
    }

    final text = error.toString().toLowerCase();
    if (text.contains('401') || text.contains('unauthorized')) {
      return AuthenticationException(
        code: 'ws_unauthorized',
        message: 'WebSocket authentication failed.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }
    if (text.contains('403') || text.contains('forbidden')) {
      return AuthorizationException(
        code: 'ws_forbidden',
        message: 'WebSocket authorization failed.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }
    if (text.contains('invalid argument') ||
        text.contains('unsupported scheme')) {
      return ConfigurationException(
        code: 'ws_invalid_uri',
        message: 'Invalid WebSocket endpoint configuration: $error',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }

    return ConnectionException(
      category: RealtimeErrorCategory.temporary,
      code: 'ws_error',
      message: error.toString(),
      cause: error,
      stackTrace: stackTrace,
      transportName: 'websocket',
    );
  }

  /// Classifies an RFC 6455 or application close code.
  RealtimeError? classifyCloseCode(int? code, String? reason) {
    if (code == null || code == 1000) {
      return null;
    }
    switch (code) {
      case 1001:
      case 1006:
      case 1011:
      case 1012:
      case 1013:
        return ConnectionException(
          category: RealtimeErrorCategory.temporary,
          code: 'ws_close_$code',
          message: reason ?? 'WebSocket closed with code $code.',
          transportName: 'websocket',
        );
      case 1002:
      case 1003:
      case 1007:
      case 1009:
        return RealtimeError(
          category: RealtimeErrorCategory.protocol,
          code: 'ws_close_$code',
          message: reason ?? 'WebSocket protocol error (code $code).',
          isRetryable: false,
          transportName: 'websocket',
        );
      case 1008:
        return AuthorizationException(
          code: 'ws_close_1008',
          message: reason ?? 'WebSocket closed due to policy violation.',
          transportName: 'websocket',
        );
      case 4001:
      case 4401:
        return AuthenticationException(
          code: 'ws_close_$code',
          message: reason ?? 'WebSocket closed due to authentication failure.',
          transportName: 'websocket',
        );
      case 4003:
      case 4403:
        return AuthorizationException(
          code: 'ws_close_$code',
          message: reason ?? 'WebSocket closed due to authorization failure.',
          transportName: 'websocket',
        );
      default:
        return ConnectionException(
          category: RealtimeErrorCategory.temporary,
          code: 'ws_close_$code',
          message: reason ?? 'WebSocket closed unexpectedly (code $code).',
          transportName: 'websocket',
        );
    }
  }
}
