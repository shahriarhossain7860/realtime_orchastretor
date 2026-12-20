import 'dart:async';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';

/// Normalizes Engine.IO / Socket.IO errors and disconnect reasons into
/// [RealtimeError] instances.
final class SocketIoErrorNormalizer implements TransportErrorNormalizer {
  /// Creates a [SocketIoErrorNormalizer].
  const SocketIoErrorNormalizer();

  @override
  RealtimeError normalizeError(Object error, [StackTrace? stackTrace]) {
    if (error is RealtimeError) {
      return error.transportName == null
          ? error.copyWith(transportName: 'socket_io')
          : error;
    }

    if (error is TimeoutException) {
      return ConnectionException(
        category: RealtimeErrorCategory.timeout,
        code: 'socket_io_timeout',
        message: error.message ?? 'Socket.IO operation timed out.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'socket_io',
      );
    }

    final rawMessage = _extractMessage(error);
    final lower = rawMessage.toLowerCase();

    if (lower.contains('unauthorized') ||
        lower.contains('jwt expired') ||
        lower.contains('invalid token') ||
        lower.contains('authentication') ||
        lower.contains('auth failed') ||
        lower.contains('401')) {
      return AuthenticationException(
        code: 'socket_io_auth_error',
        message: 'Socket.IO authentication failed.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'socket_io',
      );
    }

    if (lower.contains('forbidden') ||
        lower.contains('not authorized') ||
        lower.contains('permission denied') ||
        lower.contains('403')) {
      return AuthorizationException(
        code: 'socket_io_forbidden',
        message: 'Socket.IO authorization failed.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'socket_io',
      );
    }

    if (lower.contains('invalid namespace') ||
        lower.contains('invalid uri') ||
        lower.contains('bad namespace')) {
      return ConfigurationException(
        code: 'socket_io_config_error',
        message: 'Socket.IO configuration error: $rawMessage',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'socket_io',
      );
    }

    if (lower.contains('timeout') || lower.contains('timed out')) {
      return ConnectionException(
        category: RealtimeErrorCategory.timeout,
        code: 'socket_io_timeout',
        message: rawMessage,
        cause: error,
        stackTrace: stackTrace,
        transportName: 'socket_io',
      );
    }

    return ConnectionException(
      category: RealtimeErrorCategory.temporary,
      code: 'socket_io_error',
      message: rawMessage,
      cause: error,
      stackTrace: stackTrace,
      transportName: 'socket_io',
    );
  }

  /// Classifies Socket.IO disconnect reason strings.
  ///
  /// `'io client disconnect'` is intentional; all other reasons (`'io server
  /// disconnect'`, `'transport close'`, `'transport error'`, `'ping timeout'`)
  /// are treated as unexpected interruptions eligible for recovery.
  ({bool wasIntentional, RealtimeError? error}) classifyDisconnectReason(
    String? reason,
  ) {
    if (reason == 'io client disconnect') {
      return (wasIntentional: true, error: null);
    }
    if (reason == 'ping timeout') {
      return (
        wasIntentional: false,
        error: const ConnectionException(
          category: RealtimeErrorCategory.timeout,
          code: 'socket_io_ping_timeout',
          message: 'Engine.IO ping timeout triggered disconnect.',
          transportName: 'socket_io',
        ),
      );
    }
    if (reason == 'io server disconnect') {
      return (
        wasIntentional: false,
        error: const ConnectionException(
          category: RealtimeErrorCategory.temporary,
          code: 'socket_io_server_disconnect',
          message: 'Server forcibly disconnected the Socket.IO session.',
          transportName: 'socket_io',
        ),
      );
    }
    return (
      wasIntentional: false,
      error: ConnectionException(
        category: RealtimeErrorCategory.temporary,
        code: 'socket_io_disconnect',
        message: reason ?? 'Socket.IO disconnected unexpectedly.',
        transportName: 'socket_io',
      ),
    );
  }

  String _extractMessage(Object error) {
    if (error is Map<Object?, Object?>) {
      final msg = error['message'];
      if (msg != null) {
        return msg.toString();
      }
    }
    return error.toString();
  }
}
