import 'package:meta/meta.dart';

/// Normalized failure categories across all transport adapters and modules.
enum RealtimeErrorCategory {
  /// Transient network or server interruption eligible for automatic recovery.
  temporary,

  /// Authentication failure (missing, expired, or invalid credentials).
  authentication,

  /// Authenticated identity lacks permission for the requested resource/action.
  authorization,

  /// Permanent client or adapter configuration mistake; must not auto-retry.
  configuration,

  /// Malformed packet, framing error, or unsupported protocol interaction.
  protocol,

  /// Operation exceeded its configured timeout.
  timeout,

  /// Operation was explicitly cancelled by the caller or disposal flow.
  cancelled,

  /// Delivery queue rejected or dropped a message due to policy/capacity/TTL.
  delivery,

  /// Client or subsystem attempted an operation in an invalid lifecycle state.
  invalidState,

  /// Client or subsystem has already been disposed.
  disposed,

  /// Payload failed validation or exceeded configured size limits.
  validation,

  /// Requested capability is not supported by the active transport adapter.
  unsupportedCapability,

  /// Unclassified error.
  unknown,
}

/// Normalized, structured error emitted across `realtime_orchestrator`.
@immutable
class RealtimeError implements Exception {
  /// Creates a [RealtimeError].
  const RealtimeError({
    required this.category,
    required this.message,
    this.code,
    this.isRetryable,
    this.cause,
    this.stackTrace,
    this.transportName,
    this.details = const <String, Object?>{},
  });

  /// Normalized category of this error.
  final RealtimeErrorCategory category;

  /// Human-readable description safe for logs (must never contain secrets).
  final String message;

  /// Optional protocol, server, or application error code.
  final String? code;

  /// Explicit override indicating whether automatic retry is allowed.
  ///
  /// When `null`, defaults to `category == RealtimeErrorCategory.temporary ||
  /// category == RealtimeErrorCategory.timeout`.
  final bool? isRetryable;

  /// Underlying error object, if any.
  final Object? cause;

  /// Underlying stack trace, if any.
  final StackTrace? stackTrace;

  /// Name of the transport adapter where this error originated, if applicable.
  final String? transportName;

  /// Non-sensitive diagnostic details.
  final Map<String, Object?> details;

  /// Whether this error is considered retryable by default orchestration policy.
  bool get retryable =>
      isRetryable ??
      (category == RealtimeErrorCategory.temporary ||
          category == RealtimeErrorCategory.timeout);

  /// Creates a copy with selectively updated fields.
  RealtimeError copyWith({
    RealtimeErrorCategory? category,
    String? message,
    String? code,
    bool? isRetryable,
    Object? cause,
    StackTrace? stackTrace,
    String? transportName,
    Map<String, Object?>? details,
  }) =>
      RealtimeError(
        category: category ?? this.category,
        message: message ?? this.message,
        code: code ?? this.code,
        isRetryable: isRetryable ?? this.isRetryable,
        cause: cause ?? this.cause,
        stackTrace: stackTrace ?? this.stackTrace,
        transportName: transportName ?? this.transportName,
        details: details ?? this.details,
      );

  /// Normalizes an arbitrary thrown object into a [RealtimeError].
  static RealtimeError fromObject(
    Object error, {
    StackTrace? stackTrace,
    RealtimeErrorCategory fallbackCategory = RealtimeErrorCategory.unknown,
    String? transportName,
    String? contextMessage,
  }) {
    if (error is RealtimeError) {
      if (transportName != null && error.transportName == null) {
        return error.copyWith(transportName: transportName);
      }
      return error;
    }
    return RealtimeError(
      category: fallbackCategory,
      message: contextMessage ?? error.toString(),
      cause: error,
      stackTrace: stackTrace,
      transportName: transportName,
    );
  }

  @override
  String toString() {
    final buffer = StringBuffer('RealtimeError(${category.name}');
    if (code != null) {
      buffer.write(', code: $code');
    }
    if (transportName != null) {
      buffer.write(', transport: $transportName');
    }
    buffer.write('): $message');
    return buffer.toString();
  }
}

/// Error raised when a transport connection fails or times out.
final class ConnectionException extends RealtimeError {
  /// Creates a [ConnectionException].
  const ConnectionException({
    required super.message,
    super.category = RealtimeErrorCategory.temporary,
    super.code,
    super.isRetryable,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  });
}

/// Error raised for authentication failures (e.g., invalid or expired token).
final class AuthenticationException extends RealtimeError {
  /// Creates an [AuthenticationException].
  const AuthenticationException({
    required super.message,
    super.code,
    super.isRetryable = false,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  }) : super(category: RealtimeErrorCategory.authentication);
}

/// Error raised when an authenticated client lacks authorization.
final class AuthorizationException extends RealtimeError {
  /// Creates an [AuthorizationException].
  const AuthorizationException({
    required super.message,
    super.code,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  }) : super(
          category: RealtimeErrorCategory.authorization,
          isRetryable: false,
        );
}

/// Error raised for permanent client or transport configuration errors.
final class ConfigurationException extends RealtimeError {
  /// Creates a [ConfigurationException].
  const ConfigurationException({
    required super.message,
    super.code,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  }) : super(
          category: RealtimeErrorCategory.configuration,
          isRetryable: false,
        );
}

/// Error raised when a request-response lifecycle terminates unsuccessfully.
final class RequestException extends RealtimeError {
  /// Creates a [RequestException].
  const RequestException({
    required this.requestId,
    required super.category,
    required super.message,
    super.code,
    super.isRetryable,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  });

  /// Correlation ID of the affected request.
  final String requestId;
}

/// Error raised when message delivery fails, expires, overflows, or is rejected.
final class DeliveryException extends RealtimeError {
  /// Creates a [DeliveryException].
  const DeliveryException({
    required this.messageId,
    required super.message,
    super.category = RealtimeErrorCategory.delivery,
    super.code,
    super.isRetryable = false,
    super.cause,
    super.stackTrace,
    super.transportName,
    super.details,
  });

  /// Client-assigned ID of the affected message.
  final String messageId;
}

/// Error raised when an outgoing or incoming payload fails validation.
final class PayloadValidationException extends RealtimeError {
  /// Creates a [PayloadValidationException].
  const PayloadValidationException({
    required super.message,
    super.code,
    super.cause,
    super.stackTrace,
    super.details,
  }) : super(
          category: RealtimeErrorCategory.validation,
          isRetryable: false,
        );
}

/// Error raised when a requested feature is unsupported by the active transport.
final class TransportCapabilityException extends RealtimeError {
  /// Creates a [TransportCapabilityException].
  const TransportCapabilityException({
    required this.capability,
    required super.message,
    super.transportName,
  }) : super(
          category: RealtimeErrorCategory.unsupportedCapability,
          isRetryable: false,
        );

  /// Name of the missing transport capability.
  final String capability;
}

/// Error raised on an illegal connection state machine transition.
final class InvalidStateTransitionException extends RealtimeError {
  /// Creates an [InvalidStateTransitionException].
  const InvalidStateTransitionException({
    required this.fromState,
    required this.toState,
    required super.message,
  }) : super(
          category: RealtimeErrorCategory.invalidState,
          isRetryable: false,
        );

  /// State prior to the attempted transition.
  final String fromState;

  /// Rejected target state.
  final String toState;
}

/// Error raised when calling methods on a disposed client or subsystem.
final class DisposedException extends RealtimeError {
  /// Creates a [DisposedException].
  const DisposedException({
    super.message = 'Realtime resource has already been disposed.',
  }) : super(
          category: RealtimeErrorCategory.disposed,
          isRetryable: false,
        );
}
