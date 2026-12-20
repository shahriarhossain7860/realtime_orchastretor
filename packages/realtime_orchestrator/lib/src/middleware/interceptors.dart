import 'dart:async';

import '../core/errors.dart';
import '../core/models.dart';

/// Intercepts outgoing request envelopes before dispatch.
abstract interface class RequestInterceptor {
  /// Returns the transformed [envelope].
  FutureOr<TransportEnvelope> onRequest(TransportEnvelope envelope);
}

/// Intercepts incoming response envelopes before completing pending requests.
abstract interface class ResponseInterceptor {
  /// Returns the transformed [envelope] or throws a normalized error.
  FutureOr<TransportEnvelope> onResponse(TransportEnvelope envelope);

  /// Optional error hook invoked when a request terminates with [error].
  FutureOr<RealtimeError> onError(
    TransportEnvelope? envelope,
    RealtimeError error,
  ) =>
      error;
}

/// Convenience function-based [RequestInterceptor].
final class FunctionalRequestInterceptor implements RequestInterceptor {
  /// Creates a [FunctionalRequestInterceptor].
  const FunctionalRequestInterceptor(this._handler);

  final FutureOr<TransportEnvelope> Function(TransportEnvelope envelope)
      _handler;

  @override
  FutureOr<TransportEnvelope> onRequest(TransportEnvelope envelope) =>
      _handler(envelope);
}

/// Convenience function-based [ResponseInterceptor].
final class FunctionalResponseInterceptor implements ResponseInterceptor {
  /// Creates a [FunctionalResponseInterceptor].
  const FunctionalResponseInterceptor({
    FutureOr<TransportEnvelope> Function(TransportEnvelope envelope)?
        onResponse,
    FutureOr<RealtimeError> Function(
      TransportEnvelope? envelope,
      RealtimeError error,
    )? onError,
  })  : _onResponse = onResponse,
        _onError = onError;

  final FutureOr<TransportEnvelope> Function(TransportEnvelope envelope)?
      _onResponse;
  final FutureOr<RealtimeError> Function(
    TransportEnvelope? envelope,
    RealtimeError error,
  )? _onError;

  @override
  FutureOr<TransportEnvelope> onResponse(TransportEnvelope envelope) =>
      _onResponse != null ? _onResponse(envelope) : envelope;

  @override
  FutureOr<RealtimeError> onError(
    TransportEnvelope? envelope,
    RealtimeError error,
  ) =>
      _onError != null ? _onError(envelope, error) : error;
}

/// Ordered registry for [RequestInterceptor] and [ResponseInterceptor].
final class InterceptorChain {
  /// Creates an [InterceptorChain].
  InterceptorChain();

  final List<RequestInterceptor> _requestInterceptors = <RequestInterceptor>[];
  final List<ResponseInterceptor> _responseInterceptors =
      <ResponseInterceptor>[];

  /// Registers a [RequestInterceptor].
  void addRequestInterceptor(RequestInterceptor interceptor) =>
      _requestInterceptors.add(interceptor);

  /// Removes a [RequestInterceptor].
  bool removeRequestInterceptor(RequestInterceptor interceptor) =>
      _requestInterceptors.remove(interceptor);

  /// Registers a [ResponseInterceptor].
  void addResponseInterceptor(ResponseInterceptor interceptor) =>
      _responseInterceptors.add(interceptor);

  /// Removes a [ResponseInterceptor].
  bool removeResponseInterceptor(ResponseInterceptor interceptor) =>
      _responseInterceptors.remove(interceptor);

  /// Runs all registered request interceptors sequentially.
  Future<TransportEnvelope> runRequest(TransportEnvelope envelope) async {
    var current = envelope;
    for (final interceptor
        in List<RequestInterceptor>.of(_requestInterceptors)) {
      current = await interceptor.onRequest(current);
    }
    return current;
  }

  /// Runs all registered response interceptors sequentially.
  Future<TransportEnvelope> runResponse(TransportEnvelope envelope) async {
    var current = envelope;
    for (final interceptor
        in List<ResponseInterceptor>.of(_responseInterceptors)) {
      current = await interceptor.onResponse(current);
    }
    return current;
  }

  /// Runs error hooks across all registered response interceptors.
  Future<RealtimeError> runError(
    TransportEnvelope? envelope,
    RealtimeError error,
  ) async {
    var current = error;
    for (final interceptor
        in List<ResponseInterceptor>.of(_responseInterceptors)) {
      current = await interceptor.onError(envelope, current);
    }
    return current;
  }
}
