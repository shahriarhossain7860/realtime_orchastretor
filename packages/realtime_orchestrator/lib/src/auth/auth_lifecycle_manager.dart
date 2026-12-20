import 'dart:async';

import '../core/clock.dart';
import '../core/errors.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import 'auth_provider.dart';

/// Coordinates credential retrieval, proactive expiry refresh, deduplicated
/// concurrent token refreshes, manual credential updates, and failure
/// classification without ever logging secret material.
final class AuthLifecycleManager {
  /// Creates an [AuthLifecycleManager].
  AuthLifecycleManager({
    required this.clock,
    required this.diagnostics,
    AuthProvider? provider,
    this.expirySkew = const Duration(seconds: 30),
  }) : _provider = provider;

  /// Clock used for expiry checks.
  final RealtimeClock clock;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  /// Proactive refresh window prior to `expiresAt`.
  final Duration expirySkew;

  AuthProvider? _provider;
  AuthCredentials? _cachedCredentials;
  Future<AuthCredentials?>? _inFlightRefresh;
  int _refreshCount = 0;

  /// Whether an [AuthProvider] or credentials are configured.
  bool get hasAuth => _provider != null || _cachedCredentials != null;

  /// Number of successful refresh operations performed.
  int get refreshCount => _refreshCount;

  /// Returns whether cached credentials are present and not expired.
  bool get hasValidCachedCredentials {
    final creds = _cachedCredentials;
    if (creds == null) {
      return false;
    }
    return !creds.isExpiredAt(clock.now(), skew: expirySkew);
  }

  /// Replaces the active [AuthProvider] at runtime.
  void setProvider(AuthProvider? provider) {
    _provider = provider;
    _cachedCredentials = null;
  }

  /// Updates cached credentials directly (e.g., after external login flow).
  void updateCredentials(AuthCredentials? credentials) {
    _cachedCredentials = credentials;
    diagnostics.recordEvent(
      DiagnosticEventType.authCredentialsFetched,
      component: 'auth',
      message: credentials == null
          ? 'Authentication credentials cleared.'
          : 'Authentication credentials updated.',
      attributes: <String, Object?>{
        'hasCredentials': credentials != null,
        if (credentials?.expiresAt != null)
          'expiresAt': credentials!.expiresAt!.toIso8601String(),
      },
    );
  }

  /// Fetches credentials before connecting, refreshing proactively if expired.
  Future<AuthCredentials?> prepareCredentials({
    bool isReconnect = false,
  }) async {
    final provider = _provider;
    if (provider == null) {
      return _cachedCredentials;
    }

    try {
      final creds = await provider.getCredentials();
      if (creds != null) {
        _cachedCredentials = creds;
        diagnostics.recordEvent(
          DiagnosticEventType.authCredentialsFetched,
          level: DiagnosticLevel.debug,
          component: 'auth',
          message: 'Retrieved authentication credentials.',
          attributes: <String, Object?>{
            'isReconnect': isReconnect,
            'expired': creds.isExpiredAt(clock.now(), skew: expirySkew),
          },
        );

        if (creds.isExpiredAt(clock.now(), skew: expirySkew)) {
          return await refresh(
            isReconnect
                ? AuthRefreshReason.reconnecting
                : AuthRefreshReason.expired,
          );
        }
      }
      return _cachedCredentials;
    } on AuthenticationException {
      rethrow;
    } on AuthorizationException {
      rethrow;
    } catch (error, stackTrace) {
      final normalized = classifyAuthError(error, stackTrace);
      diagnostics.recordError(
        normalized,
        component: 'auth',
        type: DiagnosticEventType.authFailed,
      );
      throw normalized;
    }
  }

  /// Performs a deduplicated credential refresh across concurrent callers.
  Future<AuthCredentials?> refresh(AuthRefreshReason reason) {
    final provider = _provider;
    if (provider == null) {
      return Future<AuthCredentials?>.value(_cachedCredentials);
    }

    final existing = _inFlightRefresh;
    if (existing != null) {
      return existing;
    }

    final completer = Completer<AuthCredentials?>();
    final future = completer.future;
    _inFlightRefresh = future;

    () async {
      try {
        final refreshed = await provider.refreshCredentials(reason);
        if (refreshed == null) {
          final authError = AuthenticationException(
            code: AuthFailureCategory.refreshFailed.name,
            message:
                'Authentication provider returned no credentials during refresh.',
            isRetryable: false,
            details: <String, Object?>{'reason': reason.name},
          );
          diagnostics.recordError(
            authError,
            component: 'auth',
            type: DiagnosticEventType.authFailed,
          );
          completer.completeError(authError);
          return;
        }
        _cachedCredentials = refreshed;
        _refreshCount += 1;
        diagnostics.recordEvent(
          DiagnosticEventType.authRefreshed,
          component: 'auth',
          message: 'Authentication credentials refreshed (${reason.name}).',
          attributes: <String, Object?>{
            'reason': reason.name,
            'refreshCount': _refreshCount,
          },
        );
        completer.complete(refreshed);
      } catch (error, stackTrace) {
        final normalized = classifyAuthError(
          error,
          stackTrace,
          fallbackCategory: AuthFailureCategory.refreshFailed,
        );
        diagnostics.recordError(
          normalized,
          component: 'auth',
          type: DiagnosticEventType.authFailed,
        );
        completer.completeError(normalized, stackTrace);
      } finally {
        if (identical(_inFlightRefresh, future)) {
          _inFlightRefresh = null;
        }
      }
    }();

    return future;
  }

  /// Notifies the provider of an unauthorized event and classifies the error.
  Future<void> handleUnauthorized(
    RealtimeError error, {
    AuthFailureCategory category = AuthFailureCategory.tokenExpired,
  }) async {
    diagnostics.recordEvent(
      DiagnosticEventType.authUnauthorized,
      level: DiagnosticLevel.warning,
      component: 'auth',
      message: 'Unauthorized response received (${category.name}).',
      attributes: <String, Object?>{
        'authCategory': category.name,
        if (error.code != null) 'code': error.code,
      },
      error: error,
    );
    final provider = _provider;
    if (provider != null) {
      await provider.onUnauthorized(category, message: error.message);
    }
  }

  /// Classifies an error thrown during authentication or token refresh.
  RealtimeError classifyAuthError(
    Object error,
    StackTrace? stackTrace, {
    AuthFailureCategory fallbackCategory =
        AuthFailureCategory.invalidCredentials,
  }) {
    if (error is AuthorizationException || error is AuthenticationException) {
      return error as RealtimeError;
    }
    if (error is RealtimeError) {
      if (error.category == RealtimeErrorCategory.authorization) {
        return error;
      }
      if (error.category == RealtimeErrorCategory.temporary ||
          error.category == RealtimeErrorCategory.timeout) {
        return AuthenticationException(
          code: AuthFailureCategory.temporaryAuthError.name,
          message: 'Temporary authentication error: ${error.message}',
          isRetryable: true,
          cause: error,
          stackTrace: stackTrace,
        );
      }
    }
    return AuthenticationException(
      code: fallbackCategory.name,
      message: 'Authentication failed (${fallbackCategory.name}).',
      isRetryable: fallbackCategory == AuthFailureCategory.temporaryAuthError,
      cause: error,
      stackTrace: stackTrace,
    );
  }
}
