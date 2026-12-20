import 'package:meta/meta.dart';

/// Specific authentication error sub-categories.
enum AuthFailureCategory {
  /// Provided credentials are invalid or rejected.
  invalidCredentials,

  /// Access token has expired and needs refresh.
  tokenExpired,

  /// Refresh flow failed permanently or returned no credentials.
  refreshFailed,

  /// Authenticated user is forbidden from accessing the target resource.
  forbidden,

  /// Temporary auth service outage (safe to retry later).
  temporaryAuthError,
}

/// Reason credentials are being refreshed.
enum AuthRefreshReason {
  /// Current credentials are expired or within the refresh buffer window.
  expired,

  /// Server or transport reported an unauthorized error.
  unauthorized,

  /// Caller explicitly triggered credential refresh.
  manual,

  /// Reconnection attempt requested refreshed credentials.
  reconnecting,
}

/// Dynamic authentication credentials supplied to transports.
///
/// [toString] strictly redacts all token, header, query, and payload values so
/// credentials are never exposed in logs or crash dumps.
@immutable
final class AuthCredentials {
  /// Creates [AuthCredentials].
  const AuthCredentials({
    this.accessToken,
    this.refreshToken,
    this.headers = const <String, String>{},
    this.queryParameters = const <String, String>{},
    this.authPayload = const <String, Object?>{},
    this.expiresAt,
    this.metadata = const <String, Object?>{},
  });

  /// Optional bearer or session access token.
  final String? accessToken;

  /// Optional refresh token (never transmitted to transports unless explicitly
  /// placed inside [authPayload]; never logged).
  final String? refreshToken;

  /// Handshake HTTP headers (e.g. `Authorization: Bearer ...`).
  final Map<String, String> headers;

  /// Handshake query parameters (e.g., for Web browsers where custom WS
  /// handshake headers are unavailable).
  final Map<String, String> queryParameters;

  /// Protocol auth payload (e.g., Socket.IO handshake `auth` object).
  final Map<String, Object?> authPayload;

  /// Optional UTC expiry timestamp for proactive token refresh.
  final DateTime? expiresAt;

  /// Non-sensitive metadata.
  final Map<String, Object?> metadata;

  /// Returns `true` if [expiresAt] is set and within [skew] of [now].
  bool isExpiredAt(DateTime now, {Duration skew = Duration.zero}) =>
      expiresAt != null && !now.add(skew).isBefore(expiresAt!);

  /// Builds effective handshake headers including `Authorization` if
  /// [accessToken] is set and no explicit `Authorization` header exists.
  Map<String, String> buildHeaders({bool includeBearerHeader = true}) {
    final result = <String, String>{...headers};
    final hasAuthHeader =
        result.keys.any((key) => key.toLowerCase() == 'authorization');
    if (includeBearerHeader && accessToken != null && !hasAuthHeader) {
      result['Authorization'] = 'Bearer $accessToken';
    }
    return result;
  }

  /// Builds effective Socket.IO / protocol auth payload.
  Map<String, Object?> buildAuthPayload() {
    if (authPayload.isNotEmpty || accessToken == null) {
      return Map<String, Object?>.from(authPayload);
    }
    return <String, Object?>{'token': accessToken};
  }

  @override
  String toString() =>
      'AuthCredentials(hasAccessToken: ${accessToken != null}, '
      'hasRefreshToken: ${refreshToken != null}, '
      'headerKeys: ${headers.keys.toList(growable: false)}, '
      'queryKeys: ${queryParameters.keys.toList(growable: false)}, '
      'expiresAt: ${expiresAt?.toIso8601String()})';
}

/// Pluggable authentication provider coordinating dynamic credential retrieval
/// and token refresh across connect and reconnect lifecycles.
abstract interface class AuthProvider {
  /// Returns current credentials (may return `null` for anonymous sessions).
  Future<AuthCredentials?> getCredentials();

  /// Refreshes credentials in response to [reason].
  ///
  /// Return `null` if refresh cannot yield valid credentials.
  Future<AuthCredentials?> refreshCredentials(AuthRefreshReason reason);

  /// Optional hook invoked when unauthorized responses occur.
  Future<void> onUnauthorized(AuthFailureCategory category, {String? message});
}

/// Convenience [AuthProvider] wrapping static credentials or simple callbacks.
final class StaticAuthProvider implements AuthProvider {
  /// Creates a [StaticAuthProvider].
  StaticAuthProvider({
    AuthCredentials? credentials,
    Future<AuthCredentials?> Function(AuthRefreshReason reason)? onRefresh,
  })  : _credentials = credentials,
        _onRefresh = onRefresh;

  AuthCredentials? _credentials;
  final Future<AuthCredentials?> Function(AuthRefreshReason reason)? _onRefresh;

  /// Updates the cached credentials.
  void update(AuthCredentials? credentials) {
    _credentials = credentials;
  }

  @override
  Future<AuthCredentials?> getCredentials() async => _credentials;

  @override
  Future<AuthCredentials?> refreshCredentials(AuthRefreshReason reason) async {
    final handler = _onRefresh;
    if (handler == null) {
      return _credentials;
    }
    final refreshed = await handler(reason);
    if (refreshed != null) {
      _credentials = refreshed;
    }
    return refreshed;
  }

  @override
  Future<void> onUnauthorized(
    AuthFailureCategory category, {
    String? message,
  }) async {}
}
