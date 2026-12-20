import '../auth/auth_provider.dart';

/// Deterministic [AuthProvider] for testing authentication flows, token refresh
/// deduplication, expiry handling, and unauthorized recovery.
final class FakeAuthProvider implements AuthProvider {
  /// Creates a [FakeAuthProvider].
  FakeAuthProvider({
    this.credentials,
    this.refreshedCredentials,
    this.refreshError,
    this.refreshDelay = Duration.zero,
  });

  AuthCredentials? credentials;
  AuthCredentials? refreshedCredentials;
  Object? refreshError;
  Duration refreshDelay;

  int getCredentialsCalls = 0;
  int refreshCalls = 0;
  final List<AuthRefreshReason> refreshReasons = <AuthRefreshReason>[];
  final List<AuthFailureCategory> unauthorizedCategories =
      <AuthFailureCategory>[];

  @override
  Future<AuthCredentials?> getCredentials() async {
    getCredentialsCalls += 1;
    return credentials;
  }

  @override
  Future<AuthCredentials?> refreshCredentials(AuthRefreshReason reason) async {
    refreshCalls += 1;
    refreshReasons.add(reason);
    if (refreshDelay > Duration.zero) {
      await Future<void>.delayed(refreshDelay);
    }
    if (refreshError != null) {
      throw refreshError!;
    }
    if (refreshedCredentials != null) {
      credentials = refreshedCredentials;
    }
    return refreshedCredentials;
  }

  @override
  Future<void> onUnauthorized(
    AuthFailureCategory category, {
    String? message,
  }) async {
    unauthorizedCategories.add(category);
  }
}
