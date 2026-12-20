/// Redacts sensitive credential fields before values are written to logs or
/// diagnostic events.
final class SensitiveDataRedactor {
  /// Creates a [SensitiveDataRedactor].
  SensitiveDataRedactor(
      {Set<String> additionalSensitiveKeys = const <String>{}})
      : _sensitiveKeys = <String>{
          ...defaultSensitiveKeys,
          ...additionalSensitiveKeys.map((k) => k.toLowerCase()),
        };

  /// Replacement marker substituted for sensitive values.
  static const String redactedMarker = '[REDACTED]';

  /// Default lowercase field names that are always redacted.
  static const Set<String> defaultSensitiveKeys = <String>{
    'authorization',
    'proxy-authorization',
    'cookie',
    'set-cookie',
    'token',
    'access_token',
    'accesstoken',
    'refresh_token',
    'refreshtoken',
    'id_token',
    'idtoken',
    'password',
    'passwd',
    'secret',
    'client_secret',
    'clientsecret',
    'api_key',
    'apikey',
    'x-api-key',
    'x-auth-token',
    'auth',
    'bearer',
    'credential',
    'credentials',
    'private_key',
    'privatekey',
    'signature',
  };

  final Set<String> _sensitiveKeys;

  /// Returns `true` if [key] matches a known sensitive header or field name.
  bool isSensitiveKey(String key) {
    final normalized = key.toLowerCase();
    if (_sensitiveKeys.contains(normalized)) {
      return true;
    }
    return normalized.contains('token') ||
        normalized.contains('secret') ||
        normalized.contains('password') ||
        normalized.contains('authorization') ||
        normalized.contains('apikey') ||
        normalized.contains('api_key');
  }

  /// Recursively sanitizes maps, lists, and header collections.
  Object? redact(Object? value) {
    if (value is Map<Object?, Object?>) {
      final result = <String, Object?>{};
      value.forEach((key, entryValue) {
        final keyString = key.toString();
        if (isSensitiveKey(keyString)) {
          result[keyString] = redactedMarker;
        } else {
          result[keyString] = redact(entryValue);
        }
      });
      return result;
    }
    if (value is List<Object?>) {
      return value.map(redact).toList(growable: false);
    }
    if (value is String) {
      return redactString(value);
    }
    return value;
  }

  /// Redacts inline bearer tokens and sensitive query parameter values in strings.
  String redactString(String input) {
    var sanitized = input.replaceAllMapped(
      RegExp(r'(Bearer\s+)[A-Za-z0-9\-._~+/]+=*', caseSensitive: false),
      (match) => '${match.group(1)}$redactedMarker',
    );
    sanitized = sanitized.replaceAllMapped(
      RegExp(
        r'([?&](?:token|access_token|refresh_token|api_key|apikey|secret|auth)=)[^&#\s]+',
        caseSensitive: false,
      ),
      (match) => '${match.group(1)}$redactedMarker',
    );
    return sanitized;
  }

  /// Sanitizes a flat string map (such as HTTP handshake headers).
  Map<String, String> redactHeaders(Map<String, String> headers) {
    final sanitized = <String, String>{};
    headers.forEach((key, value) {
      sanitized[key] =
          isSensitiveKey(key) ? redactedMarker : redactString(value);
    });
    return sanitized;
  }
}
