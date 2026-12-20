import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('AuthLifecycleManager & Secret Redaction', () {
    test('deduplicates concurrent token refreshes', () async {
      final clock = FakeClock();
      final diagnostics = DiagnosticsManager(
        config: const DiagnosticsConfig(),
        clock: clock,
      );
      addTearDown(diagnostics.dispose);

      final provider = FakeAuthProvider(
        credentials: const AuthCredentials(accessToken: 'old'),
        refreshedCredentials: const AuthCredentials(accessToken: 'new'),
        refreshDelay: const Duration(milliseconds: 20),
      );
      final manager = AuthLifecycleManager(
        clock: clock,
        diagnostics: diagnostics,
        provider: provider,
      );

      final results =
          await Future.wait<AuthCredentials?>(<Future<AuthCredentials?>>[
        manager.refresh(AuthRefreshReason.unauthorized),
        manager.refresh(AuthRefreshReason.reconnecting),
        manager.refresh(AuthRefreshReason.manual),
      ]);

      expect(provider.refreshCalls, 1);
      expect(results.every((c) => c?.accessToken == 'new'), isTrue);
    });

    test('never leaks credentials in toString, logger, or diagnostics', () {
      const secretToken = 'super-secret-jwt-12345';
      const refreshToken = 'ultra-secret-refresh-99999';
      const creds = AuthCredentials(
        accessToken: secretToken,
        refreshToken: refreshToken,
        headers: <String, String>{'Authorization': 'Bearer $secretToken'},
      );
      expect(creds.toString(), isNot(contains(secretToken)));
      expect(creds.toString(), isNot(contains(refreshToken)));

      final logs = <String>[];
      final logger = DeveloperRealtimeLogger(
        minLevel: DiagnosticLevel.debug,
        sink: logs.add,
      );
      final diagnostics = DiagnosticsManager(
        config: const DiagnosticsConfig(logPayloads: false),
        clock: FakeClock(),
        logger: logger,
      );

      diagnostics.recordEvent(
        DiagnosticEventType.authCredentialsFetched,
        message: 'Using Bearer $secretToken on wss://x?token=$secretToken',
        attributes: <String, Object?>{
          'authorization': 'Bearer $secretToken',
          'refresh_token': refreshToken,
          'safe': 'visible',
        },
      );

      expect(logs.single, isNot(contains(secretToken)));
      expect(logs.single, isNot(contains(refreshToken)));
      expect(logs.single, contains(SensitiveDataRedactor.redactedMarker));
      expect(logs.single, contains('visible'));
      expect(
        diagnostics.maybePayloadForLog(<String, Object?>{'text': 'private'}),
        isNull,
      );
    });
  });

  group('Diagnostics & HealthSnapshot', () {
    test('exposes unified live HealthSnapshot metrics', () async {
      final clock = FakeClock();
      final transport = FakeTransport();
      final client = RealtimeClient(
        transport: transport,
        clock: clock,
        config: RealtimeConfig(
          endpoint: Uri.parse('wss://example.com/rt'),
          clientId: 'health-test',
        ),
      );
      addTearDown(client.dispose);

      await client.connect();
      clock.advance(const Duration(seconds: 12));
      await client.send('ping.event', const <String, Object?>{'ok': true});
      transport.emitIncoming(
        const TransportEnvelope(event: 'pong.event', payload: 'ok'),
      );
      await Future<void>.delayed(Duration.zero);

      final health = client.healthSnapshot;
      expect(health.clientId, 'health-test');
      expect(health.connectionState, RealtimeConnectionState.connected);
      expect(health.uptime, const Duration(seconds: 12));
      expect(health.sentMessages, 1);
      expect(health.receivedMessages, 1);
      expect(health.queueUtilization, 0.0);
    });
  });
}
