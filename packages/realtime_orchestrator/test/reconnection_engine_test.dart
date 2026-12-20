import 'dart:math';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:test/test.dart';

void main() {
  group('ExponentialBackoffRetryStrategy', () {
    test('computes deterministic exponential delays when jitter is none', () {
      final strategy = ExponentialBackoffRetryStrategy(
        config: const ReconnectConfig(
          minInterval: Duration(milliseconds: 500),
          maxInterval: Duration(seconds: 4),
          backoffFactor: 2.0,
          jitter: JitterStrategy.none,
        ),
      );

      expect(
        strategy.nextDelay(
          const RetryContext(
            attempt: 1,
            elapsed: Duration.zero,
            reason: ReconnectReason.unexpectedDisconnect,
          ),
        ),
        const Duration(milliseconds: 500),
      );
      expect(
        strategy.nextDelay(
          const RetryContext(
            attempt: 2,
            elapsed: Duration.zero,
            reason: ReconnectReason.unexpectedDisconnect,
          ),
        ),
        const Duration(seconds: 1),
      );
      expect(
        strategy.nextDelay(
          const RetryContext(
            attempt: 5,
            elapsed: Duration.zero,
            reason: ReconnectReason.unexpectedDisconnect,
          ),
        ),
        const Duration(seconds: 4),
      );
    });

    test('bounds full, equal, and decorrelated jitter within maxInterval', () {
      for (final jitter in <JitterStrategy>[
        JitterStrategy.full,
        JitterStrategy.equal,
        JitterStrategy.decorrelated,
      ]) {
        final strategy = ExponentialBackoffRetryStrategy(
          config: ReconnectConfig(
            minInterval: const Duration(milliseconds: 200),
            maxInterval: const Duration(seconds: 2),
            jitter: jitter,
          ),
          random: Random(42),
        );
        for (var attempt = 1; attempt <= 6; attempt++) {
          final delay = strategy.nextDelay(
            RetryContext(
              attempt: attempt,
              elapsed: Duration.zero,
              reason: ReconnectReason.connectionError,
              previousDelay: const Duration(milliseconds: 400),
            ),
          );
          expect(delay.inMilliseconds, greaterThanOrEqualTo(0));
          expect(delay.inMilliseconds, lessThanOrEqualTo(2000));
        }
      }
    });

    test('distinguishes temporary, auth, authz, and configuration errors', () {
      final strategy = ExponentialBackoffRetryStrategy(
        config: const ReconnectConfig(
          maxAttempts: 5,
          refreshAuthBeforeRetry: true,
        ),
      );

      bool retry(RealtimeError err) => strategy.shouldRetry(
            RetryContext(
              attempt: 1,
              elapsed: Duration.zero,
              reason: ReconnectReason.connectionError,
              lastError: err,
            ),
          );

      expect(
        retry(const ConnectionException(message: 'transient drop')),
        isTrue,
      );
      expect(
        retry(
          const AuthenticationException(
            message: 'temporary auth outage',
            isRetryable: true,
          ),
        ),
        isTrue,
      );
      expect(
        retry(
          const AuthenticationException(
            message: 'invalid credentials',
            isRetryable: false,
          ),
        ),
        isFalse,
      );
      expect(
        retry(const AuthorizationException(message: 'forbidden')),
        isFalse,
      );
      expect(
        retry(const ConfigurationException(message: 'bad uri')),
        isFalse,
      );
    });
  });

  group('ReconnectionEngine', () {
    test('respects maxAttempts and supports network restoration hint',
        () async {
      final clock = FakeClock();
      final diagnostics = DiagnosticsManager(
        config: const DiagnosticsConfig(),
        clock: clock,
      );
      final engine = ReconnectionEngine(
        config: const ReconnectConfig(
          maxAttempts: 2,
          minInterval: Duration(seconds: 1),
          jitter: JitterStrategy.none,
        ),
        clock: clock,
        diagnostics: diagnostics,
      );
      addTearDown(() async {
        engine.dispose();
        await diagnostics.dispose();
      });

      final attempts = <int>[];
      expect(
        engine.schedule(
          reason: ReconnectReason.unexpectedDisconnect,
          onRetry: (attempt, _) async => attempts.add(attempt),
        ),
        isTrue,
      );
      expect(engine.isScheduled, isTrue);

      // Network restored expedites retry immediately.
      expect(
        engine.notifyNetworkRestored(
          onRetry: (attempt, _) async => attempts.add(attempt),
        ),
        isTrue,
      );
      clock.advance(Duration.zero);
      await Future<void>.delayed(Duration.zero);
      expect(attempts, <int>[2]);

      // Exceeds maxAttempts -> stops scheduling.
      expect(
        engine.schedule(
          reason: ReconnectReason.connectionError,
          onRetry: (attempt, _) async => attempts.add(attempt),
        ),
        isFalse,
      );
    });

    test('stops on maxTotalDuration', () async {
      final clock = FakeClock();
      final diagnostics = DiagnosticsManager(
        config: const DiagnosticsConfig(),
        clock: clock,
      );
      final engine = ReconnectionEngine(
        config: const ReconnectConfig(
          maxAttempts: 20,
          maxTotalDuration: Duration(seconds: 5),
          minInterval: Duration(seconds: 2),
          jitter: JitterStrategy.none,
        ),
        clock: clock,
        diagnostics: diagnostics,
      );
      addTearDown(() async {
        engine.dispose();
        await diagnostics.dispose();
      });

      expect(
        engine.schedule(
          reason: ReconnectReason.unexpectedDisconnect,
          onRetry: (_, __) async {},
        ),
        isTrue,
      );
      clock.advance(const Duration(seconds: 6));
      expect(
        engine.schedule(
          reason: ReconnectReason.connectionError,
          onRetry: (_, __) async {},
        ),
        isFalse,
      );
    });
  });
}
