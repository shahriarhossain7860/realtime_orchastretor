import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:realtime_orchestrator_flutter/realtime_orchestrator_flutter.dart';

final class _FakeNetworkSource implements NetworkStatusSource {
  final StreamController<bool> controller = StreamController<bool>.broadcast();

  @override
  Stream<bool> get onConnectivityChanged => controller.stream;

  void close() => unawaited(controller.close());
}

void main() {
  testWidgets(
      'scopes, connection/event/health builders, and diagnostics overlay render',
      (tester) async {
    final transport = FakeTransport();
    final client = RealtimeClient(
      transport: transport,
      clock: FakeClock(),
      config: RealtimeConfig(
        endpoint: Uri.parse('wss://example.com/rt'),
        clientId: 'flutter-test',
      ),
    );
    addTearDown(client.dispose);

    await tester.pumpWidget(
      MaterialApp(
        home: RealtimeClientScope(
          client: client,
          child: RealtimeDiagnosticsOverlay(
            child: Scaffold(
              body: Column(
                children: <Widget>[
                  RealtimeConnectionBuilder(
                    builder: (_, state) => Text('conn:${state.name}'),
                  ),
                  RealtimeEventBuilder<String>(
                    event: 'chat.msg',
                    initialData: 'none',
                    builder: (_, msg) => Text('msg:$msg'),
                  ),
                  RealtimeHealthBuilder(
                    refreshInterval: const Duration(milliseconds: 200),
                    builder: (_, snap) => Text('tx:${snap.sentMessages}'),
                  ),
                ],
              ),
            ),
          ),
        ),
      ),
    );

    expect(find.text('conn:disconnected'), findsOneWidget);
    expect(find.text('msg:none'), findsOneWidget);
    expect(find.text('tx:0'), findsOneWidget);

    await client.connect();
    await client.send('hello', const <String, Object?>{'a': 1});
    transport.emitIncoming(
      const TransportEnvelope(event: 'chat.msg', payload: 'hi flutter'),
    );
    await tester.pump(const Duration(milliseconds: 250));

    expect(find.text('conn:connected'), findsOneWidget);
    expect(find.text('msg:hi flutter'), findsOneWidget);
    expect(find.text('tx:1'), findsOneWidget);
    expect(find.text('CONNECTED'), findsOneWidget);

    await tester.pumpWidget(const SizedBox.shrink());
    await tester.runAsync(client.dispose);
  });

  test('NetworkRestorationBridge forwards offline -> online transition',
      () async {
    final source = _FakeNetworkSource();
    addTearDown(source.close);

    var restoredCalls = 0;
    final bridge = NetworkRestorationBridge(
      source: source,
      onNetworkRestored: () => restoredCalls += 1,
    )..start();
    addTearDown(bridge.dispose);

    source.controller.add(true);
    await Future<void>.delayed(Duration.zero);
    expect(restoredCalls, 0);

    source.controller.add(false);
    await Future<void>.delayed(Duration.zero);
    source.controller.add(true);
    await Future<void>.delayed(Duration.zero);
    expect(restoredCalls, 1);
  });

  testWidgets('RealtimeLifecycleObserver disconnects in background and resumes',
      (tester) async {
    final transport = FakeTransport();
    final client = RealtimeClient(
      transport: transport,
      clock: FakeClock(),
      config: RealtimeConfig(endpoint: Uri.parse('wss://example.com/rt')),
    );
    addTearDown(client.dispose);

    final observer = RealtimeLifecycleObserver(
      client: client,
      policy: AppBackgroundPolicy.disconnectInBackground,
    )..attach();
    addTearDown(observer.detach);

    await client.connect();
    expect(client.isConnected, isTrue);

    observer.didChangeAppLifecycleState(AppLifecycleState.paused);
    await tester.pumpAndSettle();
    expect(client.isConnected, isFalse);

    observer.didChangeAppLifecycleState(AppLifecycleState.resumed);
    await tester.pumpAndSettle();
    expect(client.isConnected, isTrue);

    observer.detach();
    await tester.pumpWidget(const SizedBox.shrink());
    await tester.runAsync(client.dispose);
  });
}
