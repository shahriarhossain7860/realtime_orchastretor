import 'package:realtime_orchestrator/realtime_orchestrator.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:realtime_orchestrator_socket_io/realtime_orchestrator_socket_io.dart';
import 'package:test/test.dart';

final class _FakeSocketIoAdapter implements SocketIoSocketAdapter {
  _FakeSocketIoAdapter({required this.uri, required this.options});

  final Uri uri;
  final Map<String, Object?> options;

  bool _connected = false;
  void Function()? _onConnect;
  void Function(String? reason)? _onDisconnect;
  void Function(Object? error)? _onConnectError;
  void Function(String event, Object? data)? _onAny;
  void Function()? _onPing;
  void Function(Object? latency)? _onPong;

  final List<({String event, Object? data})> emitted =
      <({String event, Object? data})>[];
  void Function(String event, Object? data, void Function(Object?) ack)?
      onAckEmit;

  bool autoConnectOnCall = true;
  Object? connectErrorToEmit;
  bool disposed = false;

  @override
  bool get connected => _connected;

  @override
  void connect() {
    if (connectErrorToEmit != null) {
      Future<void>.microtask(() => _onConnectError?.call(connectErrorToEmit));
      return;
    }
    if (autoConnectOnCall) {
      _connected = true;
      Future<void>.microtask(() => _onConnect?.call());
    }
  }

  @override
  void disconnect() {
    final was = _connected;
    _connected = false;
    if (was) {
      _onDisconnect?.call('io client disconnect');
    }
  }

  @override
  void dispose() {
    disposed = true;
    _connected = false;
  }

  @override
  void emit(String event, Object? data) {
    emitted.add((event: event, data: data));
  }

  @override
  void emitWithAck(
    String event,
    Object? data, {
    required void Function(Object? response) ack,
  }) {
    emitted.add((event: event, data: data));
    onAckEmit?.call(event, data, ack);
  }

  void simulateServerDisconnect(String reason) {
    _connected = false;
    _onDisconnect?.call(reason);
  }

  void simulateIncoming(String event, Object? data) =>
      _onAny?.call(event, data);
  void simulatePing() => _onPing?.call();
  void simulatePong(num ms) => _onPong?.call(ms);

  @override
  void onConnect(void Function() handler) => _onConnect = handler;
  @override
  void onDisconnect(void Function(String? reason) handler) =>
      _onDisconnect = handler;
  @override
  void onConnectError(void Function(Object? error) handler) =>
      _onConnectError = handler;
  @override
  void onError(void Function(Object? error) handler) {}
  @override
  void onAny(void Function(String event, Object? data) handler) =>
      _onAny = handler;
  @override
  void onEnginePing(void Function() handler) => _onPing = handler;
  @override
  void onEnginePong(void Function(Object? latency) handler) =>
      _onPong = handler;
}

void main() {
  group('SocketIoTransport', () {
    test('forces autoConnect=false and reconnection=false and forwards auth',
        () async {
      late _FakeSocketIoAdapter captured;
      final transport = SocketIoTransport(
        config: const SocketIoTransportConfig(
          namespace: '/chat',
          path: '/custom-io/',
          transports: <String>['websocket'],
        ),
        clientFactory: (uri, options) {
          captured = _FakeSocketIoAdapter(uri: uri, options: options);
          return captured;
        },
      );
      final client = RealtimeClient(
        transport: transport,
        authProvider: StaticAuthProvider(
          credentials: const AuthCredentials(
            accessToken: 'jwt-123',
            authPayload: <String, Object?>{'token': 'jwt-123'},
          ),
        ),
        config: RealtimeConfig(
          endpoint: Uri.parse('https://example.com'),
          headers: const <String, String>{'x-app': 'demo'},
        ),
      );
      addTearDown(client.dispose);

      expect(client.capabilities.managesOwnReconnection, isFalse);
      expect(client.capabilities.supportsNativeAck, isTrue);
      expect(client.capabilities.supportsServerRooms, isTrue);
      expect(
          client.capabilities.heartbeatMode, HeartbeatMode.nativeWithLatency);

      await client.connect();

      expect(captured.uri.path, '/chat');
      expect(captured.options['autoConnect'], isFalse);
      expect(captured.options['reconnection'], isFalse);
      expect(captured.options['path'], '/custom-io/');
      expect(captured.options['auth'],
          const <String, Object?>{'token': 'jwt-123'});
      expect(
        (captured.options['extraHeaders'] as Map<String, String>)['x-app'],
        'demo',
      );
    });

    test(
        'handles native ACKs, duplicate ACK callbacks, and Engine.IO heartbeats',
        () async {
      late _FakeSocketIoAdapter captured;
      final transport = SocketIoTransport(
        config: SocketIoTransportConfig(
          ackErrorDetector: (payload) =>
              payload is Map<Object?, Object?> && payload.containsKey('error'),
        ),
        clientFactory: (uri, options) {
          captured = _FakeSocketIoAdapter(uri: uri, options: options)
            ..onAckEmit = (event, _, ack) {
              if (event == 'ok.event') {
                ack(const <String, Object?>{'status': 'saved'});
                // Duplicate callback must be ignored safely.
                ack(const <String, Object?>{'status': 'dup'});
              } else if (event == 'fail.event') {
                ack(const <String, Object?>{'error': 'unauthorized'});
              }
            };
          return captured;
        },
      );

      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(endpoint: Uri.parse('https://example.com')),
      );
      addTearDown(client.dispose);

      await client.connect();

      final ok = await client.request<Map<Object?, Object?>>(
        'ok.event',
        const <String, Object?>{'x': 1},
        decoder: (raw) => raw! as Map<Object?, Object?>,
      );
      expect(ok['status'], 'saved');

      await expectLater(
        client.request<Object?>('fail.event', const <String, Object?>{}),
        throwsA(
          isA<RequestException>().having(
            (e) => e.category,
            'category',
            RealtimeErrorCategory.authentication,
          ),
        ),
      );

      // Engine.IO ping/pong forwarding
      captured
        ..simulatePing()
        ..simulatePong(42);
      await Future<void>.delayed(Duration.zero);

      expect(
          client.healthSnapshot.lastLatency, const Duration(milliseconds: 42));
      expect(client.healthSnapshot.connectionHealth, ConnectionHealth.healthy);

      // Reserved Socket.IO events are not forwarded as app events.
      final appEvents = <String>[];
      client.on<Object?>('*', (env) {
        appEvents.add((env! as TransportEnvelope).event);
      });
      captured
        ..simulateIncoming('connect', null)
        ..simulateIncoming(
            'chat.message', const <String, Object?>{'text': 'hi'});
      await Future<void>.delayed(Duration.zero);
      expect(appEvents, <String>['chat.message']);
    });

    test(
        'distinguishes server disconnect from intentional disconnect and restores rooms',
        () async {
      _FakeSocketIoAdapter? captured;
      final transport = SocketIoTransport(
        clientFactory: (uri, options) {
          final adapter = _FakeSocketIoAdapter(uri: uri, options: options)
            ..onAckEmit = (event, _, ack) {
              if (event == 'room.join') {
                ack(const <String, Object?>{'joined': true});
              }
            };
          captured = adapter;
          return adapter;
        },
      );
      final client = RealtimeClient(
        transport: transport,
        config: RealtimeConfig(
          endpoint: Uri.parse('https://example.com'),
          reconnect: const ReconnectConfig(
            minInterval: Duration(milliseconds: 30),
            jitter: JitterStrategy.none,
          ),
        ),
      );
      client.setSubscriptionHandler(
        SocketIoRoomSubscriptionHandler(client: client),
      );
      addTearDown(client.dispose);

      await client.connect();
      final room = await client.subscribe('room-42');
      expect(
        captured!.emitted.where((e) => e.event == 'room.join').length,
        1,
      );

      final completedFuture = client.recoveryEvents.firstWhere(
        (e) => e.stage == RecoveryStage.completed,
      );
      captured!.simulateServerDisconnect('io server disconnect');
      await client.connectionStates.firstWhere(
        (s) => s == RealtimeConnectionState.reconnecting,
      );
      await completedFuture;

      expect(
        captured!.emitted.where((e) => e.event == 'room.join').length,
        1,
      );
      await room.unsubscribe();
      expect(
        captured!.emitted.where((e) => e.event == 'room.leave').length,
        1,
      );
    });

    test('SocketIoTransport passes shared transport contract tests', () async {
      final results = await runTransportContractTests(
        createTransport: () => SocketIoTransport(
          clientFactory: (uri, options) =>
              _FakeSocketIoAdapter(uri: uri, options: options),
        ),
        endpoint: Uri.parse('https://example.com'),
      );
      for (final result in results) {
        expect(
          result.passed,
          isTrue,
          reason: '${result.testName}: ${result.error}',
        );
      }
    });
  });
}
