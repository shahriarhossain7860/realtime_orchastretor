import 'package:flutter/material.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:realtime_orchestrator_flutter/realtime_orchestrator_flutter.dart';

void main() {
  final orchestrator = MultiClientOrchestrator();
  final chat = RealtimeClient(
    transport: FakeTransport(name: 'chat_transport'),
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://chat.example.com'),
      clientId: 'chat',
    ),
  );
  final notifications = RealtimeClient(
    transport: FakeTransport(name: 'notifications_transport'),
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://notify.example.com'),
      clientId: 'notifications',
    ),
  );

  orchestrator
    ..register('chat', chat)
    ..register('notifications', notifications);

  runApp(MonitoringDemoApp(orchestrator: orchestrator));
}

class MonitoringDemoApp extends StatelessWidget {
  const MonitoringDemoApp({super.key, required this.orchestrator});

  final MultiClientOrchestrator orchestrator;

  @override
  Widget build(BuildContext context) {
    final chat = orchestrator.require('chat');
    return MaterialApp(
      home: MultiRealtimeClientScope(
        orchestrator: orchestrator,
        child: RealtimeClientScope(
          client: chat,
          child: RealtimeDiagnosticsOverlay(
            child: Scaffold(
              appBar: AppBar(title: const Text('Realtime Monitoring')),
              body: Padding(
                padding: const EdgeInsets.all(16),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: <Widget>[
                    RealtimeHealthBuilder(
                      client: chat,
                      builder: (context, health) => Text(
                        'Chat: ${health.connectionState.name} | '
                        'Queue: ${health.queueSize}/${health.queueCapacity} | '
                        'Pending: ${health.pendingRequests}',
                      ),
                    ),
                    const SizedBox(height: 12),
                    RealtimeRecoveryBuilder(
                      client: chat,
                      builder: (context, event) => Text(
                        'Recovery: ${event?.stage.name ?? 'idle'}',
                      ),
                    ),
                    const SizedBox(height: 16),
                    ElevatedButton(
                      onPressed: orchestrator.connectAll,
                      child: const Text('Connect All Clients'),
                    ),
                  ],
                ),
              ),
            ),
          ),
        ),
      ),
    );
  }
}
