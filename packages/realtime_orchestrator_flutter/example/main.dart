import 'package:flutter/material.dart';
import 'package:realtime_orchestrator/testing.dart';
import 'package:realtime_orchestrator_flutter/realtime_orchestrator_flutter.dart';

void main() {
  final client = RealtimeClient(
    transport: FakeTransport(),
    config: RealtimeConfig(
      endpoint: Uri.parse('wss://example.com/realtime'),
    ),
  );
  runApp(ExampleApp(client: client));
}

class ExampleApp extends StatelessWidget {
  const ExampleApp({super.key, required this.client});

  final RealtimeClient client;

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      home: RealtimeClientScope(
        client: client,
        child: RealtimeDiagnosticsOverlay(
          child: Scaffold(
            body: Center(
              child: RealtimeConnectionBuilder(
                builder: (context, state) => Text('State: ${state.name}'),
              ),
            ),
          ),
        ),
      ),
    );
  }
}
