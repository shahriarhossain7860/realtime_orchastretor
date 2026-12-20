import 'package:flutter/material.dart';
import 'package:realtime_orchestrator/realtime_orchestrator.dart';

import 'realtime_builders.dart';

/// Lightweight debug overlay displaying live `HealthSnapshot` metrics over
/// any Flutter subtree.
class RealtimeDiagnosticsOverlay extends StatelessWidget {
  /// Creates a [RealtimeDiagnosticsOverlay].
  const RealtimeDiagnosticsOverlay({
    super.key,
    required this.child,
    this.client,
    this.enabled = true,
    this.alignment = Alignment.topRight,
    this.padding = const EdgeInsets.all(8),
  });

  /// Wrapped application widget subtree.
  final Widget child;

  /// Optional explicit client; falls back to `RealtimeClientScope.of`.
  final RealtimeClient? client;

  /// Toggles visibility of the overlay badge.
  final bool enabled;

  /// Corner alignment of the floating diagnostics badge.
  final Alignment alignment;

  /// Outer padding around the badge.
  final EdgeInsetsGeometry padding;

  Color _colorFor(HealthSnapshot snapshot) {
    switch (snapshot.connectionState) {
      case RealtimeConnectionState.connected:
        return snapshot.connectionHealth == ConnectionHealth.unhealthy
            ? Colors.red
            : snapshot.connectionHealth == ConnectionHealth.degraded
                ? Colors.orange
                : Colors.green;
      case RealtimeConnectionState.connecting:
      case RealtimeConnectionState.reconnecting:
        return Colors.amber.shade700;
      case RealtimeConnectionState.disconnecting:
      case RealtimeConnectionState.disconnected:
        return Colors.blueGrey;
      case RealtimeConnectionState.failed:
        return Colors.red.shade700;
    }
  }

  @override
  Widget build(BuildContext context) {
    if (!enabled) {
      return child;
    }
    return Stack(
      children: <Widget>[
        child,
        Align(
          alignment: alignment,
          child: SafeArea(
            child: Padding(
              padding: padding,
              child: IgnorePointer(
                child: RealtimeHealthBuilder(
                  client: client,
                  builder: (context, snapshot) {
                    final color = _colorFor(snapshot);
                    final latency = snapshot.averageLatency?.inMilliseconds;
                    return Material(
                      color: const Color(0xCC111827),
                      borderRadius: BorderRadius.circular(10),
                      child: Padding(
                        padding: const EdgeInsets.symmetric(
                          horizontal: 10,
                          vertical: 6,
                        ),
                        child: DefaultTextStyle(
                          style: const TextStyle(
                            color: Colors.white,
                            fontSize: 11,
                            height: 1.3,
                          ),
                          child: Column(
                            mainAxisSize: MainAxisSize.min,
                            crossAxisAlignment: CrossAxisAlignment.start,
                            children: <Widget>[
                              Row(
                                mainAxisSize: MainAxisSize.min,
                                children: <Widget>[
                                  Container(
                                    width: 8,
                                    height: 8,
                                    decoration: BoxDecoration(
                                      color: color,
                                      shape: BoxShape.circle,
                                    ),
                                  ),
                                  const SizedBox(width: 6),
                                  Text(
                                    snapshot.connectionState.name.toUpperCase(),
                                    style: const TextStyle(
                                      fontWeight: FontWeight.w600,
                                    ),
                                  ),
                                ],
                              ),
                              Text(
                                'RTT: ${latency != null ? '${latency}ms' : '--'}  '
                                'Q: ${snapshot.queueSize}/${snapshot.queueCapacity}  '
                                'Req: ${snapshot.pendingRequests}',
                              ),
                              Text(
                                'Retry: ${snapshot.reconnectAttempts}  '
                                'Subs: ${snapshot.activeSubscriptions}  '
                                'TX/RX: ${snapshot.sentMessages}/${snapshot.receivedMessages}',
                              ),
                            ],
                          ),
                        ),
                      ),
                    );
                  },
                ),
              ),
            ),
          ),
        ),
      ],
    );
  }
}
