# realtime_orchestrator_flutter

Flutter integration widgets, lifecycle observer, connectivity restoration bridge, and diagnostics overlay for [`realtime_orchestrator`](https://pub.dev/packages/realtime_orchestrator).

## Widgets & Helpers

- `RealtimeClientScope` — `InheritedWidget` exposing a single `RealtimeClient`.
- `MultiRealtimeClientScope` — `InheritedWidget` exposing a `MultiClientOrchestrator`.
- `RealtimeConnectionBuilder` — Rebuilds on `RealtimeConnectionState` changes.
- `RealtimeHealthBuilder` — Rebuilds with fresh `HealthSnapshot` metrics.
- `RealtimeRecoveryBuilder` — Rebuilds across the 8 session recovery stages.
- `RealtimeEventBuilder<T>` — Declaratively listens to a typed event.
- `RealtimeLifecycleObserver` — Coordinates `AppLifecycleState` changes with connect/disconnect or resume hints.
- `NetworkRestorationBridge` — Connects any OS connectivity stream (`NetworkStatusSource`) without imposing plugin dependencies.
- `RealtimeDiagnosticsOverlay` — Floating dev badge showing connection status, RTT, queue depth, pending requests, retries, and TX/RX counters.

## Usage

```dart
RealtimeClientScope(
  client: client,
  child: RealtimeDiagnosticsOverlay(
    child: RealtimeConnectionBuilder(
      builder: (context, state) => Text('Status: ${state.name}'),
    ),
  ),
);
```

## Links

- [Repository & Full Documentation](https://github.com/shahriarhossain7860/realtime_orchastretor)
- [Issue Tracker](https://github.com/shahriarhossain7860/realtime_orchastretor/issues)

## Developer

**Developed by:** Sharif Shahriar Hossain

<img src="https://raw.githubusercontent.com/shahriarhossain7860/realtime_orchastretor/main/assets/sharif_shahriar_hossain.jpg" width="160" alt="Sharif Shahriar Hossain" />

- **GitHub:** [https://github.com/shahriarhossain7860](https://github.com/shahriarhossain7860)
- **Portfolio:** [https://sharif-portfolio-web.vercel.app/](https://sharif-portfolio-web.vercel.app/)
