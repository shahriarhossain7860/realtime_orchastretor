# Contributing to `realtime_orchestrator`

Thank you for helping improve `realtime_orchestrator`.

## Workspace Setup

This repository uses Dart Pub Workspaces (Dart SDK `^3.6.0`) and includes a `melos.yaml` for monorepo scripts.

```bash
dart pub get
```

Or with Melos installed:

```bash
melos bootstrap
melos run analyze
melos run test:dart
melos run test:flutter
```

## Running Checks Before a PR

1. Format: `dart format --output=none --set-exit-if-changed packages`
2. Analyze: `dart analyze --fatal-infos`
3. Pure Dart tests:
   - `dart test packages/realtime_orchestrator`
   - `dart test packages/realtime_orchestrator_websocket`
   - `dart test packages/realtime_orchestrator_socket_io`
4. Flutter tests:
   - `flutter test packages/realtime_orchestrator_flutter`
5. Pub dry-run check inside each public package:
   - `dart pub publish --dry-run`

## Engineering Guidelines

- Keep `packages/realtime_orchestrator` free of Flutter and database dependencies.
- Preserve authentic transport protocol semantics (never treat Socket.IO as raw WebSocket).
- Never log access tokens, refresh tokens, or sensitive headers.
- Run `runTransportContractTests` for any transport adapter change.
- Add deterministic tests using `FakeClock` / `FakeTransport` rather than flaky sleeps.
