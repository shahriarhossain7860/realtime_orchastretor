# Architecture

`realtime_orchestrator` separates protocol mechanics from communication orchestration.

```text
Application / Flutter UI
        │
        ▼
┌──────────────────────────────────────────────────────────┐
│                     RealtimeClient                       │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────┐  │
│  │ Connection FSM │  │ Reconnection   │  │ Heartbeat  │  │
│  └────────────────┘  └────────────────┘  └────────────┘  │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────┐  │
│  │ Request/Resp   │  │ Delivery Queue │  │ Recovery   │  │
│  └────────────────┘  └────────────────┘  └────────────┘  │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────┐  │
│  │ Event Router   │  │ Channels       │  │ Auth Mgr   │  │
│  └────────────────┘  └────────────────┘  └────────────┘  │
│  ┌────────────────────────────────────────────────────┐  │
│  │ Middleware Pipeline • Interceptors • Diagnostics   │  │
│  └────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────┘
        │
        ▼  RealtimeTransport + TransportCapabilities
┌───────────────────────┐   ┌───────────────────────────┐
│  WebSocketTransport   │   │    SocketIoTransport      │
│  (web_socket_channel) │   │    (socket_io_client)     │
└───────────────────────┘   └───────────────────────────┘
```

## Key Design Rules

1. **Pure Dart Core**: `realtime_orchestrator` has zero Flutter or database dependencies.
2. **Authentic Protocol Semantics**: `SocketIoTransport` uses `socket_io_client` (Engine.IO + Socket.IO), never raw WebSocket emulation.
3. **Single Reconnection Owner**: Transport adapters MUST set `managesOwnReconnection = false` and disable native auto-reconnect loops; `RealtimeClient` throws `ConfigurationException` otherwise.
4. **Explicit Capability Discovery**: The orchestrator inspects `TransportCapabilities` before attempting native ACKs, correlation framing, or client-initiated pings.
5. **Security by Default**: Sensitive headers, tokens, and secrets are redacted automatically across diagnostics and logging.
