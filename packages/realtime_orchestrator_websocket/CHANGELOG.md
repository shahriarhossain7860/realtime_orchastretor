## 0.1.1

- Added developer attribution, photo, GitHub, and portfolio links to README.

## 0.1.0

- Initial release of `realtime_orchestrator_websocket`.
- Cross-platform WebSocket transport adapter built on `web_socket_channel`.
- Platform-aware connectors for IO (custom handshake headers, native `pingInterval`) and Web (browser constraints reported accurately via `TransportCapabilities`).
- Configurable JSON message envelope codec and optional application-level ping/pong heartbeat protocol.
- Error normalization and RFC 6455 close code classification.
