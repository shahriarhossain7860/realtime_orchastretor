## 0.1.1

- Added developer attribution, photo, GitHub, and portfolio links to README.

## 0.1.0

- Initial release of `realtime_orchestrator_socket_io`.
- Socket.IO transport adapter built on `socket_io_client`.
- Explicitly disables native Socket.IO auto-reconnection so reconnection is coordinated exclusively by `realtime_orchestrator`.
- Supports namespaces, custom paths, transports, auth handshake payloads, extra headers, native Socket.IO acknowledgements, Engine.IO heartbeat events, and pluggable room subscription mapping.
