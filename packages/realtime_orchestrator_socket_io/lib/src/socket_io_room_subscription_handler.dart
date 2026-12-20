import 'package:realtime_orchestrator/realtime_orchestrator.dart';

/// Maps `realtime_orchestrator` logical channels onto Socket.IO server-side
/// room join/leave events.
///
/// This keeps room semantics strictly inside `realtime_orchestrator_socket_io`
/// rather than leaking Socket.IO concepts into the transport-agnostic core.
final class SocketIoRoomSubscriptionHandler implements SubscriptionHandler {
  /// Creates a [SocketIoRoomSubscriptionHandler].
  const SocketIoRoomSubscriptionHandler({
    required this.client,
    this.joinEvent = 'room.join',
    this.leaveEvent = 'room.leave',
    this.roomField = 'room',
    this.useAcknowledgement = true,
    this.ackTimeout = const Duration(seconds: 5),
  });

  /// Owning [RealtimeClient] configured with `SocketIoTransport`.
  final RealtimeClient client;

  /// Server event used to join a room.
  final String joinEvent;

  /// Server event used to leave a room.
  final String leaveEvent;

  /// Payload field carrying the room name.
  final String roomField;

  /// Whether to await a native Socket.IO ACK when joining a room.
  final bool useAcknowledgement;

  /// Timeout when [useAcknowledgement] is enabled.
  final Duration ackTimeout;

  @override
  Future<void> subscribe(
    String channel, {
    Map<String, Object?> parameters = const <String, Object?>{},
    bool isRestore = false,
  }) async {
    final payload = <String, Object?>{
      roomField: channel,
      ...parameters,
      if (isRestore) 'isRestore': true,
    };
    if (useAcknowledgement) {
      await client.request<Object?>(
        joinEvent,
        payload,
        timeout: ackTimeout,
        idempotent: true,
      );
      return;
    }
    await client.send(
      joinEvent,
      payload,
      deliveryPolicy: DeliveryPolicy.reject,
    );
  }

  @override
  Future<void> unsubscribe(String channel) async {
    final payload = <String, Object?>{roomField: channel};
    await client.send(
      leaveEvent,
      payload,
      deliveryPolicy: DeliveryPolicy.drop,
    );
  }
}
