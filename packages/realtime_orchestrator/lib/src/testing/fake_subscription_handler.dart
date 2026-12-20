import '../channels/channel_subscription_manager.dart';

/// Deterministic [SubscriptionHandler] recording subscribe/restore/unsubscribe
/// calls for channel recovery tests.
final class FakeSubscriptionHandler implements SubscriptionHandler {
  /// Creates a [FakeSubscriptionHandler].
  FakeSubscriptionHandler();

  final List<({String channel, bool isRestore, Map<String, Object?> params})>
      subscribes =
      <({String channel, bool isRestore, Map<String, Object?> params})>[];
  final List<String> unsubscribes = <String>[];
  final Set<String> failChannels = <String>{};

  @override
  Future<void> subscribe(
    String channel, {
    Map<String, Object?> parameters = const <String, Object?>{},
    bool isRestore = false,
  }) async {
    if (failChannels.contains(channel)) {
      throw StateError('Simulated subscription failure for $channel');
    }
    subscribes.add(
      (channel: channel, isRestore: isRestore, params: parameters),
    );
  }

  @override
  Future<void> unsubscribe(String channel) async {
    unsubscribes.add(channel);
  }
}
