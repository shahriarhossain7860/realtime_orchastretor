import '../core/models.dart';

/// Pluggable persistence interface enabling applications to integrate SQLite,
/// Hive, Isar, Drift, or encrypted storage without adding database dependencies
/// to `realtime_orchestrator`.
///
/// Security note: Store implementations handling sensitive payloads should
/// encrypt records at rest using platform-backed secure storage keys.
abstract interface class MessageStore {
  /// Persists [message] (inserting or replacing by [QueuedMessage.id]).
  Future<void> save(QueuedMessage message);

  /// Updates an existing persisted message record.
  Future<void> update(QueuedMessage message);

  /// Removes the persisted message with [messageId], if present.
  Future<void> remove(String messageId);

  /// Loads all persisted messages in insertion/priority order.
  Future<List<QueuedMessage>> loadAll();

  /// Removes all persisted messages.
  Future<void> clear();

  /// Returns the number of persisted messages currently stored.
  Future<int> count();

  /// Releases resources held by the store (idempotent).
  Future<void> close();
}

/// Default in-memory [MessageStore] implementation suitable for tests, demos,
/// and applications that only require process-lifetime durability.
final class InMemoryMessageStore implements MessageStore {
  /// Creates an [InMemoryMessageStore].
  InMemoryMessageStore();

  final Map<String, QueuedMessage> _entries = <String, QueuedMessage>{};

  @override
  Future<void> save(QueuedMessage message) async {
    _entries[message.id] = message;
  }

  @override
  Future<void> update(QueuedMessage message) async {
    if (_entries.containsKey(message.id)) {
      _entries[message.id] = message;
    }
  }

  @override
  Future<void> remove(String messageId) async {
    _entries.remove(messageId);
  }

  @override
  Future<List<QueuedMessage>> loadAll() async =>
      _entries.values.toList(growable: false);

  @override
  Future<void> clear() async {
    _entries.clear();
  }

  @override
  Future<int> count() async => _entries.length;

  @override
  Future<void> close() async {}
}
