import 'dart:async';

import 'package:meta/meta.dart';

import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';

/// Application- or adapter-defined bridge mapping logical channels to protocol
/// operations (for example, Socket.IO `join`/`leave` room events or WebSocket
/// subscribe control frames).
///
/// Keeping this interface pluggable keeps `realtime_orchestrator` independent
/// of server-specific room protocols.
abstract interface class SubscriptionHandler {
  /// Sends the subscribe command for [channel].
  Future<void> subscribe(
    String channel, {
    Map<String, Object?> parameters = const <String, Object?>{},
    bool isRestore = false,
  });

  /// Sends the unsubscribe command for [channel].
  Future<void> unsubscribe(String channel);
}

/// Snapshot of a single logical channel subscription.
@immutable
final class ChannelSubscriptionInfo {
  /// Creates [ChannelSubscriptionInfo].
  const ChannelSubscriptionInfo({
    required this.channel,
    required this.state,
    required this.recoveryPolicy,
    required this.subscriberCount,
    this.parameters = const <String, Object?>{},
    this.lastError,
  });

  final String channel;
  final SubscriptionState state;
  final SubscriptionRecoveryPolicy recoveryPolicy;
  final int subscriberCount;
  final Map<String, Object?> parameters;
  final RealtimeError? lastError;
}

/// Handle representing a logical channel subscription.
final class ChannelHandle {
  ChannelHandle._({
    required this.channel,
    required this.events,
    required Future<void> Function() onUnsubscribe,
  }) : _onUnsubscribe = onUnsubscribe;

  /// Logical channel name.
  final String channel;

  /// Broadcast stream of normalized envelopes routed to [channel].
  final Stream<TransportEnvelope> events;

  final Future<void> Function() _onUnsubscribe;
  bool _closed = false;

  /// Whether [unsubscribe] has already been called on this handle.
  bool get isClosed => _closed;

  /// Typed convenience stream filtering envelopes by [eventName].
  Stream<T> on<T>(
    String eventName, {
    T Function(Object? raw)? decoder,
    bool Function(T data)? filter,
  }) =>
      events
          .where((envelope) => envelope.event == eventName)
          .map(
            (envelope) => decoder != null
                ? decoder(envelope.payload)
                : envelope.payload as T,
          )
          .where((data) => filter == null || filter(data));

  /// Releases this handle and unsubscribes from the channel when no other
  /// handles remain active.
  Future<void> unsubscribe() async {
    if (_closed) {
      return;
    }
    _closed = true;
    await _onUnsubscribe();
  }
}

final class _ChannelRecord {
  _ChannelRecord({
    required this.channel,
    required this.recoveryPolicy,
    required this.parameters,
  });

  final String channel;
  SubscriptionRecoveryPolicy recoveryPolicy;
  Map<String, Object?> parameters;
  SubscriptionState state = SubscriptionState.unsubscribed;
  RealtimeError? lastError;
  int refCount = 0;
  // Closed by ChannelSubscriptionManager.unsubscribe / handleDisconnected / dispose.
  // ignore: close_sinks
  final StreamController<TransportEnvelope> controller =
      StreamController<TransportEnvelope>.broadcast();
}

/// Manages logical channel subscriptions, duplicate prevention, channel-scoped
/// streams, error reporting, and session recovery restoration.
final class ChannelSubscriptionManager {
  /// Creates a [ChannelSubscriptionManager].
  ChannelSubscriptionManager({
    required this.diagnostics,
    required this.defaultRecoveryPolicy,
    SubscriptionHandler? handler,
  }) : _handler = handler;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  /// Default policy when subscribing without specifying one explicitly.
  final SubscriptionRecoveryPolicy defaultRecoveryPolicy;

  SubscriptionHandler? _handler;
  final Map<String, _ChannelRecord> _channels = <String, _ChannelRecord>{};
  final Map<String, Future<void>> _inFlightSubscribes =
      <String, Future<void>>{};
  bool _disposed = false;

  /// Number of currently tracked channels.
  int get activeChannelCount => _channels.values
      .where((c) => c.state == SubscriptionState.subscribed)
      .length;

  /// Updates the pluggable [SubscriptionHandler] at runtime.
  void setHandler(SubscriptionHandler? handler) {
    _handler = handler;
  }

  /// Immutable list of all tracked channel snapshots.
  List<ChannelSubscriptionInfo> get subscriptions => _channels.values
      .map(
        (record) => ChannelSubscriptionInfo(
          channel: record.channel,
          state: record.state,
          recoveryPolicy: record.recoveryPolicy,
          subscriberCount: record.refCount,
          parameters: Map<String, Object?>.unmodifiable(record.parameters),
          lastError: record.lastError,
        ),
      )
      .toList(growable: false);

  /// Current state of [channel], or [SubscriptionState.unsubscribed].
  SubscriptionState stateOf(String channel) =>
      _channels[channel]?.state ?? SubscriptionState.unsubscribed;

  /// Subscribes to logical [channel] while preventing duplicate server joins.
  Future<ChannelHandle> subscribe(
    String channel, {
    required bool Function() isConnected,
    Map<String, Object?> parameters = const <String, Object?>{},
    SubscriptionRecoveryPolicy? recoveryPolicy,
  }) async {
    if (_disposed) {
      throw const DisposedException();
    }
    final policy = recoveryPolicy ?? defaultRecoveryPolicy;
    final existing = _channels[channel];

    if (existing != null) {
      existing.refCount += 1;
      existing.parameters = Map<String, Object?>.from(parameters);
      existing.recoveryPolicy = policy;

      if (existing.state == SubscriptionState.subscribed ||
          existing.state == SubscriptionState.subscribing) {
        return ChannelHandle._(
          channel: channel,
          events: existing.controller.stream,
          onUnsubscribe: () =>
              _releaseHandle(channel, isConnected: isConnected()),
        );
      }
    }

    final record = existing ??
        (_channels[channel] = _ChannelRecord(
          channel: channel,
          recoveryPolicy: policy,
          parameters: Map<String, Object?>.from(parameters),
        )..refCount = 1);

    if (isConnected() && _handler != null) {
      await _performSubscribe(record, isRestore: false);
    } else if (_handler == null) {
      // Logical-only channel mode (no server room protocol required).
      record.state = SubscriptionState.subscribed;
      diagnostics.recordEvent(
        DiagnosticEventType.channelSubscribed,
        component: 'channels',
        message: 'Subscribed to logical channel "$channel".',
        attributes: <String, Object?>{'channel': channel},
      );
    } else {
      // Deferred until connection is established and session recovery restores.
      record.state = SubscriptionState.unsubscribed;
    }

    return ChannelHandle._(
      channel: channel,
      events: record.controller.stream,
      onUnsubscribe: () => _releaseHandle(channel, isConnected: isConnected()),
    );
  }

  Future<void> _performSubscribe(
    _ChannelRecord record, {
    required bool isRestore,
  }) {
    final inFlight = _inFlightSubscribes[record.channel];
    if (inFlight != null) {
      return inFlight;
    }

    final completer = Completer<void>();
    final future = completer.future;
    _inFlightSubscribes[record.channel] = future;

    unawaited(
      () async {
        record.state = isRestore
            ? SubscriptionState.restoring
            : SubscriptionState.subscribing;
        record.lastError = null;
        diagnostics.recordEvent(
          DiagnosticEventType.channelSubscribing,
          level: DiagnosticLevel.debug,
          component: 'channels',
          message: '${isRestore ? 'Restoring' : 'Subscribing to'} channel '
              '"${record.channel}".',
          attributes: <String, Object?>{
            'channel': record.channel,
            'isRestore': isRestore,
          },
        );

        try {
          await _handler?.subscribe(
            record.channel,
            parameters: record.parameters,
            isRestore: isRestore,
          );
          record.state = SubscriptionState.subscribed;
          diagnostics.recordEvent(
            isRestore
                ? DiagnosticEventType.channelRestored
                : DiagnosticEventType.channelSubscribed,
            component: 'channels',
            message: '${isRestore ? 'Restored' : 'Subscribed to'} channel '
                '"${record.channel}".',
            attributes: <String, Object?>{
              'channel': record.channel,
              'isRestore': isRestore,
            },
          );
          completer.complete();
        } catch (error, stackTrace) {
          final normalized = RealtimeError.fromObject(
            error,
            stackTrace: stackTrace,
            fallbackCategory: RealtimeErrorCategory.temporary,
            contextMessage:
                'Failed to ${isRestore ? 'restore' : 'subscribe to'} channel '
                '"${record.channel}".',
          );
          record.state = SubscriptionState.failed;
          record.lastError = normalized;
          diagnostics.recordError(
            normalized,
            component: 'channels',
            type: DiagnosticEventType.channelError,
          );
          completer.completeError(normalized, stackTrace);
        } finally {
          if (identical(_inFlightSubscribes[record.channel], future)) {
            unawaited(_inFlightSubscribes.remove(record.channel));
          }
        }
      }(),
    );

    return future;
  }

  Future<void> _releaseHandle(
    String channel, {
    required bool isConnected,
  }) async {
    final record = _channels[channel];
    if (record == null) {
      return;
    }
    record.refCount -= 1;
    if (record.refCount > 0) {
      return;
    }
    await unsubscribe(channel, isConnected: isConnected);
  }

  /// Explicitly unsubscribes all handles and leaves [channel].
  Future<void> unsubscribe(
    String channel, {
    required bool isConnected,
  }) async {
    final record = _channels.remove(channel);
    if (record == null) {
      return;
    }

    if (isConnected &&
        _handler != null &&
        record.state == SubscriptionState.subscribed) {
      record.state = SubscriptionState.unsubscribing;
      try {
        await _handler!.unsubscribe(channel);
      } catch (error, stackTrace) {
        diagnostics.recordError(
          RealtimeError.fromObject(
            error,
            stackTrace: stackTrace,
            contextMessage: 'Failed to unsubscribe from channel "$channel".',
          ),
          component: 'channels',
          type: DiagnosticEventType.channelError,
        );
      }
    }

    record.state = SubscriptionState.unsubscribed;
    await record.controller.close();
    diagnostics.recordEvent(
      DiagnosticEventType.channelUnsubscribed,
      component: 'channels',
      message: 'Unsubscribed from channel "$channel".',
      attributes: <String, Object?>{'channel': channel},
    );
  }

  /// Routes an inbound envelope to its logical channel stream, if registered.
  void dispatch(TransportEnvelope envelope) {
    final channel = envelope.channel;
    if (channel == null) {
      return;
    }
    final record = _channels[channel];
    if (record != null && !record.controller.isClosed) {
      record.controller.add(envelope);
    }
  }

  /// Applies disconnect policies to active subscriptions.
  Future<void> handleDisconnected() async {
    final toDrop = <String>[];
    for (final record in _channels.values) {
      switch (record.recoveryPolicy) {
        case SubscriptionRecoveryPolicy.autoRestore:
          // Keep registration intact so SessionRecoveryCoordinator can restore it.
          if (record.state == SubscriptionState.subscribed) {
            record.state = SubscriptionState.unsubscribed;
          }
        case SubscriptionRecoveryPolicy.manual:
          record.state = SubscriptionState.unsubscribed;
        case SubscriptionRecoveryPolicy.dropOnDisconnect:
          toDrop.add(record.channel);
      }
    }
    for (final channel in toDrop) {
      final record = _channels.remove(channel);
      await record?.controller.close();
    }
  }

  /// Restores all channels whose recovery policy is [SubscriptionRecoveryPolicy.autoRestore].
  ///
  /// Returns the count of successfully restored channels and any per-channel errors.
  Future<({int restoredCount, Map<String, RealtimeError> errors})> restoreAll({
    bool continueOnFailure = true,
  }) async {
    final errors = <String, RealtimeError>{};
    var restoredCount = 0;
    final eligible = _channels.values
        .where(
          (record) =>
              record.recoveryPolicy == SubscriptionRecoveryPolicy.autoRestore &&
              record.state != SubscriptionState.subscribed,
        )
        .toList(growable: false);

    for (final record in eligible) {
      if (_handler == null) {
        record.state = SubscriptionState.subscribed;
        restoredCount += 1;
        diagnostics.recordEvent(
          DiagnosticEventType.channelRestored,
          component: 'channels',
          message: 'Restored logical channel "${record.channel}".',
          attributes: <String, Object?>{'channel': record.channel},
        );
        continue;
      }
      try {
        await _performSubscribe(record, isRestore: true);
        restoredCount += 1;
      } catch (error) {
        final normalized = RealtimeError.fromObject(error);
        errors[record.channel] = normalized;
        if (!continueOnFailure) {
          rethrow;
        }
      }
    }
    return (restoredCount: restoredCount, errors: errors);
  }

  /// Disposes all channel stream controllers idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    final records = _channels.values.toList(growable: false);
    _channels.clear();
    for (final record in records) {
      await record.controller.close();
    }
  }
}
