import 'dart:async';

import '../auth/auth_lifecycle_manager.dart';
import '../auth/auth_provider.dart';
import '../channels/channel_subscription_manager.dart';
import '../connection/connection_lifecycle_manager.dart';
import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../delivery/message_delivery_engine.dart';
import '../delivery/message_store.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import '../events/event_router.dart';
import '../heartbeat/heartbeat_monitor.dart';
import '../middleware/interceptors.dart';
import '../middleware/middleware_pipeline.dart';
import '../reconnection/reconnection_engine.dart';
import '../reconnection/retry_strategy.dart';
import '../recovery/session_recovery_coordinator.dart';
import '../request_response/cancel_token.dart';
import '../request_response/request_response_engine.dart';
import '../transport/realtime_transport.dart';
import '../transport/transport_capabilities.dart';

/// Primary orchestration entry point coordinating connection lifecycle,
/// adaptive reconnection, heartbeats, request-response correlation,
/// policy-based delivery, typed event routing, logical channels,
/// authentication, middleware, interceptors, session recovery, and diagnostics.
final class RealtimeClient {
  /// Creates a [RealtimeClient] bound to [transport] and [config].
  ///
  /// Throws [ConfigurationException] if [transport] advertises
  /// `managesOwnReconnection == true`, because native transport retry loops
  /// would compete with the orchestration reconnection engine.
  RealtimeClient({
    required this.transport,
    required this.config,
    AuthProvider? authProvider,
    MessageStore? messageStore,
    SubscriptionHandler? subscriptionHandler,
    RetryStrategy? retryStrategy,
    RealtimeLogger? logger,
    RealtimeClock? clock,
    IdGenerator? idGenerator,
    bool enablePayloadValidationMiddleware = true,
  })  : _clock = clock ?? const SystemClock(),
        _idGenerator = idGenerator ?? DefaultIdGenerator() {
    if (transport.capabilities.managesOwnReconnection) {
      throw ConfigurationException(
        transportName: transport.name,
        code: 'competing_reconnection',
        message: 'Transport "${transport.name}" must disable its own automatic '
            'reconnection loop before being used with RealtimeClient.',
      );
    }

    diagnostics = DiagnosticsManager(
      config: config.diagnostics,
      clock: _clock,
      clientId: config.clientId,
      logger: logger,
    );

    _connection = ConnectionLifecycleManager(
      clock: _clock,
      diagnostics: diagnostics,
    );

    _reconnection = ReconnectionEngine(
      config: config.reconnect,
      clock: _clock,
      diagnostics: diagnostics,
      retryStrategy: retryStrategy,
    );

    _heartbeat = HeartbeatMonitor(
      config: config.heartbeat,
      clock: _clock,
      diagnostics: diagnostics,
    );

    _auth = AuthLifecycleManager(
      clock: _clock,
      diagnostics: diagnostics,
      provider: authProvider,
    );

    _events = EventRouter(diagnostics: diagnostics);

    _channels = ChannelSubscriptionManager(
      diagnostics: diagnostics,
      defaultRecoveryPolicy: config.defaultChannelRecoveryPolicy,
      handler: subscriptionHandler,
    );

    _requests = RequestResponseEngine(
      config: config.request,
      clock: _clock,
      idGenerator: _idGenerator,
      diagnostics: diagnostics,
    );

    _delivery = MessageDeliveryEngine(
      config: config.delivery,
      clock: _clock,
      idGenerator: _idGenerator,
      diagnostics: diagnostics,
      store: messageStore,
    );

    _middleware = MiddlewarePipeline(diagnostics: diagnostics);
    if (enablePayloadValidationMiddleware) {
      _middleware.add(
        MessageValidationMiddleware(limits: config.payloadLimits),
      );
    }

    _interceptors = InterceptorChain();

    _recovery = SessionRecoveryCoordinator(
      config: config.recovery,
      clock: _clock,
      diagnostics: diagnostics,
      authManager: _auth,
    );

    _bindTransportListeners();
  }

  /// Active transport adapter.
  final RealtimeTransport transport;

  /// Root client configuration.
  final RealtimeConfig config;

  final RealtimeClock _clock;
  final IdGenerator _idGenerator;

  /// Central diagnostics and observability manager.
  late final DiagnosticsManager diagnostics;

  late final ConnectionLifecycleManager _connection;
  late final ReconnectionEngine _reconnection;
  late final HeartbeatMonitor _heartbeat;
  late final AuthLifecycleManager _auth;
  late final EventRouter _events;
  late final ChannelSubscriptionManager _channels;
  late final RequestResponseEngine _requests;
  late final MessageDeliveryEngine _delivery;
  late final MiddlewarePipeline _middleware;
  late final InterceptorChain _interceptors;
  late final SessionRecoveryCoordinator _recovery;

  StreamSubscription<TransportEnvelope>? _incomingSub;
  StreamSubscription<TransportDisconnectEvent>? _disconnectSub;
  StreamSubscription<RealtimeError>? _errorSub;
  StreamSubscription<TransportHeartbeatEvent>? _heartbeatSub;

  bool _disposed = false;
  bool _manualDisconnectInProgress = false;
  bool _heartbeatDisconnectInProgress = false;

  /// Capabilities declared by the active transport adapter.
  TransportCapabilities get capabilities => transport.capabilities;

  /// Current explicit connection lifecycle state.
  RealtimeConnectionState get connectionState => _connection.state;

  /// Whether the client is currently connected.
  bool get isConnected => _connection.isConnected;

  /// Whether this client has been disposed.
  bool get isDisposed => _disposed;

  /// Stream of connection state transitions.
  Stream<RealtimeConnectionState> get connectionStates =>
      _connection.stateStream;

  /// Stream of detailed connection transition records.
  Stream<ConnectionStateChange> get connectionChanges => _connection.changes;

  /// Stream of session recovery lifecycle events.
  Stream<RecoveryEvent> get recoveryEvents => _recovery.events;

  /// Stream of redacted structured diagnostic events.
  Stream<DiagnosticEvent> get diagnosticEvents => diagnostics.stream;

  /// Stream of heartbeat health updates.
  Stream<HeartbeatStatus> get heartbeatStatus => _heartbeat.statusStream;

  /// Stream of request lifecycle transitions.
  Stream<RequestRecord> get requestLifecycle => _requests.lifecycleStream;

  /// Stream of outbound delivery status notifications.
  Stream<DeliveryStatusEvent> get deliveryEvents => _delivery.statusStream;

  /// Reconnection engine metrics snapshot.
  ReconnectionMetrics get reconnectionMetrics => _reconnection.metrics;

  /// Unified health snapshot summarizing live communication status.
  HealthSnapshot get healthSnapshot => diagnostics.buildHealthSnapshot(
        connectionState: _connection.state,
        connectionHealth: _heartbeat.health,
        reconnectAttempts: _reconnection.totalAttempts,
        pendingRequests: _requests.pendingCount,
        queueSize: _delivery.queueSize,
        queueCapacity: _delivery.queueCapacity,
        activeSubscriptions: _channels.activeChannelCount,
      );

  /// Full metrics snapshot for exporters and dashboards.
  MetricsSnapshot metricsSnapshot() => diagnostics.metricsSnapshot();

  /// Active logical channel subscriptions.
  List<ChannelSubscriptionInfo> get subscriptions => _channels.subscriptions;

  /// Current queued outbound messages snapshot.
  QueueSnapshot inspectQueue() => _delivery.inspectQueue();

  /// Active pending request records.
  List<RequestRecord> get pendingRequests => _requests.pendingRequests;

  /// Event router subscription and dispatch metrics snapshot.
  EventSubscriptionSnapshot get eventMetrics => _events.snapshot;

  void _bindTransportListeners() {
    _incomingSub = transport.incoming.listen(
      (envelope) => unawaited(_handleIncoming(envelope)),
      onError: (Object error, StackTrace stack) {
        final normalized = RealtimeError.fromObject(
          error,
          stackTrace: stack,
          transportName: transport.name,
        );
        diagnostics.recordError(normalized, component: 'transport');
      },
    );

    _disconnectSub = transport.disconnects.listen(
      (event) => unawaited(_handleTransportDisconnect(event)),
    );

    _errorSub = transport.errors.listen((error) {
      diagnostics.recordError(error, component: 'transport');
      if (error.category == RealtimeErrorCategory.authentication) {
        unawaited(_auth.handleUnauthorized(error));
      }
    });

    _heartbeatSub = transport.heartbeats.listen((event) {
      _heartbeat.recordTransportHeartbeat(
        event,
        onUnhealthy: _handleUnhealthyHeartbeat,
      );
    });
  }

  /// Establishes the connection, preventing duplicate concurrent connects.
  Future<void> connect() async {
    _ensureNotDisposed();
    if (_connection.state == RealtimeConnectionState.connected) {
      return;
    }

    _reconnection.cancel(reason: 'manual_connect');
    _recovery.cancel(reason: 'manual_connect');
    _connection.clearIntentionalDisconnect();

    await _delivery.initialize();

    return _connection.runExclusiveConnect(() async {
      if (_disposed || _connection.state == RealtimeConnectionState.connected) {
        return;
      }

      _connection.transitionTo(
        RealtimeConnectionState.connecting,
        reason: 'connect_requested',
      );
      diagnostics.recordEvent(
        DiagnosticEventType.connectionAttempt,
        component: 'client',
        message: 'Connecting to ${config.endpoint} via ${transport.name}.',
        attributes: <String, Object?>{
          'transport': transport.name,
          'attempt': _connection.connectionAttemptCount,
        },
      );

      try {
        final credentials = await _auth.prepareCredentials(isReconnect: false);
        await _connectTransport(credentials: credentials, isReconnect: false);

        _connection.transitionTo(
          RealtimeConnectionState.connected,
          reason: 'transport_connected',
        );
        _reconnection.markSucceeded();
        _startHeartbeat();

        diagnostics.recordEvent(
          DiagnosticEventType.connectionSucceeded,
          component: 'client',
          message: 'Connected via ${transport.name}.',
          attributes: <String, Object?>{
            'transport': transport.name,
          },
        );

        // Restore any subscriptions registered prior to connecting and replay
        // eligible persisted/buffered messages.
        if (config.recovery.restoreSubscriptions) {
          await _channels.restoreAll(
            continueOnFailure: config.recovery.continueOnSubscriptionFailure,
          );
        }
        if (config.delivery.replayOnReconnect) {
          await _replayQueuedMessages();
        }
      } catch (error, stackTrace) {
        final normalized = RealtimeError.fromObject(
          error,
          stackTrace: stackTrace,
          fallbackCategory: RealtimeErrorCategory.temporary,
          transportName: transport.name,
        );
        diagnostics.incrementFailedConnections();
        diagnostics.recordError(
          normalized,
          component: 'client',
          type: DiagnosticEventType.connectionFailed,
        );

        if (normalized.category == RealtimeErrorCategory.authentication) {
          await _auth.handleUnauthorized(normalized);
        }

        if (_connection.state == RealtimeConnectionState.connecting) {
          _connection.transitionTo(
            RealtimeConnectionState.failed,
            reason: 'connect_failed',
            error: normalized,
          );
        }
        rethrow;
      }
    });
  }

  Future<void> _connectTransport({
    required AuthCredentials? credentials,
    required bool isReconnect,
  }) async {
    final request = TransportConnectionRequest(
      endpoint: config.endpoint,
      timeout: config.connectTimeout,
      headers: config.headers,
      queryParameters: config.queryParameters,
      credentials: credentials,
      transportOptions: config.transportOptions,
      isReconnect: isReconnect,
    );

    await transport.connect(request).timeout(
          config.connectTimeout,
          onTimeout: () => throw ConnectionException(
            category: RealtimeErrorCategory.timeout,
            code: 'connect_timeout',
            transportName: transport.name,
            message: 'Connection attempt timed out after '
                '${config.connectTimeout.inMilliseconds}ms.',
          ),
        );
  }

  /// Gracefully disconnects and suppresses automatic reconnection until
  /// [connect] or [reconnect] is called manually.
  Future<void> disconnect({int? code, String? reason}) async {
    if (_disposed) {
      return;
    }
    _connection.markIntentionalDisconnect();
    _reconnection.cancel(reason: reason ?? 'manual_disconnect');
    _recovery.cancel(reason: reason ?? 'manual_disconnect');
    _heartbeat.stop();

    return _connection.runExclusiveDisconnect(() async {
      if (_connection.state == RealtimeConnectionState.disconnected) {
        return;
      }
      _manualDisconnectInProgress = true;
      try {
        if (_connection.canTransition(
          _connection.state,
          RealtimeConnectionState.disconnecting,
        )) {
          _connection.transitionTo(
            RealtimeConnectionState.disconnecting,
            reason: reason ?? 'manual_disconnect',
          );
        }

        await transport
            .disconnect(code: code, reason: reason)
            .timeout(config.disconnectTimeout, onTimeout: () {});

        _requests.handleDisconnect(
          cause: const ConnectionException(
            category: RealtimeErrorCategory.cancelled,
            code: 'manual_disconnect',
            isRetryable: false,
            message: 'Client disconnected intentionally.',
          ),
        );
        await _channels.handleDisconnected();

        if (_connection.canTransition(
          _connection.state,
          RealtimeConnectionState.disconnected,
        )) {
          _connection.transitionTo(
            RealtimeConnectionState.disconnected,
            reason: reason ?? 'manual_disconnect',
          );
        }
        diagnostics.recordEvent(
          DiagnosticEventType.disconnected,
          component: 'client',
          message: 'Disconnected intentionally.',
          attributes: <String, Object?>{
            if (code != null) 'code': code,
            if (reason != null) 'reason': reason,
          },
        );
      } finally {
        _manualDisconnectInProgress = false;
      }
    });
  }

  /// Manually triggers a reconnection/recovery cycle, clearing intentional
  /// disconnect protection.
  Future<void> reconnect(
      {ReconnectReason reason = ReconnectReason.manual}) async {
    _ensureNotDisposed();
    _connection.clearIntentionalDisconnect();
    _reconnection.cancel(reason: 'manual_reconnect');
    _heartbeat.stop();

    if (_connection.isConnected) {
      await disconnect(reason: 'manual_reconnect');
      _connection.clearIntentionalDisconnect();
    }

    await _executeRecoveryAttempt(attempt: 1, reason: reason);
  }

  /// Supplies a platform connectivity restoration hint to expedite pending
  /// reconnection attempts.
  void notifyNetworkRestored() {
    if (_disposed ||
        _connection.isConnected ||
        _connection.isIntentionalDisconnect) {
      return;
    }
    _reconnection.notifyNetworkRestored(
      onRetry: (attempt, reason) =>
          _executeRecoveryAttempt(attempt: attempt, reason: reason),
    );
  }

  /// Registers a typed listener for [event].
  EventSubscription on<T>(
    String event,
    void Function(T data) handler, {
    T Function(Object? raw)? decoder,
    bool Function(T data)? filter,
    T Function(T data)? transform,
  }) =>
      _events.on<T>(
        event,
        handler,
        decoder: decoder,
        filter: filter,
        transform: transform,
      );

  /// Returns a typed broadcast-like stream for [event].
  Stream<T> events<T>(
    String event, {
    T Function(Object? raw)? decoder,
    bool Function(T data)? filter,
    T Function(T data)? transform,
  }) =>
      _events.streamOf<T>(
        event,
        decoder: decoder,
        filter: filter,
        transform: transform,
      );

  /// Adds event-router middleware executed before listener dispatch.
  void addEventMiddleware(EventMiddleware middleware) =>
      _events.addMiddleware(middleware);

  /// Removes event-router middleware.
  bool removeEventMiddleware(EventMiddleware middleware) =>
      _events.removeMiddleware(middleware);

  /// Adds communication middleware to the ordered pipeline.
  MiddlewareHandle addMiddleware(RealtimeMiddleware middleware) =>
      _middleware.add(middleware);

  /// Removes communication middleware.
  bool removeMiddleware(RealtimeMiddleware middleware) =>
      _middleware.remove(middleware);

  /// Registers an outgoing request interceptor.
  void addRequestInterceptor(RequestInterceptor interceptor) =>
      _interceptors.addRequestInterceptor(interceptor);

  /// Removes an outgoing request interceptor.
  bool removeRequestInterceptor(RequestInterceptor interceptor) =>
      _interceptors.removeRequestInterceptor(interceptor);

  /// Registers an incoming response interceptor.
  void addResponseInterceptor(ResponseInterceptor interceptor) =>
      _interceptors.addResponseInterceptor(interceptor);

  /// Removes an incoming response interceptor.
  bool removeResponseInterceptor(ResponseInterceptor interceptor) =>
      _interceptors.removeResponseInterceptor(interceptor);

  /// Updates the active authentication provider.
  void setAuthProvider(AuthProvider? provider) => _auth.setProvider(provider);

  /// Updates authentication credentials directly (for external login flows).
  void updateCredentials(AuthCredentials? credentials) =>
      _auth.updateCredentials(credentials);

  /// Triggers an explicit credential refresh.
  Future<AuthCredentials?> refreshAuth({
    AuthRefreshReason reason = AuthRefreshReason.manual,
  }) =>
      _auth.refresh(reason);

  /// Sets or replaces the logical channel [SubscriptionHandler].
  void setSubscriptionHandler(SubscriptionHandler? handler) =>
      _channels.setHandler(handler);

  /// Subscribes to a logical channel with duplicate prevention and configurable
  /// recovery policy.
  Future<ChannelHandle> subscribe(
    String channel, {
    Map<String, Object?> parameters = const <String, Object?>{},
    SubscriptionRecoveryPolicy? recoveryPolicy,
  }) {
    _ensureNotDisposed();
    return _channels.subscribe(
      channel,
      isConnected: () => isConnected,
      parameters: parameters,
      recoveryPolicy: recoveryPolicy,
    );
  }

  /// Explicitly unsubscribes all handles from [channel].
  Future<void> unsubscribe(String channel) =>
      _channels.unsubscribe(channel, isConnected: isConnected);

  /// Sends a message governed by the selected [deliveryPolicy].
  Future<DeliveryReceipt> send(
    String event,
    Object? payload, {
    String? channel,
    DeliveryPolicy? deliveryPolicy,
    MessagePriority priority = MessagePriority.normal,
    Duration? ttl,
    String? idempotencyKey,
    Map<String, Object?> metadata = const <String, Object?>{},
    MessageRetryPolicy? retryPolicy,
    bool sensitive = false,
  }) {
    _ensureNotDisposed();
    return _delivery.submit(
      event: event,
      payload: payload,
      channel: channel,
      policy: deliveryPolicy,
      priority: priority,
      ttl: ttl,
      idempotencyKey: idempotencyKey,
      metadata: metadata,
      retryPolicy: retryPolicy,
      sensitive: sensitive,
      isConnected: () => isConnected,
      dispatch: _dispatchOutgoingEnvelope,
    );
  }

  /// Clears all queued and persisted outbound messages.
  Future<void> clearQueue() => _delivery.clearQueue();

  /// Triggers manual replay of eligible queued/persisted messages.
  Future<int> flushQueue() => _replayQueuedMessages();

  /// Sends a correlated request and awaits a typed response.
  Future<T> request<T>(
    String event,
    Object? payload, {
    String? channel,
    T Function(Object? raw)? decoder,
    Duration? timeout,
    Map<String, Object?> metadata = const <String, Object?>{},
    CancelToken? cancelToken,
    RequestRecoveryPolicy? recoveryPolicy,
    bool idempotent = false,
    String? idempotencyKey,
    String? correlationId,
  }) {
    _ensureNotDisposed();
    return _requests.sendRequest<T>(
      event: event,
      payload: payload,
      transport: transport,
      isConnected: isConnected,
      channel: channel,
      decoder: decoder,
      timeout: timeout,
      metadata: metadata,
      cancelToken: cancelToken,
      recoveryPolicy: recoveryPolicy,
      idempotent: idempotent,
      idempotencyKey: idempotencyKey,
      correlationId: correlationId,
      sendCorrelatedEnvelope: (envelope) async {
        final intercepted = await _interceptors.runRequest(envelope);
        await _dispatchOutgoingEnvelope(intercepted);
      },
    );
  }

  /// Cancels an in-flight request by correlation ID.
  bool cancelRequest(String requestId, {String? reason}) =>
      _requests.cancelRequest(requestId, reason: reason);

  /// Cancels all in-flight requests.
  void cancelAllRequests({String reason = 'Cancelled by caller.'}) =>
      _requests.cancelAll(reason: reason);

  Future<TransportSendResult> _dispatchOutgoingEnvelope(
    TransportEnvelope envelope,
  ) async {
    final context = MiddlewareContext(
      direction: MessageDirection.outgoing,
      envelope: envelope,
      startedAt: _clock.now(),
    );
    var result = const TransportSendResult();
    await _middleware.execute(context, (ctx) async {
      result = await transport.send(ctx.envelope);
    });
    return result;
  }

  Future<int> _replayQueuedMessages() {
    if (!isConnected) {
      return Future<int>.value(0);
    }
    return _delivery.replayQueued(
      isConnected: () => isConnected,
      dispatch: _dispatchOutgoingEnvelope,
      continueOnFailure: config.recovery.continueOnReplayFailure,
    );
  }

  Future<void> _handleIncoming(TransportEnvelope rawEnvelope) async {
    if (_disposed) {
      return;
    }
    diagnostics.incrementMessagesReceived();

    try {
      final context = MiddlewareContext(
        direction: MessageDirection.incoming,
        envelope: rawEnvelope,
        startedAt: _clock.now(),
      );

      await _middleware.execute(context, (ctx) async {
        final envelope = ctx.envelope;

        if (envelope.isResponse ||
            (envelope.correlationId != null && !envelope.isRequest)) {
          final processed = await _interceptors.runResponse(envelope);
          if (processed.isErrorResponse && processed.error != null) {
            final mappedError =
                await _interceptors.runError(processed, processed.error!);
            if (mappedError.category == RealtimeErrorCategory.authentication) {
              await _auth.handleUnauthorized(mappedError);
            }
            _requests.handleResponseEnvelope(
              processed.copyWith(error: mappedError),
            );
            return;
          }
          _requests.handleResponseEnvelope(processed);
          return;
        }

        _channels.dispatch(envelope);
        await _events.dispatch(envelope);
      });
    } catch (error, stackTrace) {
      diagnostics.recordError(
        RealtimeError.fromObject(
          error,
          stackTrace: stackTrace,
          transportName: transport.name,
        ),
        component: 'client.incoming',
      );
    }
  }

  Future<void> _handleTransportDisconnect(
    TransportDisconnectEvent event,
  ) async {
    if (_disposed ||
        _manualDisconnectInProgress ||
        _heartbeatDisconnectInProgress) {
      return;
    }
    _heartbeat.stop();

    final wasIntentional =
        event.wasIntentional || _connection.isIntentionalDisconnect;
    final cause = event.error;

    diagnostics.recordEvent(
      DiagnosticEventType.disconnected,
      level: wasIntentional ? DiagnosticLevel.info : DiagnosticLevel.warning,
      component: 'client',
      message: wasIntentional
          ? 'Transport disconnected intentionally.'
          : 'Transport disconnected unexpectedly'
              '${event.reason != null ? ': ${event.reason}' : '.'}',
      attributes: <String, Object?>{
        'wasIntentional': wasIntentional,
        if (event.code != null) 'code': event.code,
        if (event.reason != null) 'reason': event.reason,
      },
      error: cause,
    );

    _requests.handleDisconnect(cause: cause);
    await _channels.handleDisconnected();

    if (wasIntentional) {
      if (_connection.canTransition(
        _connection.state,
        RealtimeConnectionState.disconnected,
      )) {
        _connection.transitionTo(
          RealtimeConnectionState.disconnected,
          reason: event.reason ?? 'intentional_disconnect',
        );
      }
      return;
    }

    if (cause != null &&
        cause.category == RealtimeErrorCategory.authentication) {
      await _auth.handleUnauthorized(cause);
    }

    if (!config.reconnect.enabled || !config.recovery.enabled) {
      if (_connection.canTransition(
        _connection.state,
        RealtimeConnectionState.disconnected,
      )) {
        _connection.transitionTo(
          RealtimeConnectionState.disconnected,
          reason: event.reason ?? 'unexpected_disconnect',
          error: cause,
        );
      }
      return;
    }

    _scheduleReconnect(
      reason: ReconnectReason.unexpectedDisconnect,
      lastError: cause,
    );
  }

  void _handleUnhealthyHeartbeat(RealtimeError error) {
    if (_disposed || _connection.isIntentionalDisconnect) {
      return;
    }
    diagnostics.recordError(
      error,
      component: 'heartbeat',
      type: DiagnosticEventType.heartbeatHealthChanged,
    );
    if (!config.reconnect.enabled ||
        !config.reconnect.reconnectOnHeartbeatFailure) {
      return;
    }
    _heartbeat.stop();
    _heartbeatDisconnectInProgress = true;
    unawaited(
      transport
          .disconnect(code: 4000, reason: 'heartbeat_timeout')
          .catchError((_) {})
          .whenComplete(() => _heartbeatDisconnectInProgress = false),
    );
    _requests.handleDisconnect(cause: error);
    unawaited(_channels.handleDisconnected());
    _scheduleReconnect(
      reason: ReconnectReason.heartbeatTimeout,
      lastError: error,
    );
  }

  void _scheduleReconnect({
    required ReconnectReason reason,
    RealtimeError? lastError,
  }) {
    final scheduled = _reconnection.schedule(
      reason: reason,
      lastError: lastError,
      onRetry: (attempt, retryReason) => _executeRecoveryAttempt(
        attempt: attempt,
        reason: retryReason,
        cause: lastError,
      ),
    );

    if (scheduled) {
      if (_connection.canTransition(
        _connection.state,
        RealtimeConnectionState.reconnecting,
      )) {
        _connection.transitionTo(
          RealtimeConnectionState.reconnecting,
          reason: reason.name,
          error: lastError,
        );
      }
    } else if (_connection.canTransition(
      _connection.state,
      RealtimeConnectionState.failed,
    )) {
      _connection.transitionTo(
        RealtimeConnectionState.failed,
        reason: 'reconnect_aborted',
        error: lastError,
      );
    }
  }

  Future<void> _executeRecoveryAttempt({
    required int attempt,
    required ReconnectReason reason,
    RealtimeError? cause,
  }) async {
    if (_disposed || _connection.isIntentionalDisconnect) {
      return;
    }

    if (_connection.canTransition(
      _connection.state,
      RealtimeConnectionState.reconnecting,
    )) {
      _connection.transitionTo(
        RealtimeConnectionState.reconnecting,
        reason: reason.name,
        error: cause,
      );
    }

    final result = await _recovery.runRecovery(
      attempt: attempt,
      reason: reason,
      isIntentionalDisconnect: _connection.isIntentionalDisconnect,
      cause: cause,
      reconnect: (credentials) async {
        await _connectTransport(credentials: credentials, isReconnect: true);
        _connection.transitionTo(
          RealtimeConnectionState.connected,
          reason: 'reconnected',
        );
        _startHeartbeat();
      },
      restoreSubscriptions: () => _channels.restoreAll(
        continueOnFailure: config.recovery.continueOnSubscriptionFailure,
      ),
      replayMessages: () async {
        if (!config.delivery.replayOnReconnect) {
          return 0;
        }
        return _replayQueuedMessages();
      },
      reconcileRequests: () => _requests.reconcileAfterReconnect(
        capabilities: transport.capabilities,
      ),
    );

    if (_disposed || _connection.isIntentionalDisconnect) {
      return;
    }

    if (result.succeeded) {
      _reconnection.markSucceeded();
      return;
    }

    if (result.finalStage == RecoveryStage.cancelled) {
      return;
    }

    final failure = result.error;
    if (failure != null &&
        failure.category == RealtimeErrorCategory.authentication) {
      await _auth.handleUnauthorized(failure);
    }

    _scheduleReconnect(
      reason: ReconnectReason.connectionError,
      lastError: failure,
    );
  }

  void _startHeartbeat() {
    _heartbeat.start(
      capabilities: transport.capabilities,
      sendPing: (timeout) => transport.sendPing(timeout: timeout),
      onUnhealthy: _handleUnhealthyHeartbeat,
    );
  }

  void _ensureNotDisposed() {
    if (_disposed) {
      throw const DisposedException(
        message: 'RealtimeClient has already been disposed.',
      );
    }
  }

  /// Releases all timers, subscriptions, queues, streams, and transport
  /// resources idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    _connection.markIntentionalDisconnect();
    _reconnection.dispose();
    _recovery.cancel(reason: 'client_disposed');
    await _heartbeat.dispose();

    await _incomingSub?.cancel();
    await _disconnectSub?.cancel();
    await _errorSub?.cancel();
    await _heartbeatSub?.cancel();
    _incomingSub = null;
    _disconnectSub = null;
    _errorSub = null;
    _heartbeatSub = null;

    try {
      if (transport.isConnected) {
        await transport
            .disconnect(reason: 'client_disposed')
            .timeout(config.disconnectTimeout, onTimeout: () {});
      }
    } catch (_) {
      // Disposal must remain safe even if the underlying socket throws.
    }

    await _requests.dispose();
    await _delivery.dispose();
    await _channels.dispose();
    _events.clear();
    await _recovery.dispose();
    await _connection.dispose();
    await transport.dispose();
    await diagnostics.dispose();
  }
}
