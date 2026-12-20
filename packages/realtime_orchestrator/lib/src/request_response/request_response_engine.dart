import 'dart:async';
import 'dart:collection';

import '../core/clock.dart';
import '../core/config.dart';
import '../core/errors.dart';
import '../core/models.dart';
import '../diagnostics/diagnostics.dart';
import '../diagnostics/logger.dart';
import '../transport/realtime_transport.dart';
import '../transport/transport_capabilities.dart';
import 'cancel_token.dart';

final class _TerminalEntry {
  _TerminalEntry({
    required this.terminalState,
    required this.completedAt,
  });

  final RequestLifecycleState terminalState;
  final DateTime completedAt;
}

final class _PendingRequest {
  _PendingRequest({
    required this.id,
    required this.event,
    required this.envelope,
    required this.createdAt,
    required this.timeout,
    required this.recoveryPolicy,
    required this.idempotent,
    required this.isCompleted,
    required this.completeDecoded,
    required this.completeError,
    required this.decode,
    required this.dispatch,
    this.idempotencyKey,
    this.channel,
    this.metadata = const <String, Object?>{},
  });

  final String id;
  final String event;
  final TransportEnvelope envelope;
  final DateTime createdAt;
  final Duration timeout;
  final RequestRecoveryPolicy recoveryPolicy;
  final bool idempotent;
  final String? idempotencyKey;
  final String? channel;
  final Map<String, Object?> metadata;
  final bool Function() isCompleted;
  final void Function(Object? value) completeDecoded;
  final void Function(Object error, [StackTrace? stackTrace]) completeError;
  final Object? Function(Object? raw) decode;
  final Future<void> Function(TransportEnvelope envelope) dispatch;

  RequestLifecycleState state = RequestLifecycleState.created;
  DateTime? sentAt;
  DateTime? completedAt;
  RealtimeError? error;
  Timer? timeoutTimer;
  void Function()? removeCancelListener;
  bool disconnectedWhilePending = false;

  RequestRecord toRecord() => RequestRecord(
        id: id,
        event: event,
        state: state,
        createdAt: createdAt,
        timeout: timeout,
        recoveryPolicy: recoveryPolicy,
        idempotent: idempotent,
        idempotencyKey: idempotencyKey,
        channel: channel,
        metadata: metadata,
        sentAt: sentAt,
        completedAt: completedAt,
        error: error,
      );
}

/// Transport-independent request-response correlation engine.
///
/// Guarantees a predictable request lifecycle:
/// `created -> pending -> completed | failed | timedOut | cancelled`.
///
/// Handles both native transport ACKs (e.g., Socket.IO `emitWithAck`) and
/// application-level correlation envelopes (e.g., WebSocket JSON RPC framing),
/// while protecting against late responses, duplicate responses, unbounded
/// pending registries, and unsafe blind replays.
final class RequestResponseEngine {
  /// Creates a [RequestResponseEngine].
  RequestResponseEngine({
    required this.config,
    required this.clock,
    required this.idGenerator,
    required this.diagnostics,
  });

  /// Request engine configuration.
  final RequestConfig config;

  /// Clock used for timeouts and timestamps.
  final RealtimeClock clock;

  /// Correlation ID generator.
  final IdGenerator idGenerator;

  /// Diagnostics sink.
  final DiagnosticsManager diagnostics;

  final Map<String, _PendingRequest> _pending = <String, _PendingRequest>{};
  final LinkedHashMap<String, _TerminalEntry> _terminalIds =
      LinkedHashMap<String, _TerminalEntry>();
  final StreamController<RequestRecord> _lifecycleController =
      StreamController<RequestRecord>.broadcast();

  bool _disposed = false;

  /// Number of currently pending requests.
  int get pendingCount => _pending.length;

  /// Snapshots of all currently pending requests.
  List<RequestRecord> get pendingRequests =>
      _pending.values.map((r) => r.toRecord()).toList(growable: false);

  /// Broadcast stream of request lifecycle transitions.
  Stream<RequestRecord> get lifecycleStream => _lifecycleController.stream;

  /// Sends a correlated request and resolves with a decoded [T] response.
  Future<T> sendRequest<T>({
    required String event,
    required Object? payload,
    required RealtimeTransport transport,
    required bool isConnected,
    required Future<void> Function(TransportEnvelope envelope)
        sendCorrelatedEnvelope,
    String? channel,
    T Function(Object? raw)? decoder,
    Duration? timeout,
    Map<String, Object?> metadata = const <String, Object?>{},
    CancelToken? cancelToken,
    RequestRecoveryPolicy? recoveryPolicy,
    bool idempotent = false,
    String? idempotencyKey,
    String? correlationId,
  }) async {
    if (_disposed) {
      throw const DisposedException();
    }

    final capabilities = transport.capabilities;
    final effectiveId = correlationId ?? idGenerator.nextId(prefix: 'req');
    final effectiveTimeout = timeout ?? config.defaultTimeout;
    final effectivePolicy = recoveryPolicy ?? config.defaultRecoveryPolicy;

    // Validate transport capability — never assume every WebSocket server
    // supports request-response automatically.
    if (config.requireExplicitCorrelationSupport &&
        !capabilities.supportsRequestResponse) {
      throw TransportCapabilityException(
        capability: 'supportsNativeAck | supportsApplicationCorrelation',
        transportName: transport.name,
        message: 'Transport "${transport.name}" does not declare native ACK or '
            'application-level correlation support. Enable a correlation '
            'protocol or disable requireExplicitCorrelationSupport if your '
            'server handles correlated envelopes.',
      );
    }

    if (!isConnected) {
      throw RequestException(
        requestId: effectiveId,
        category: RealtimeErrorCategory.invalidState,
        message: 'Cannot send request "$event" while disconnected.',
        transportName: transport.name,
      );
    }

    if (cancelToken?.isCancelled ?? false) {
      throw RequestException(
        requestId: effectiveId,
        category: RealtimeErrorCategory.cancelled,
        message: 'Request "$event" was cancelled before dispatch'
            '${cancelToken?.reason != null ? ': ${cancelToken!.reason}' : '.'}',
      );
    }

    if (_pending.length >= config.maxPendingRequests) {
      throw RequestException(
        requestId: effectiveId,
        category: RealtimeErrorCategory.delivery,
        code: 'max_pending_requests_exceeded',
        message:
            'Pending request limit (${config.maxPendingRequests}) reached.',
        isRetryable: true,
      );
    }

    if (_pending.containsKey(effectiveId)) {
      throw RequestException(
        requestId: effectiveId,
        category: RealtimeErrorCategory.configuration,
        code: 'duplicate_correlation_id',
        message: 'Duplicate pending correlation ID "$effectiveId".',
      );
    }

    final now = clock.now();
    final envelope = TransportEnvelope(
      event: event,
      payload: payload,
      channel: channel,
      correlationId: effectiveId,
      idempotencyKey: idempotencyKey,
      metadata: <String, Object?>{
        ...metadata,
        'requestId': effectiveId,
      },
      isRequest: true,
      expectAck: capabilities.supportsNativeAck,
      timestamp: now,
    );

    final completer = Completer<T>();

    Future<void> dispatchEnvelope(TransportEnvelope outbound) async {
      if (capabilities.supportsNativeAck) {
        final ackResult = await transport.sendRequestWithAck(
          outbound,
          timeout: effectiveTimeout,
        );
        if (ackResult.isError) {
          failRequest(
            effectiveId,
            ackResult.error ??
                RequestException(
                  requestId: effectiveId,
                  category: RealtimeErrorCategory.protocol,
                  message:
                      'Server returned an error acknowledgement for "$event".',
                  transportName: transport.name,
                ),
          );
        } else {
          handleResponse(
            correlationId: effectiveId,
            payload: ackResult.payload,
          );
        }
      } else {
        await sendCorrelatedEnvelope(outbound);
      }
    }

    final pending = _PendingRequest(
      id: effectiveId,
      event: event,
      envelope: envelope,
      createdAt: now,
      timeout: effectiveTimeout,
      recoveryPolicy: effectivePolicy,
      idempotent: idempotent,
      idempotencyKey: idempotencyKey,
      channel: channel,
      metadata: Map<String, Object?>.unmodifiable(metadata),
      isCompleted: () => completer.isCompleted,
      decode: (raw) => decoder != null ? decoder(raw) : raw as T,
      completeDecoded: (value) {
        if (!completer.isCompleted) {
          completer.complete(value as T);
        }
      },
      completeError: (error, [stackTrace]) {
        if (!completer.isCompleted) {
          completer.completeError(error, stackTrace);
        }
      },
      dispatch: dispatchEnvelope,
    );

    _pending[effectiveId] = pending;
    diagnostics.incrementRequestsCreated();
    _emitLifecycle(pending.toRecord(), DiagnosticEventType.requestCreated);

    if (cancelToken != null) {
      pending.removeCancelListener = cancelToken.addListener((reason) {
        cancelRequest(effectiveId, reason: reason);
      });
    }

    pending.state = RequestLifecycleState.pending;
    pending.sentAt = clock.now();
    _emitLifecycle(pending.toRecord(), null);

    pending.timeoutTimer = clock.createTimer(effectiveTimeout, () {
      _timeoutRequest(effectiveId);
    });

    unawaited(
      dispatchEnvelope(envelope).catchError((Object error, StackTrace stack) {
        final normalized = RealtimeError.fromObject(
          error,
          stackTrace: stack,
          fallbackCategory: RealtimeErrorCategory.temporary,
          transportName: transport.name,
        );
        // If disconnect reconciliation already marked this idempotent request to
        // wait/replay after reconnect, ignore a transient send error from the
        // race window of that same disconnect.
        if (pending.disconnectedWhilePending && normalized.retryable) {
          return;
        }
        failRequest(effectiveId, normalized);
      }),
    );

    return completer.future;
  }

  /// Processes an incoming correlated response envelope.
  ///
  /// Returns `true` if the envelope matched a pending request, `false` if it
  /// was late, duplicate, or unknown.
  bool handleResponseEnvelope(TransportEnvelope envelope) {
    final id = envelope.correlationId;
    if (id == null) {
      return false;
    }
    if (envelope.isErrorResponse) {
      final error = envelope.error ??
          RequestException(
            requestId: id,
            category: RealtimeErrorCategory.unknown,
            message: 'Server returned an error response for "$id".',
          );
      return failRequest(id, error);
    }
    return handleResponse(correlationId: id, payload: envelope.payload);
  }

  /// Completes a pending request with [payload], enforcing duplicate and late
  /// response protection.
  bool handleResponse({
    required String correlationId,
    required Object? payload,
  }) {
    final pending = _pending[correlationId];
    if (pending == null) {
      _classifyUnmatchedResponse(correlationId);
      return false;
    }

    final Object? decoded;
    try {
      decoded = pending.decode(payload);
    } catch (error, stackTrace) {
      failRequest(
        correlationId,
        RequestException(
          requestId: correlationId,
          category: RealtimeErrorCategory.protocol,
          code: 'response_decode_error',
          message:
              'Failed to decode response for request "${pending.event}": $error',
          cause: error,
          stackTrace: stackTrace,
        ),
      );
      return true;
    }

    _pending.remove(correlationId);
    _cleanupPending(pending);
    pending.state = RequestLifecycleState.completed;
    pending.completedAt = clock.now();
    _rememberTerminal(correlationId, RequestLifecycleState.completed);

    diagnostics.incrementRequestsCompleted();
    _emitLifecycle(pending.toRecord(), DiagnosticEventType.requestCompleted);

    pending.completeDecoded(decoded);
    return true;
  }

  /// Marks a pending request as failed if it has not already terminated.
  bool failRequest(String correlationId, RealtimeError error) {
    final pending = _pending.remove(correlationId);
    if (pending == null) {
      return false;
    }
    _cleanupPending(pending);
    pending.state = RequestLifecycleState.failed;
    pending.completedAt = clock.now();
    pending.error = error;
    _rememberTerminal(correlationId, RequestLifecycleState.failed);

    diagnostics.incrementRequestsFailed();
    _emitLifecycle(pending.toRecord(), DiagnosticEventType.requestFailed);

    pending.completeError(
      error is RequestException
          ? error
          : RequestException(
              requestId: correlationId,
              category: error.category,
              code: error.code,
              message: error.message,
              isRetryable: error.isRetryable,
              cause: error,
              stackTrace: error.stackTrace,
              transportName: error.transportName,
            ),
      error.stackTrace,
    );
    return true;
  }

  /// Cancels a single pending request by [correlationId].
  bool cancelRequest(String correlationId, {String? reason}) {
    final pending = _pending.remove(correlationId);
    if (pending == null) {
      return false;
    }
    _cleanupPending(pending);
    final error = RequestException(
      requestId: correlationId,
      category: RealtimeErrorCategory.cancelled,
      message: reason ?? 'Request "${pending.event}" was cancelled.',
    );
    pending.state = RequestLifecycleState.cancelled;
    pending.completedAt = clock.now();
    pending.error = error;
    _rememberTerminal(correlationId, RequestLifecycleState.cancelled);

    diagnostics.incrementRequestsCancelled();
    _emitLifecycle(pending.toRecord(), DiagnosticEventType.requestCancelled);

    pending.completeError(error);
    return true;
  }

  /// Cancels all currently pending requests.
  void cancelAll({String reason = 'All pending requests cancelled.'}) {
    final ids = _pending.keys.toList(growable: false);
    for (final id in ids) {
      cancelRequest(id, reason: reason);
    }
  }

  /// Marks pending requests according to their [RequestRecoveryPolicy] when a
  /// connection drops unexpectedly.
  void handleDisconnect({RealtimeError? cause}) {
    final snapshot = _pending.values.toList(growable: false);
    for (final pending in snapshot) {
      switch (pending.recoveryPolicy) {
        case RequestRecoveryPolicy.failOnDisconnect:
          failRequest(
            pending.id,
            RequestException(
              requestId: pending.id,
              category: RealtimeErrorCategory.temporary,
              code: 'connection_lost',
              message:
                  'Connection lost while request "${pending.event}" was pending.',
              cause: cause,
            ),
          );
        case RequestRecoveryPolicy.waitForReconnect:
          pending.disconnectedWhilePending = true;
        case RequestRecoveryPolicy.replayIfIdempotent:
          if (pending.idempotent && pending.idempotencyKey != null) {
            pending.disconnectedWhilePending = true;
          } else {
            // Never blindly replay requests that might already have executed
            // on the server without an idempotency guarantee.
            failRequest(
              pending.id,
              RequestException(
                requestId: pending.id,
                category: RealtimeErrorCategory.temporary,
                code: 'non_idempotent_disconnect',
                message: 'Request "${pending.event}" was not replayed after '
                    'disconnect because it is not marked idempotent with an '
                    'idempotencyKey.',
                cause: cause,
              ),
            );
          }
      }
    }
  }

  /// Reconciles pending requests after session recovery re-establishes the
  /// transport connection.
  Future<int> reconcileAfterReconnect({
    required TransportCapabilities capabilities,
  }) async {
    var replayedCount = 0;
    final snapshot = _pending.values.toList(growable: false);

    for (final pending in snapshot) {
      if (!pending.disconnectedWhilePending) {
        continue;
      }
      pending.disconnectedWhilePending = false;

      if (pending.recoveryPolicy == RequestRecoveryPolicy.replayIfIdempotent &&
          pending.idempotent &&
          pending.idempotencyKey != null) {
        replayedCount += 1;
        diagnostics.recordEvent(
          DiagnosticEventType.messageReplayed,
          component: 'request_response',
          message:
              'Replaying idempotent request "${pending.event}" (${pending.id}).',
          attributes: <String, Object?>{
            'requestId': pending.id,
            'event': pending.event,
            'idempotencyKey': pending.idempotencyKey,
            'transportSupportsRequestResponse':
                capabilities.supportsRequestResponse,
          },
        );
        unawaited(
          pending.dispatch(pending.envelope).catchError(
            (Object error, StackTrace stack) {
              failRequest(
                pending.id,
                RealtimeError.fromObject(error, stackTrace: stack),
              );
            },
          ),
        );
      }
    }
    return replayedCount;
  }

  void _timeoutRequest(String correlationId) {
    final pending = _pending.remove(correlationId);
    if (pending == null) {
      return;
    }
    _cleanupPending(pending);
    final error = RequestException(
      requestId: correlationId,
      category: RealtimeErrorCategory.timeout,
      code: 'request_timeout',
      message: 'Request "${pending.event}" timed out after '
          '${pending.timeout.inMilliseconds}ms.',
      isRetryable: false,
    );
    pending.state = RequestLifecycleState.timedOut;
    pending.completedAt = clock.now();
    pending.error = error;
    _rememberTerminal(correlationId, RequestLifecycleState.timedOut);

    diagnostics.incrementRequestsTimedOut();
    _emitLifecycle(pending.toRecord(), DiagnosticEventType.requestTimedOut);

    pending.completeError(error);
  }

  void _classifyUnmatchedResponse(String correlationId) {
    _pruneTerminalEntries();
    final terminal = _terminalIds[correlationId];
    if (terminal == null) {
      diagnostics.incrementLateResponses();
      diagnostics.recordEvent(
        DiagnosticEventType.requestLateResponse,
        level: DiagnosticLevel.warning,
        component: 'request_response',
        message:
            'Received unmatched response for correlation ID "$correlationId".',
        attributes: <String, Object?>{'requestId': correlationId},
      );
      return;
    }

    if (terminal.terminalState == RequestLifecycleState.completed ||
        terminal.terminalState == RequestLifecycleState.failed) {
      diagnostics.incrementDuplicateResponses();
      diagnostics.recordEvent(
        DiagnosticEventType.requestDuplicateResponse,
        level: DiagnosticLevel.warning,
        component: 'request_response',
        message:
            'Ignored duplicate response for already-${terminal.terminalState.name} '
            'request "$correlationId".',
        attributes: <String, Object?>{
          'requestId': correlationId,
          'previousState': terminal.terminalState.name,
        },
      );
    } else {
      diagnostics.incrementLateResponses();
      diagnostics.recordEvent(
        DiagnosticEventType.requestLateResponse,
        level: DiagnosticLevel.warning,
        component: 'request_response',
        message:
            'Ignored late response for ${terminal.terminalState.name} request '
            '"$correlationId".',
        attributes: <String, Object?>{
          'requestId': correlationId,
          'previousState': terminal.terminalState.name,
        },
      );
    }
  }

  void _rememberTerminal(String id, RequestLifecycleState state) {
    _terminalIds[id] = _TerminalEntry(
      terminalState: state,
      completedAt: clock.now(),
    );
    while (_terminalIds.length > config.maxTrackedCompletedIds) {
      _terminalIds.remove(_terminalIds.keys.first);
    }
    _pruneTerminalEntries();
  }

  void _pruneTerminalEntries() {
    final cutoff = clock.now().subtract(config.lateResponseRetention);
    while (_terminalIds.isNotEmpty) {
      final firstKey = _terminalIds.keys.first;
      final firstEntry = _terminalIds[firstKey]!;
      if (firstEntry.completedAt.isBefore(cutoff)) {
        _terminalIds.remove(firstKey);
      } else {
        break;
      }
    }
  }

  void _cleanupPending(_PendingRequest pending) {
    pending.timeoutTimer?.cancel();
    pending.timeoutTimer = null;
    pending.removeCancelListener?.call();
    pending.removeCancelListener = null;
  }

  void _emitLifecycle(RequestRecord record, DiagnosticEventType? diagType) {
    if (diagType != null) {
      diagnostics.recordEvent(
        diagType,
        level: record.error != null
            ? DiagnosticLevel.warning
            : DiagnosticLevel.debug,
        component: 'request_response',
        message:
            'Request "${record.event}" (${record.id}) -> ${record.state.name}.',
        attributes: <String, Object?>{
          'requestId': record.id,
          'event': record.event,
          'state': record.state.name,
          if (record.duration != null)
            'durationMs': record.duration!.inMilliseconds,
        },
        error: record.error,
      );
    }
    if (!_lifecycleController.isClosed) {
      _lifecycleController.add(record);
    }
  }

  /// Cancels all pending requests and closes streams idempotently.
  Future<void> dispose() async {
    if (_disposed) {
      return;
    }
    _disposed = true;
    cancelAll(reason: 'RequestResponseEngine disposed.');
    _terminalIds.clear();
    await _lifecycleController.close();
  }
}
