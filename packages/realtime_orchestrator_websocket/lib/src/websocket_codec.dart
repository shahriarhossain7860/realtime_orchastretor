import 'dart:convert';

import 'package:realtime_orchestrator/realtime_orchestrator.dart';

import 'websocket_config.dart';

/// Encodes and decodes [TransportEnvelope] instances to/from WebSocket frames.
abstract interface class WebSocketEnvelopeCodec {
  /// Encodes an outbound [envelope] into a `String` or `List<int>` frame.
  Object encode(TransportEnvelope envelope);

  /// Decodes a raw inbound WebSocket frame into a [TransportEnvelope].
  TransportEnvelope decode(Object? rawFrame);
}

/// Default JSON envelope codec supporting events, logical channels,
/// idempotency keys, metadata, and optional request-response correlation.
final class JsonWebSocketEnvelopeCodec implements WebSocketEnvelopeCodec {
  /// Creates a [JsonWebSocketEnvelopeCodec].
  const JsonWebSocketEnvelopeCodec({
    this.config = const WebSocketTransportConfig(),
  });

  /// Codec field mapping configuration.
  final WebSocketTransportConfig config;

  @override
  Object encode(TransportEnvelope envelope) {
    final map = <String, Object?>{
      config.eventField: envelope.event,
      if (envelope.payload != null) config.payloadField: envelope.payload,
      if (envelope.channel != null) config.channelField: envelope.channel,
      if (envelope.correlationId != null)
        config.correlationIdField: envelope.correlationId,
      if (envelope.idempotencyKey != null)
        config.idempotencyKeyField: envelope.idempotencyKey,
      if (envelope.metadata.isNotEmpty) config.metadataField: envelope.metadata,
      config.typeField: envelope.isErrorResponse
          ? 'error'
          : envelope.isResponse
              ? 'response'
              : envelope.isRequest
                  ? 'request'
                  : 'event',
      if (envelope.error != null)
        config.errorField: <String, Object?>{
          'category': envelope.error!.category.name,
          if (envelope.error!.code != null) 'code': envelope.error!.code,
          'message': envelope.error!.message,
        },
      if (envelope.timestamp != null)
        'timestamp': envelope.timestamp!.toUtc().toIso8601String(),
    };
    return jsonEncode(map);
  }

  @override
  TransportEnvelope decode(Object? rawFrame) {
    if (rawFrame is List<int>) {
      return TransportEnvelope(
        event: 'binary',
        payload: rawFrame,
        timestamp: DateTime.now().toUtc(),
      );
    }

    if (rawFrame is! String) {
      throw RealtimeError(
        category: RealtimeErrorCategory.protocol,
        code: 'unsupported_frame_type',
        message: 'Unsupported WebSocket frame type: ${rawFrame.runtimeType}.',
        transportName: 'websocket',
      );
    }

    final Object? decoded;
    try {
      decoded = jsonDecode(rawFrame);
    } on FormatException catch (error, stackTrace) {
      throw RealtimeError(
        category: RealtimeErrorCategory.protocol,
        code: 'invalid_json',
        message: 'Received malformed JSON WebSocket frame.',
        cause: error,
        stackTrace: stackTrace,
        transportName: 'websocket',
      );
    }

    if (decoded is! Map<Object?, Object?>) {
      return TransportEnvelope(
        event: 'message',
        payload: decoded,
        timestamp: DateTime.now().toUtc(),
      );
    }

    final map = <String, Object?>{
      for (final entry in decoded.entries) entry.key.toString(): entry.value,
    };

    final type = map[config.typeField] as String?;
    final event = (map[config.eventField] as String?) ??
        (type == 'response' || type == 'error' ? 'response' : 'message');
    final correlationId = map[config.correlationIdField] as String?;
    final isErrorResponse = type == 'error' || map[config.errorField] != null;
    final isResponse = type == 'response' ||
        isErrorResponse ||
        (correlationId != null && type != 'request');
    final isRequest = type == 'request';

    final rawMetadata = map[config.metadataField];
    final metadata = rawMetadata is Map<Object?, Object?>
        ? <String, Object?>{
            for (final entry in rawMetadata.entries)
              entry.key.toString(): entry.value,
          }
        : const <String, Object?>{};

    RealtimeError? error;
    final rawError = map[config.errorField];
    if (rawError is Map<Object?, Object?>) {
      final errMap = <String, Object?>{
        for (final entry in rawError.entries) entry.key.toString(): entry.value,
      };
      final rawCat = errMap['category'] as String?;
      final category = RealtimeErrorCategory.values.firstWhere(
        (c) => c.name == rawCat,
        orElse: () => RealtimeErrorCategory.unknown,
      );
      error = RealtimeError(
        category: category,
        code: errMap['code'] as String?,
        message: (errMap['message'] as String?) ?? 'Remote WebSocket error.',
        transportName: 'websocket',
      );
    } else if (rawError is String) {
      error = RealtimeError(
        category: RealtimeErrorCategory.unknown,
        message: rawError,
        transportName: 'websocket',
      );
    }

    final rawTimestamp = map['timestamp'];
    final timestamp = rawTimestamp is String
        ? DateTime.tryParse(rawTimestamp)?.toUtc()
        : null;

    return TransportEnvelope(
      event: event,
      payload: map.containsKey(config.payloadField)
          ? map[config.payloadField]
          : null,
      channel: map[config.channelField] as String?,
      correlationId: correlationId,
      idempotencyKey: map[config.idempotencyKeyField] as String?,
      metadata: metadata,
      isRequest: isRequest,
      isResponse: isResponse,
      isErrorResponse: isErrorResponse,
      error: error,
      timestamp: timestamp ?? DateTime.now().toUtc(),
    );
  }
}
