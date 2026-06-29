import 'dart:async';

import 'broker.dart';
import 'codec.dart';
import 'envelope.dart';

/// Configuration for [NextRelay.connect].
class NextRelayConfig {
  const NextRelayConfig({
    required this.broker,
    required this.codec,
  });

  final Broker broker;
  final Codec codec;
}

/// Request to open a filtered subscription.
class SubscribeRequest {
  const SubscribeRequest({
    required this.channel,
    this.types = const {},
    this.after,
  });

  final String channel;
  final Set<EventType> types;
  final Cursor? after;
}

/// Session-scoped NextRelay client.
class NextRelay {
  NextRelay._(this._broker, this._codec);

  final Broker _broker;
  final Codec _codec;
  var _closed = false;

  /// Configured codec for this session (used by transports that marshal on publish).
  Codec get codec => _codec;

  /// Connects using [config]. Does not take ownership of the broker.
  static Future<NextRelay> connect(NextRelayConfig config) async {
    return NextRelay._(config.broker, config.codec);
  }

  /// Subscribes to [request], filtering by event types when non-empty.
  Stream<Envelope> subscribe(SubscribeRequest request) {
    if (_closed) {
      return const Stream.empty();
    }
    final raw = _broker.subscribe(request.channel, after: request.after);
    if (request.types.isEmpty) return raw;
    return raw.where((e) => request.types.contains(e.type));
  }

  /// Publishes [envelope] through the configured broker.
  Future<void> publish(Envelope envelope) {
    if (_closed) {
      throw StateError('nextrelay: client closed');
    }
    return _broker.publish(envelope);
  }

  /// Closes this client session (not the broker).
  Future<void> close() async {
    _closed = true;
  }
}
