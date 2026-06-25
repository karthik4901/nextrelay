import 'envelope.dart';

/// Publishes and subscribes to channel-scoped [Envelope]s.
abstract class Broker {
  /// Publishes [envelope] to its channel.
  Future<void> publish(Envelope envelope);

  /// Subscribes to [channel]. Cancel [StreamSubscription] to unsubscribe.
  Stream<Envelope> subscribe(
    String channel, {
    Cursor? after,
  });

  /// Releases broker resources.
  Future<void> close();
}
