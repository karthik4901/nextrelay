import 'envelope.dart';

/// Encodes [Envelope] for the wire.
abstract class Codec {
  /// Codec name (e.g. json, protobuf).
  String get name;

  /// Serializes [envelope] to bytes.
  List<int> marshal(Envelope envelope);

  /// Deserializes bytes to [Envelope].
  Envelope unmarshal(List<int> data);
}
