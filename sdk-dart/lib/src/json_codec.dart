import 'dart:async';
import 'dart:convert';

import 'codec.dart';
import 'envelope.dart';

/// JSON implementation of [Codec].
class JsonCodec implements Codec {
  @override
  String get name => 'json';

  @override
  List<int> marshal(Envelope envelope) {
    return utf8.encode(jsonEncode(envelope.toJson()));
  }

  @override
  Envelope unmarshal(List<int> data) {
    final map = jsonDecode(utf8.decode(data)) as Map<String, dynamic>;
    return Envelope.fromJson(map);
  }
}
