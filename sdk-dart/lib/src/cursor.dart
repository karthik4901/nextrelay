import 'dart:convert';

import 'envelope.dart';

/// Resume / replay filtering shared by brokers and clients.
bool shouldDeliver(Envelope env, Cursor? after) {
  if (after == null) return true;
  if (after.sequence > 0) {
    return env.sequence > after.sequence;
  }
  if (after.matchVersion > 0) {
    return env.cursor.matchVersion > after.matchVersion;
  }
  return true;
}

/// Encodes a JSON object as opaque payload bytes (wire-compatible with Go codec).
List<int> encodeJsonPayload(Object value) => utf8.encode(jsonEncode(value));

/// Decodes payload bytes as JSON object when possible.
Map<String, dynamic>? decodeJsonPayload(List<int> payload) {
  if (payload.isEmpty) return null;
  final decoded = jsonDecode(utf8.decode(payload));
  if (decoded is Map<String, dynamic>) return decoded;
  return null;
}
