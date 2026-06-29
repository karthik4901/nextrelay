import 'dart:convert';

/// Event type identifiers for envelope payloads.
enum EventType {
  scoreUpdated('score.updated'),
  scorecardUpdated('scorecard.updated'),
  matchPhaseChanged('match.phase.changed'),
  fantasyPointsUpdated('fantasy.points.updated'),
  notification('notification');

  const EventType(this.wire);
  final String wire;
}

/// Resumes a subscription after disconnect.
class Cursor {
  const Cursor({
    this.sequence = 0,
    this.matchVersion = 0,
    this.deliveryId = '',
  });

  /// Last envelope sequence processed on this channel (transport resume).
  final int sequence;

  /// Last domain version (e.g. cricket match_version).
  final int matchVersion;
  final String deliveryId;

  Map<String, dynamic> toJson() => {
        'sequence': sequence,
        'match_version': matchVersion,
        'delivery_id': deliveryId,
      };

  factory Cursor.fromJson(Map<String, dynamic> json) => Cursor(
        sequence: json['sequence'] as int? ?? 0,
        matchVersion: json['match_version'] as int? ?? 0,
        deliveryId: json['delivery_id'] as String? ?? '',
      );
}

/// Canonical channel identifiers.
abstract final class ChannelId {
  static String match(String matchId) => 'match:$matchId';
  static String fantasyLeague(String leagueId) => 'fantasy:league:$leagueId';
  static String userInbox(String userId) => 'user:$userId:inbox';
}

/// Unit of publish/subscribe on a channel.
class Envelope {
  Envelope({
    required this.id,
    required this.type,
    required this.channel,
    this.sequence = 0,
    DateTime? occurredAt,
    this.cursor = const Cursor(),
    List<int>? payload,
  })  : occurredAt = occurredAt ?? DateTime.now().toUtc(),
        payload = payload ?? const [];

  final String id;
  final EventType type;
  final String channel;
  final int sequence;
  final DateTime occurredAt;
  final Cursor cursor;

  /// Opaque payload bytes (JSON object on the wire when using [JsonCodec]).
  final List<int> payload;

  Map<String, dynamic> toJson() {
    Object? payloadWire;
    if (payload.isNotEmpty) {
      payloadWire = jsonDecode(utf8.decode(payload));
    } else {
      payloadWire = <String, dynamic>{};
    }
    return {
      'id': id,
      'type': type.wire,
      'channel': channel,
      'sequence': sequence,
      'occurred_at_unix_ms': occurredAt.millisecondsSinceEpoch,
      'cursor': cursor.toJson(),
      'payload': payloadWire,
    };
  }

  factory Envelope.fromJson(Map<String, dynamic> json) {
    final typeWire = json['type'] as String? ?? '';
    final type = EventType.values.firstWhere(
      (e) => e.wire == typeWire,
      orElse: () => EventType.scoreUpdated,
    );
    return Envelope(
      id: json['id'] as String? ?? '',
      type: type,
      channel: json['channel'] as String? ?? '',
      sequence: json['sequence'] as int? ?? 0,
      occurredAt: DateTime.fromMillisecondsSinceEpoch(
        json['occurred_at_unix_ms'] as int? ??
            DateTime.now().millisecondsSinceEpoch,
        isUtc: true,
      ),
      cursor: Cursor.fromJson(
        (json['cursor'] as Map<String, dynamic>?) ?? const {},
      ),
      payload: _payloadFromJson(json['payload']),
    );
  }

  static List<int> _payloadFromJson(dynamic value) {
    if (value == null) return const [];
    if (value is String) return utf8.encode(value);
    return utf8.encode(jsonEncode(value));
  }
}
