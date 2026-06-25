import 'dart:async';

import 'broker.dart';
import 'envelope.dart';

/// In-process pub-sub broker for tests and local development.
class MemoryBroker implements Broker {
  MemoryBroker({this.bufferSize = 64});

  final int bufferSize;
  final _seq = <String, int>{};
  final _subs = <String, List<StreamController<Envelope>>>{};
  final _history = <String, List<Envelope>>{};
  var _closed = false;

  @override
  Future<void> publish(Envelope envelope) async {
    if (_closed) return;
    final ch = envelope.channel;
    _seq[ch] = (_seq[ch] ?? 0) + 1;
    final env = Envelope(
      id: envelope.id,
      type: envelope.type,
      channel: envelope.channel,
      sequence: _seq[ch]!,
      occurredAt: envelope.occurredAt,
      cursor: envelope.cursor,
      payload: Map<String, dynamic>.from(envelope.payload),
    );
    final hist = _history.putIfAbsent(ch, () => []);
    hist.add(env);
    if (hist.length > bufferSize) {
      hist.removeAt(0);
    }
    final subs = _subs[ch];
    if (subs == null) return;
    for (final c in List<StreamController<Envelope>>.from(subs)) {
      if (!c.isClosed) {
        c.add(env);
      }
    }
  }

  @override
  Stream<Envelope> subscribe(String channel, {Cursor? after}) {
    if (_closed) {
      return const Stream.empty();
    }
    late final StreamController<Envelope> controller;
    controller = StreamController<Envelope>(
      onListen: () {
        // Replay when a listener attaches (covers publish-before-listen races).
        final hist = _history[channel] ?? [];
        for (final env in hist) {
          if (after != null && env.sequence <= after.matchVersion) {
            continue;
          }
          if (!controller.isClosed) {
            controller.add(env);
          }
        }
      },
    );
    _subs.putIfAbsent(channel, () => []).add(controller);

    controller.onCancel = () {
      _subs[channel]?.remove(controller);
      if (_subs[channel]?.isEmpty ?? false) {
        _subs.remove(channel);
      }
    };
    return controller.stream;
  }

  @override
  Future<void> close() async {
    _closed = true;
    for (final list in _subs.values) {
      for (final c in list) {
        await c.close();
      }
    }
    _subs.clear();
    _history.clear();
  }
}
