import 'package:nextrelay/nextrelay.dart';
import 'package:test/test.dart';

void main() {
  test('memory publish subscribe', () async {
    final broker = MemoryBroker();
    final relay = await NextRelay.connect(NextRelayConfig(
      broker: broker,
      codec: JsonCodec(),
    ));

    final events = relay.subscribe(SubscribeRequest(
      channel: ChannelId.match('m1'),
      types: {EventType.scoreUpdated},
    ));

    await relay.publish(Envelope(
      id: '1',
      type: EventType.scoreUpdated,
      channel: ChannelId.match('m1'),
      payload: encodeJsonPayload({'runs': 10}),
    ));

    final first = await events.first;
    expect(first.type, EventType.scoreUpdated);
    expect(first.sequence, 1);
    await relay.close();
    await broker.close();
  });

  test('replay after sequence', () async {
    final broker = MemoryBroker(bufferSize: 8);
    final ch = ChannelId.match('m1');

    for (var i = 0; i < 3; i++) {
      await broker.publish(Envelope(
        id: 'e$i',
        type: EventType.scoreUpdated,
        channel: ch,
        cursor: Cursor(matchVersion: i + 1),
      ));
    }

    final events = broker.subscribe(ch, after: const Cursor(sequence: 2));
    final env = await events.first;
    expect(env.sequence, 3);
  });

  test('shouldDeliver uses sequence not matchVersion', () {
    final env = Envelope(
      id: '1',
      type: EventType.scoreUpdated,
      channel: 'match:x',
      sequence: 5,
      cursor: Cursor(matchVersion: 99),
      payload: [],
    );
    expect(shouldDeliver(env, const Cursor(sequence: 4)), isTrue);
    expect(shouldDeliver(env, const Cursor(sequence: 5)), isFalse);
    expect(shouldDeliver(env, const Cursor(matchVersion: 98)), isTrue);
    expect(shouldDeliver(env, const Cursor(matchVersion: 99)), isFalse);
  });
}
