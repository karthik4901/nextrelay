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
      payload: {'runs': 10},
    ));

    final first = await events.first;
    expect(first.type, EventType.scoreUpdated);
    expect(first.sequence, 1);
    await relay.close();
    await broker.close();
  });
}
