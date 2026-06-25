# nextrelay (Dart)

Dart SDK for NextRelay. See [../README.md](../README.md).

```dart
import 'package:nextrelay/nextrelay.dart';

final relay = await NextRelay.connect(NextRelayConfig(
  broker: MemoryBroker(),
  codec: JsonCodec(),
));
```
