import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

import 'broker.dart';
import 'codec.dart' as nr;
import 'envelope.dart';
import 'json_codec.dart';

/// SSE broker that subscribes to nextrelay-node `/ws?channel=`.
class SseBroker implements Broker {
  SseBroker({
    required this.relayBaseUrl,
    nr.Codec? codec,
    http.Client? client,
  })  : codec = codec ?? JsonCodec(),
        _client = client ?? http.Client();

  final String relayBaseUrl;
  final nr.Codec codec;
  final http.Client _client;
  final _controllers = <String, StreamController<Envelope>>{};
  var _closed = false;

  @override
  Future<void> publish(Envelope envelope) async {
    final uri = Uri.parse('$relayBaseUrl/publish');
    final body = codec.marshal(envelope);
    final resp = await _client.post(
      uri,
      headers: {'Content-Type': 'application/json'},
      body: body,
    );
    if (resp.statusCode >= 300) {
      throw StateError('sse broker publish failed: ${resp.statusCode}');
    }
  }

  @override
  Stream<Envelope> subscribe(String channel, {Cursor? after}) {
    if (_closed) return const Stream.empty();

    final controller = StreamController<Envelope>();
    _controllers[channel] = controller;

    final uri = Uri.parse('$relayBaseUrl/ws').replace(
      queryParameters: {'channel': channel},
    );

    unawaited(_listen(uri, controller, after));

    controller.onCancel = () {
      _controllers.remove(channel);
      controller.close();
    };
    return controller.stream;
  }

  Future<void> _listen(
    Uri uri,
    StreamController<Envelope> controller,
    Cursor? after,
  ) async {
    try {
      final request = http.Request('GET', uri);
      request.headers['Accept'] = 'text/event-stream';
      final response = await _client.send(request);
      if (response.statusCode >= 300) {
        controller.addError(
          StateError('sse subscribe failed: ${response.statusCode}'),
        );
        await controller.close();
        return;
      }

      var buffer = '';
      await for (final chunk in response.stream.transform(utf8.decoder)) {
        buffer += chunk;
        while (buffer.contains('\n\n')) {
          final idx = buffer.indexOf('\n\n');
          final block = buffer.substring(0, idx);
          buffer = buffer.substring(idx + 2);
          for (final line in block.split('\n')) {
            if (!line.startsWith('data:')) continue;
            final raw = line.substring(5).trim();
            if (raw.isEmpty) continue;
            final env = codec.unmarshal(utf8.encode(raw));
            if (after != null && env.sequence <= after.matchVersion) {
              continue;
            }
            if (!controller.isClosed) {
              controller.add(env);
            }
          }
        }
      }
    } catch (e, st) {
      if (!controller.isClosed) {
        controller.addError(e, st);
      }
    } finally {
      if (!controller.isClosed) {
        await controller.close();
      }
    }
  }

  @override
  Future<void> close() async {
    _closed = true;
    for (final c in _controllers.values) {
      await c.close();
    }
    _controllers.clear();
    _client.close();
  }
}
