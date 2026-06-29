import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

import 'broker.dart';
import 'codec.dart' as nr;
import 'cursor.dart';
import 'envelope.dart';
import 'json_codec.dart';

/// SSE broker that subscribes to nextrelay-node `GET /sse?channel=`.
class SseBroker implements Broker {
  SseBroker({
    required this.relayBaseUrl,
    nr.Codec? codec,
    http.Client? client,
    this.publishSecret,
  })  : codec = codec ?? JsonCodec(),
        _client = client ?? http.Client();

  final String relayBaseUrl;
  final nr.Codec codec;
  final http.Client _client;
  final String? publishSecret;
  final _controllers = <String, StreamController<Envelope>>{};
  var _closed = false;

  @override
  Future<void> publish(Envelope envelope) async {
    final uri = Uri.parse('$relayBaseUrl/publish');
    final body = codec.marshal(envelope);
    final headers = <String, String>{'Content-Type': 'application/json'};
    if (publishSecret != null && publishSecret!.isNotEmpty) {
      headers['X-NextRelay-Secret'] = publishSecret!;
    }
    final resp = await _client.post(uri, headers: headers, body: body);
    if (resp.statusCode >= 300) {
      throw StateError('sse broker publish failed: ${resp.statusCode}');
    }
  }

  @override
  Stream<Envelope> subscribe(String channel, {Cursor? after}) {
    if (_closed) return const Stream.empty();

    final controller = StreamController<Envelope>();
    _controllers[channel] = controller;

    final params = <String, String>{'channel': channel};
    if (after != null && after.sequence > 0) {
      params['after_sequence'] = '${after.sequence}';
    } else if (after != null && after.matchVersion > 0) {
      params['after_match_version'] = '${after.matchVersion}';
    }
    final uri = Uri.parse('$relayBaseUrl/sse').replace(queryParameters: params);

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
            if (!shouldDeliver(env, after)) continue;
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
