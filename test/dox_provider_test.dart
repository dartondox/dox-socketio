@Timeout(Duration(seconds: 90))
library;

import 'dart:math';
import 'dart:io';

import 'package:dox_core/dox_core.dart';
import 'package:dox_socketio/dox_socketio.dart';
import 'package:dox_http_client/functions.dart' as http;
import 'package:test/test.dart';

import 'support/node_runner.dart';
import 'support/test_app.dart';

/// A new key for each run. A fixed key in a public repo is a public key,
/// and dox_core refuses public sample keys outside development and tests.
final String _testKey = List<String>.generate(
  32,
  (int i) => Random.secure().nextInt(36).toRadixString(36),
).join();

String get baseUrl => 'http://127.0.0.1:${Dox().server.httpServer.port}';

/// the official socket.io-client scripts of dox_socketio
final String interopDir = Directory('test/interop').absolute.path;

class PingRouter extends Router {
  @override
  void register() {
    Route.get('/ping', (DoxRequest req) => 'pong');
  }
}

List<String> events = <String>[];

AppConfig config = AppConfig(
  appKey: _testKey,
  // the OS picks a free port, so test files can run in parallel
  serverPort: 0,
  // Not all interfaces. On macOS another program may take the same port on
  // 127.0.0.1 and get our connections.
  host: '127.0.0.1',
  totalIsolate: 1,
  routers: <Router>[PingRouter()],
  providers: <DoxProvider>[
    SocketIoProvider(
      SocketIoConfig(
        options: ServerOptions(
          pingInterval: Duration(milliseconds: 300),
          pingTimeout: Duration(milliseconds: 300),
        ),
        namespaces: <NamespaceHandler>[MainNamespace(events)],
      ),
    ),
  ],
);

String? skipReason() {
  try {
    ProcessResult node = Process.runSync('node', <String>['--version']);
    if (node.exitCode != 0) return 'node failed';
  } on ProcessException {
    return 'node is not installed';
  }
  return null;
}

void main() {
  String? skip = skipReason();

  setUpAll(() async {
    if (skip == null) await NodeRunner().install();
    Dox().initialize(config);
    await Dox().startServer();
  });

  tearDownAll(() async {
    await SocketIoProvider.server?.close();
    await Dox().server.close(force: true);
  });

  Future<void> scenario(String name) async {
    ProcessResult result = await Process.run('node', <String>[
      'client.mjs',
      name,
      baseUrl,
    ], workingDirectory: interopDir).timeout(const Duration(seconds: 20));
    expect(
      result.exitCode,
      0,
      reason: 'stdout: ${result.stdout}\nstderr: ${result.stderr}',
    );
  }

  test('socket.io is mounted on the dox port', () {
    expect(SocketIoProvider.server, isNotNull);
    expect(Route().mounts.keys, contains('/socket.io/'));
  });

  test('websocket only', () => scenario('websocket-only'), skip: skip);

  // ponytail: 'polling-upgrade' is left out. On localhost the upgrade can
  // finish before the script checks the first transport, so it flakes.
  // dox_socketio runs it in its own tests.

  test('polling only', () => scenario('polling-only'), skip: skip);

  test('emit and receive', () => scenario('emit-receive'), skip: skip);

  test('normal routes still work next to socket.io', () async {
    http.DoxHttpClientResponse res = await http.get(Uri.parse('$baseUrl/ping'));
    expect(res.body, 'pong');
  });
}
