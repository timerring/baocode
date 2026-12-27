import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:bao_remote/client.dart';
import 'package:baocode/chat/chat_session.dart';
import 'package:baocode/kernel/agent_kernel.dart';
import 'package:baocode/kernel/claude_code/claude_code_kernel.dart';
import 'package:baocode/kernel/claude_code/claude_code_transport.dart';
import 'package:baocode/kernel/claude_code/claude_environment.dart';
import 'package:baocode/kernel/kernel_types.dart';
import 'package:baocode/kernel/mock/mock_kernels.dart';
import 'package:baocode/kernel/transcript.dart';
import 'package:baocode/remote/remote_claude.dart';
import 'package:baocode/remote/ssh_host.dart';
import 'package:flutter_test/flutter_test.dart';

import 'resumable_channel_test.dart' show MemoryPipe, until;

void main() {
  const a = KernelTurn(id: 'a', text: 'first');
  const b = KernelTurn(id: 'b', text: 'second');
  final previousHosts = SshHosts.instance;
  late Directory config;
  late ResumableChannel app, daemon;
  late RemoteClient client;
  late RpcPeer server;
  late MemoryPipe pipe;
  late ClaudeCodeKernel kernel;
  late ChatSession session;
  late Transcript transcript;
  late List<String> received;
  late Completer<void> killSent;

  Future<void> connect() async {
    pipe = MemoryPipe();
    unawaited(app.attach(pipe.a));
    unawaited(daemon.attach(pipe.b));
    await until(() => app.linked && daemon.linked);
  }

  Future<void> disconnect() async {
    pipe.cut();
    await until(() => !app.linked && !daemon.linked);
    expect(client.peer.isClosed, isFalse);
  }

  // The CLI is simulated at the other end of the real resumable RPC channel.
  // Record every user message across all processes, including replayed writes.
  setUp(() async {
    config = Directory.systemTemp.createTempSync('baocode-cli-recovery-');
    ClaudeEnvironment.use({
      'HOME': config.path,
      'CLAUDE_CONFIG_DIR': config.path,
    });
    app = ResumableChannel();
    daemon = ResumableChannel();
    killSent = Completer<void>();
    client = RemoteClient(
      RpcPeer(app.messages, (line) {
        if (jsonDecode(line)['method'] == RemoteProtocol.processKill &&
            !killSent.isCompleted) {
          killSent.complete();
        }
        app.send(line);
      }),
    );
    SshHosts.instance =
        SshHosts(
            connect: (target, {onProgress}) async {
              if (client.peer.isClosed) {
                throw const SshConnectException(
                  SshFailure.authentication,
                  'Sign in',
                );
              }
              return SshConnection.over(target, client);
            },
          )
          ..savedServers = () => {
            'dev': const SshServer(hostName: 'dev.invalid', core: SshCore.cli),
          };
    received = [];
    server = RpcPeer(daemon.messages, daemon.send);
    var processId = 0;
    server.handlers[RemoteProtocol.claudeStart] = (_, _) => {'id': ++processId};
    server.handlers[RemoteProtocol.processWrite] = (params, _) {
      final args = params as Map;
      final msg = jsonDecode(utf8.decode(decodeBytes(args['data']))) as Map;
      if (msg['type'] == 'user') received.add(msg['uuid'] as String);
      if (msg['type'] == 'control_request') {
        final response = {
          'type': 'control_response',
          'response': {
            'request_id': msg['request_id'],
            'subtype': 'success',
            'response': {},
          },
        };
        server.notify(RemoteProtocol.processOutput, {
          'id': args['id'],
          'data': encodeBytes(utf8.encode('${jsonEncode(response)}\n')),
        });
      }
      return null;
    };
    server.handlers[RemoteProtocol.processCloseStdin] = (_, _) => null;
    server.handlers[RemoteProtocol.processKill] = (params, _) {
      server.notify(RemoteProtocol.processExit, {'id': (params as Map)['id']});
      return null;
    };
    final cli = MockKernels.claudeCode;
    session = ChatSession(
      kernels: [
        KernelDescriptor(
          id: cli.id,
          label: cli.label,
          icon: cli.icon,
          description: cli.description,
          create: (context) => kernel = ClaudeCodeKernel(
            cli,
            context,
            start: startClaude,
            interruptTimeout: const Duration(milliseconds: 100),
          ),
        ),
      ],
      kernelContext: const KernelContext(cwd: 'ssh://dev/project'),
      historyCount: 0,
    );
    transcript = Transcript();
    kernel.events.listen(transcript.apply);
    await connect();
  });

  tearDown(() async {
    session.dispose();
    client.peer.close();
    app.close();
    daemon.close();
    await SshHosts.instance.closeAll();
    SshHosts.instance = previousHosts;
    ClaudeEnvironment.use(null);
    config.deleteSync(recursive: true);
  });

  // Disconnect after the start request arrives but before its response.
  Future<Completer<void>> startOffline() async {
    final start = server.handlers[RemoteProtocol.claudeStart]!;
    final gate = Completer<void>();
    var pending = false;
    server.handlers[RemoteProtocol.claudeStart] = (params, call) async {
      server.handlers[RemoteProtocol.claudeStart] = start;
      pending = true;
      await gate.future;
      return start(params, call);
    };
    kernel.send(a);
    await until(() => pending);
    await disconnect();
    return gate;
  }

  for (final failed in [false, true]) {
    test(
      'cancel during SSH startup, late ${failed ? "failure" : "success"} leaves the next turn active',
      () async {
        final gate = await startOffline();
        kernel.cancel();
        kernel.send(b);
        if (failed) {
          gate.completeError(const ClaudeUnavailable('Start failed'));
        } else {
          gate.complete();
        }
        await connect();
        await until(() => received.contains('b'));
        expect(received, ['b']);
        expect(transcript.activeTurn, 'b');
      },
    );
  }

  test(
    'failed starts hold drafts for deletion or retry and free the queue',
    () async {
      final gate = await startOffline();
      final second = session.send(const ComposerMessage(text: 'second'))!;
      final third = session.send(const ComposerMessage(text: 'third'))!;
      await until(() => transcript.queued.length == 2);
      final start = server.handlers[RemoteProtocol.claudeStart]!;
      server.handlers[RemoteProtocol.claudeStart] = (_, _) =>
          throw const ClaudeUnavailable('Start failed');
      gate.completeError(const ClaudeUnavailable('Start failed'));
      await connect();
      await until(
        () => transcript.activeTurn == null && transcript.queued.isEmpty,
      );
      expect(
        [for (final (id, item) in session.queued) (id, item.text, item.held)],
        [(second, 'second', true), (third, 'third', true)],
      );
      server.handlers[RemoteProtocol.claudeStart] = start;
      final next = session.send(const ComposerMessage(text: 'fourth'))!;
      await until(() => received.contains(next));
      expect(received, [next]);
      expect(await session.cancelQueued(third), isTrue);
      expect(session.queued.single.$1, second);
      final retry = await session.setQueuedHeld(second, held: false);
      expect(retry, isNotNull);
      expect(retry, isNot(second));
      await until(() => received.contains(retry));
      expect(received, [next, retry]);
    },
  );

  test('the follow-up waits behind an earlier queued prompt during interrupt', () async {
    kernel.send(a);
    kernel.send(b);
    await until(() => received.contains('b'));
    await disconnect();
    kernel.cancel();
    kernel.send(const KernelTurn(id: 'c', text: 'third'));
    server.notify(RemoteProtocol.processOutput, {
      'id': 1,
      'data': encodeBytes(
        utf8.encode(
          '{"type":"command_lifecycle","state":"started","command_uuid":"b"}\n',
        ),
      ),
    });
    await connect();
    await until(() => received.contains('c'));
    expect(received, ['a', 'b', 'c']);
    expect(transcript.activeTurn, 'b');
    expect(transcript.queued.single.$1, 'c');
  });

  test(
    'interrupt timeout and SSH replay deliver the follow-up exactly once',
    () async {
      kernel.send(a);
      await until(() => received.contains('a'));
      await disconnect();
      kernel.cancel();
      kernel.send(b);
      // The stop timed out locally while the original CLI was unreachable.
      await killSent.future.timeout(const Duration(seconds: 5));
      await connect();
      await until(
        () =>
            kernel.health.status == KernelHealthStatus.ready &&
            received.contains('b'),
      );
      await pumpEventQueue();
      expect(received, ['a', 'b']);
    },
  );

  test('session loss during skill staging reports a failed launch', () async {
    File('${config.path}/skills/example/SKILL.md')
      ..createSync(recursive: true)
      ..writeAsStringSync(
        '---\nname: example\ndescription: example\n---\nTest.\n',
      );
    final staging = Completer<void>();
    server.handlers[RemoteProtocol.claudeStageSkills] = (_, call) async {
      staging.complete();
      await call.cancelled;
      return null;
    };
    kernel.send(a);
    await staging.future.timeout(const Duration(seconds: 5));
    app.markGone();
    await until(() => transcript.activeTurn == null);
    expect(kernel.health.status, KernelHealthStatus.failed);
    expect(received, isEmpty);
  });
}
