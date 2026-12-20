import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:file_picker/file_picker.dart';
import 'package:flutter/material.dart';
import 'package:path_provider/path_provider.dart';
import 'package:wakelock_plus/wakelock_plus.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();
  runApp(const LanJetApp());
}

class LanJetApp extends StatelessWidget {
  const LanJetApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'LanJet',
      debugShowCheckedModeBanner: false,
      theme: ThemeData.dark(useMaterial3: true),
      home: const HomePage(),
    );
  }
}

class Peer {
  final String name;
  final String ip;
  final int port;

  Peer({required this.name, required this.ip, required this.port});
}

class DigestSink implements Sink<Digest> {
  Digest? value;

  @override
  void add(Digest data) {
    value = data;
  }

  @override
  void close() {}
}

class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  HttpServer? server;
  int serverPort = 8080;
  RawDatagramSocket? udp;
  Timer? heartbeatTimer;

  final Map<String, Peer> peers = {};
  final TextEditingController ipController = TextEditingController();
  final TextEditingController nameController = TextEditingController();

  String localIp = '...';
  String deviceName = 'LanJet';
  String serverStatus = 'Starting server...';
  String transferStatus = 'Ready';
  String receiveDir = '';
  String? selectedFile;

  bool showDevices = true;
  bool sending = false;
  bool receiving = false;
  bool lastCompleted = false;
  double progress = 0;
  double incomingProgress = 0;
  double speedMb = 0;
  final List<String> logs = [];

  @override
  void initState() {
    super.initState();
    WakelockPlus.enable();
    initApp();
    heartbeatTimer = Timer.periodic(const Duration(seconds: 2), (_) {
      WakelockPlus.enable();
      sendUdpAnnounce();
      ensureServerAlive();
    });
  }

  @override
  void dispose() {
    heartbeatTimer?.cancel();
    udp?.close();
    server?.close(force: true);
    ipController.dispose();
    nameController.dispose();
    WakelockPlus.disable();
    super.dispose();
  }

  Future<void> initApp() async {
    localIp = await getLocalIp();

    String rawName = '';
    try {
      rawName = Platform.localHostname.trim();
    } catch (_) {}

    if (rawName.isEmpty ||
        rawName.toLowerCase() == 'localhost' ||
        rawName.toLowerCase() == 'unknown') {
      final suffix = localIp.split('.').last;
      rawName = Platform.isAndroid ? 'Android-$suffix' : 'PC-$suffix';
    }
    deviceName = rawName;
    nameController.text = deviceName;

    Directory? dir;
    if (Platform.isAndroid) {
      dir = await getExternalStorageDirectory();
    }
    dir ??= await getApplicationDocumentsDirectory();

    final recv = Directory('${dir.path}${Platform.pathSeparator}LanJetReceived');
    await recv.create(recursive: true);
    receiveDir = recv.path;

    if (mounted) setState(() {});

    await startServer();
    await startUdp();
  }

  Future<String> getLocalIp() async {
    try {
      final ifaces = await NetworkInterface.list(
        type: InternetAddressType.IPv4,
        includeLoopback: false,
      );
      for (final iface in ifaces) {
        for (final addr in iface.addresses) {
          if (!addr.isLoopback) return addr.address;
        }
      }
    } catch (_) {}
    return '127.0.0.1';
  }

  Future<void> ensureServerAlive() async {
    if (server == null) {
      await startServer();
    }
  }

  Future<void> startServer() async {
    if (server != null) return;

    Object? lastErr;
    for (final candidatePort in [8080, 8081, 8082, 8088]) {
      try {
        final bound = await HttpServer.bind(
          InternetAddress.anyIPv4,
          candidatePort,
        );
        bound.autoCompress = false;
        server = bound;
        serverPort = candidatePort;

        bound.listen(
          handleRequest,
          onError: (e) {
            if (mounted) {
              setState(() {
                serverStatus = 'Server stream error: $e';
              });
            }
          },
          onDone: () {
            server = null;
            if (mounted) {
              setState(() {
                serverStatus = 'Server stopped';
              });
            }
          },
        );

        if (mounted) {
          setState(() {
            serverStatus = 'LISTENING on $localIp:$serverPort';
          });
        }
        sendUdpAnnounce();
        return;
      } catch (e) {
        lastErr = e;
      }
    }

    if (mounted) {
      setState(() {
        serverStatus = 'Server ERROR: $lastErr';
      });
    }
  }

  Future<void> restartServer() async {
    try {
      await server?.close(force: true);
    } catch (_) {}
    server = null;
    if (mounted) {
      setState(() {
        serverStatus = 'Restarting server...';
      });
    }
    await startServer();
  }

  Future<String> hashFile(File file) async {
    final digest = await sha256.bind(file.openRead()).first;
    return digest.toString();
  }

  Future<void> handleRequest(HttpRequest req) async {
    try {
      if (req.uri.path == '/ping') {
        req.response.headers.contentType = ContentType.json;
        req.response.write(jsonEncode({
          'app': 'lanjet',
          'name': deviceName,
          'port': serverPort,
        }));
        await req.response.close();
        return;
      }

      if (req.uri.path == '/upload') {
        if (receiveDir.isEmpty) {
          req.response.statusCode = 500;
          req.response.write('Receive folder not set');
          await req.response.close();
          return;
        }

        final rawName = req.uri.queryParameters['name'] ?? 'file.bin';
        final safeName = rawName.replaceAll(RegExp(r'[\\/:*?"<>|]'), '_');
        final fromName = (req.uri.queryParameters['fromName'] ?? 'Unknown')
            .replaceAll(RegExp(r'[\r\n]'), ' ');
        final remoteIp =
            req.connectionInfo?.remoteAddress.address ?? 'unknown-ip';

        final partPath = '$receiveDir${Platform.pathSeparator}$safeName.part';
        final finalPath = '$receiveDir${Platform.pathSeparator}$safeName';
        final partFile = File(partPath);

        if (req.method == 'HEAD') {
          final len = await partFile.exists() ? await partFile.length() : 0;
          req.response.headers.set('X-Offset', len.toString());
          await req.response.close();
          return;
        }

        if (req.method == 'POST') {
          final offset = int.tryParse(
                req.uri.queryParameters['offset'] ?? '0',
              ) ??
              0;
          final total = int.tryParse(
                req.uri.queryParameters['total'] ?? '0',
              ) ??
              0;
          final expectedHash = req.uri.queryParameters['sha256'] ?? '';

          final curLen = await partFile.exists() ? await partFile.length() : 0;
          if (offset != curLen) {
            req.response.statusCode = 409;
            req.response.headers.set('X-Offset', curLen.toString());
            req.response.headers.contentType = ContentType.json;
            req.response.write(jsonEncode({'offset': curLen}));
            await req.response.close();
            return;
          }

          final raf = await partFile.open(mode: FileMode.append);
          await for (final chunk in req) {
            await raf.writeFrom(chunk);
          }
          final newLen = await raf.length();
          await raf.close();

          if (mounted) {
            setState(() {
              receiving = true;
              incomingProgress = total > 0 ? (newLen / total).clamp(0.0, 1.0) : 0;
              transferStatus =
                  'Receiving from $fromName ($remoteIp): $safeName ${(incomingProgress * 100).toStringAsFixed(1)}%';
            });
          }

          if (total > 0 && newLen >= total) {
            if (expectedHash.isNotEmpty) {
              final digest = await hashFile(partFile);
              if (digest != expectedHash) {
                if (mounted) {
                  setState(() {
                    receiving = false;
                    transferStatus =
                        'SHA-256 mismatch from $fromName ($remoteIp): $safeName';
                  });
                }
                req.response.statusCode = 422;
                req.response.write('sha256 mismatch');
                await req.response.close();
                return;
              }
            }

            final existing = File(finalPath);
            if (await existing.exists()) await existing.delete();
            await partFile.rename(finalPath);

            if (mounted) {
              setState(() {
                receiving = false;
                lastCompleted = true;
                incomingProgress = 1.0;
                progress = 1.0;
                speedMb = 0;
                transferStatus =
                    'Received from $fromName ($remoteIp): $safeName';
              });
            }
            addLog('Received from $fromName ($remoteIp): $safeName');
          }

          req.response.headers.contentType = ContentType.json;
          req.response.write(jsonEncode({'offset': newLen}));
          await req.response.close();
          return;
        }
      }

      req.response.statusCode = 404;
      await req.response.close();
    } catch (e) {
      try {
        req.response.statusCode = 500;
        req.response.write('$e');
        await req.response.close();
      } catch (_) {}
      if (mounted) {
        setState(() {
          transferStatus = 'Receive error: $e';
        });
      }
    }
  }

  Future<void> startUdp() async {
    try {
      udp?.close();
      udp = await RawDatagramSocket.bind(
        InternetAddress.anyIPv4,
        53318,
        reuseAddress: true,
      );
      udp!.broadcastEnabled = true;

      udp!.listen((event) {
        if (event == RawSocketEvent.read) {
          final dg = udp!.receive();
          if (dg == null) return;
          try {
            final map = jsonDecode(utf8.decode(dg.data)) as Map<String, dynamic>;
            if (map['app'] == 'lanjet') {
              final ip = dg.address.address;
              final port = (map['port'] as num?)?.toInt() ?? 8080;
              String name = (map['name'] as String?) ?? '';
              if (name.isEmpty || name.toLowerCase() == 'localhost') {
                name = 'Device ${ip.split('.').last}';
              }

              if (ip != localIp && ip != '127.0.0.1' && mounted) {
                setState(() {
                  peers[ip] = Peer(name: name, ip: ip, port: port);
                });
              }
            }
          } catch (_) {}
        }
      });

      sendUdpAnnounce();
    } catch (_) {}
  }

  void sendUdpAnnounce() {
    if (udp == null) return;
    final payload = utf8.encode(jsonEncode({
      'app': 'lanjet',
      'name': deviceName,
      'port': serverPort,
    }));
    try {
      udp?.send(payload, InternetAddress('255.255.255.255'), 53318);
    } catch (_) {}
  }

  Future<void> chooseReceiveFolder() async {
    try {
      final path = await FilePicker.platform.getDirectoryPath(
        dialogTitle: 'Select save folder',
      );
      if (path == null || path.isEmpty) return;

      final testFile = File('$path${Platform.pathSeparator}.lanjet_test');
      await testFile.writeAsString('ok');
      await testFile.delete();

      if (mounted) {
        setState(() {
          receiveDir = path;
          transferStatus = 'Save folder: $path';
        });
      }
      addLog('Save folder changed: $path');
    } catch (e) {
      if (mounted) {
        setState(() {
          transferStatus = 'Folder not writable: $e';
        });
      }
    }
  }

  Future<void> pickFile() async {
    final result = await FilePicker.platform.pickFiles(allowMultiple: false);
    if (result != null && result.files.single.path != null) {
      final p = result.files.single.path!;
      if (mounted) {
        setState(() {
          selectedFile = p;
          lastCompleted = false;
          progress = 0;
          speedMb = 0;
          transferStatus = 'Selected: ${p.split(Platform.pathSeparator).last}';
        });
      }
    }
  }

  Future<void> sendTo(String host, int port) async {
    final path = selectedFile;
    final cleanHost = host.trim();
    if (path == null || cleanHost.isEmpty) {
      if (mounted) {
        setState(() {
          transferStatus = 'Select a file and device IP:port first';
        });
      }
      return;
    }

    setState(() {
      sending = true;
      receiving = false;
      lastCompleted = false;
      progress = 0;
      speedMb = 0;
      transferStatus = 'Sending to $cleanHost:$port from $deviceName ...';
    });

    await WakelockPlus.enable();

    final client = HttpClient()
      ..connectionTimeout = const Duration(seconds: 10);

    try {
      final file = File(path);
      final total = await file.length();
      final name = path.split(Platform.pathSeparator).last;
      final qName = Uri.encodeQueryComponent(name);
      final qFrom = Uri.encodeQueryComponent(deviceName);

      final headUri = Uri.parse(
        'http://$cleanHost:$port/upload?name=$qName&fromName=$qFrom',
      );
      final headReq = await client.headUrl(headUri);
      final headResp = await headReq.close();
      var offset = int.tryParse(headResp.headers.value('x-offset') ?? '0') ?? 0;
      await headResp.drain<void>();

      if (offset < 0 || offset > total) offset = 0;

      final digestSink = DigestSink();
      final hashSink = sha256.startChunkedConversion(digestSink);

      final raf = await file.open();
      if (offset > 0) {
        await raf.setPosition(0);
        var remaining = offset;
        while (remaining > 0) {
          final n = remaining > 1048576 ? 1048576 : remaining;
          final bytes = await raf.read(n);
          if (bytes.isEmpty) break;
          hashSink.add(bytes);
          remaining -= bytes.length;
        }
      }
      await raf.setPosition(offset);

      const chunkSize = 8 * 1024 * 1024;
      final sw = Stopwatch()..start();
      var runBytes = 0;

      Future<void> postChunk(
        int startOffset,
        List<int> bytes,
        String? finalHash,
      ) async {
        final uri = Uri.parse(
          'http://$cleanHost:$port/upload?name=$qName&fromName=$qFrom&offset=$startOffset&total=$total'
          '${finalHash != null ? '&sha256=$finalHash' : ''}',
        );
        final post = await client.postUrl(uri);
        post.contentLength = bytes.length;
        if (bytes.isNotEmpty) post.add(bytes);
        final resp = await post.close();
        final body = await utf8.decoder.bind(resp).join();
        if (resp.statusCode != 200) {
          throw Exception('HTTP ${resp.statusCode}: $body');
        }
      }

      while (offset < total) {
        final toRead =
            (total - offset) < chunkSize ? (total - offset) : chunkSize;
        final bytes = await raf.read(toRead);
        if (bytes.isEmpty) break;

        hashSink.add(bytes);
        final chunkStart = offset;
        offset += bytes.length;
        runBytes += bytes.length;

        String? finalHash;
        if (offset >= total) {
          hashSink.close();
          finalHash = digestSink.value?.toString();
        }

        await postChunk(chunkStart, bytes, finalHash);

        final sec = sw.elapsedMilliseconds / 1000.0;
        if (sec > 0 && mounted) {
          setState(() {
            progress = total == 0 ? 1 : offset / total;
            speedMb = (runBytes / 1e6) / sec;
            transferStatus =
                'Sending to $cleanHost:$port: $name ${(progress * 100).toStringAsFixed(1)}%';
          });
        }
      }

      if (offset >= total && digestSink.value == null) {
        hashSink.close();
        final finalHash = digestSink.value?.toString();
        await postChunk(total, const [], finalHash);
      }

      await raf.close();

      if (mounted) {
        setState(() {
          sending = false;
          lastCompleted = true;
          progress = 1.0;
          speedMb = 0;
          transferStatus =
              'Sent successfully: $name to $cleanHost:$port from $deviceName';
        });
      }
      addLog('Sent to $cleanHost:$port: $name');
    } catch (e) {
      if (mounted) {
        setState(() {
          sending = false;
          lastCompleted = false;
          transferStatus = 'Send error: $e';
        });
      }
      addLog('Send error to $cleanHost:$port: $e');
    } finally {
      client.close(force: true);
    }
  }

  void sendManual() {
    final value = ipController.text.trim();
    if (value.isEmpty) return;
    final parts = value.split(':');
    final host = parts[0].trim();
    final port = parts.length > 1
        ? (int.tryParse(parts[1].trim()) ?? serverPort)
        : serverPort;
    sendTo(host, port);
  }

  void addLog(String message) {
    final now = DateTime.now();
    final ts =
        '${now.hour.toString().padLeft(2, '0')}:${now.minute.toString().padLeft(2, '0')}:${now.second.toString().padLeft(2, '0')}';
    if (mounted) {
      setState(() {
        logs.insert(0, '[$ts] $message');
        if (logs.length > 8) logs.removeLast();
      });
    }
  }

  @override
  Widget build(BuildContext context) {
    final bool completedGreen = lastCompleted && !sending;
    final double activeProgress = receiving ? incomingProgress : progress;

    return Scaffold(
      appBar: AppBar(title: const Text('LanJet')),
      body: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          TextField(
            controller: nameController,
            decoration: const InputDecoration(
              labelText: 'Device Name (shown to peer)',
            ),
            onChanged: (v) {
              final trimmed = v.trim();
              if (trimmed.isNotEmpty) {
                deviceName = trimmed;
                sendUdpAnnounce();
              }
            },
          ),
          const SizedBox(height: 8),
          Row(
            children: [
              Expanded(
                child: Text(
                  serverStatus,
                  style: TextStyle(
                    fontSize: 12,
                    color: serverStatus.startsWith('LISTENING')
                        ? Colors.greenAccent
                        : Colors.orangeAccent,
                  ),
                ),
              ),
              TextButton(
                onPressed: restartServer,
                child: const Text('Restart Receiver'),
              ),
            ],
          ),
          const SizedBox(height: 4),
          Text(
            'Local IP: $localIp:$serverPort',
            style: const TextStyle(fontSize: 12),
          ),
          Text(
            'Save folder: $receiveDir',
            style: const TextStyle(fontSize: 12),
          ),
          Align(
            alignment: Alignment.centerLeft,
            child: TextButton(
              onPressed: chooseReceiveFolder,
              child: const Text('Choose Save Folder'),
            ),
          ),
          const Divider(),
          Text(
            transferStatus,
            style: TextStyle(
              fontWeight: FontWeight.bold,
              color: transferStatus.startsWith('Sent successfully') ||
                      transferStatus.startsWith('Received from')
                  ? Colors.greenAccent
                  : transferStatus.startsWith('Send error') ||
                          transferStatus.contains('mismatch')
                      ? Colors.redAccent
                      : null,
            ),
          ),
          const SizedBox(height: 8),
          Row(
            children: [
              const Text(
                'Discovered devices',
                style: TextStyle(fontWeight: FontWeight.bold),
              ),
              const Spacer(),
              TextButton(
                onPressed: () {
                  setState(() {
                    showDevices = !showDevices;
                  });
                },
                child: Text(showDevices ? 'Hide' : 'Show'),
              ),
              TextButton(
                onPressed: () {
                  setState(() {
                    peers.clear();
                  });
                },
                child: const Text('Clear'),
              ),
            ],
          ),
          if (showDevices) ...[
            if (peers.isEmpty)
              const Text('None yet (same Wi-Fi, keep app open)'),
            ...peers.values.map(
              (peer) => ListTile(
                dense: true,
                title: Text(peer.name),
                subtitle: Text('${peer.ip}:${peer.port}'),
                trailing: const Icon(Icons.send),
                onTap: () {
                  ipController.text = '${peer.ip}:${peer.port}';
                },
              ),
            ),
          ],
          const Divider(),
          TextField(
            controller: ipController,
            decoration: InputDecoration(
              labelText: 'Device IP:port',
              hintText: '192.168.100.40:$serverPort',
            ),
          ),
          const SizedBox(height: 8),
          ElevatedButton(
            onPressed: pickFile,
            child: Text(
              selectedFile == null
                  ? 'Pick File'
                  : 'File: ${selectedFile!.split(Platform.pathSeparator).last}',
            ),
          ),
          const SizedBox(height: 8),
          ElevatedButton(
            onPressed: sending ? null : sendManual,
            child: const Text('Send'),
          ),
          const SizedBox(height: 16),
          LinearProgressIndicator(
            value: activeProgress,
            color: completedGreen ? Colors.greenAccent : null,
          ),
          const SizedBox(height: 4),
          Text(
            sending
                ? '${(progress * 100).toStringAsFixed(1)}% | ${speedMb.toStringAsFixed(2)} MB/s'
                : receiving
                    ? 'Receiving ${(incomingProgress * 100).toStringAsFixed(1)}%'
                    : completedGreen
                        ? 'Completed - 100% | Successful'
                        : '0.0% | 0.00 MB/s',
          ),
          const SizedBox(height: 16),
          if (logs.isNotEmpty) ...[
            const Text(
              'Recent activity',
              style: TextStyle(fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 4),
            ...logs.map((l) => Text(l, style: const TextStyle(fontSize: 12))),
          ],
        ],
      ),
    );
  }
}
