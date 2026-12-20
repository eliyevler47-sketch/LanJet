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
  RawDatagramSocket? udp;
  Timer? udpTimer;

  final Map<String, Peer> peers = {};
  final TextEditingController ipController = TextEditingController();

  String localIp = '...';
  String deviceName = 'LanJet';
  String status = 'Starting...';
  String receiveDir = '';
  String? selectedFile;

  bool sending = false;
  double progress = 0;
  double speedMb = 0;

  @override
  void initState() {
    super.initState();
    initApp();
  }

  @override
  void dispose() {
    udpTimer?.cancel();
    udp?.close();
    server?.close(force: true);
    ipController.dispose();
    super.dispose();
  }

  Future<void> initApp() async {
    try {
      deviceName = Platform.localHostname;
    } catch (_) {
      deviceName = Platform.isAndroid ? 'Android LanJet' : 'Windows LanJet';
    }

    Directory? dir;
    if (Platform.isAndroid) {
      dir = await getExternalStorageDirectory();
    }
    dir ??= await getApplicationDocumentsDirectory();

    final recv = Directory(
      '${dir.path}${Platform.pathSeparator}LanJetReceived',
    );
    await recv.create(recursive: true);
    receiveDir = recv.path;

    localIp = await getLocalIp();
    await startServer();
    await startUdp();

    if (mounted) setState(() {});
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

  Future<void> startServer() async {
    if (server != null) return;
    try {
      server = await HttpServer.bind(InternetAddress.anyIPv4, 8080);
      server!.listen(handleRequest);
      if (mounted) {
        setState(() {
          status = 'Receiving on $localIp:8080';
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() {
          status = 'Server error: $e';
        });
      }
    }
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
          'port': 8080,
        }));
        await req.response.close();
        return;
      }

      if (req.uri.path == '/upload') {
        final rawName = req.uri.queryParameters['name'] ?? 'file.bin';
        final safeName = rawName.replaceAll(RegExp(r'[\\/:*?"<>|]'), '_');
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

          if (total > 0 && newLen >= total) {
            if (expectedHash.isNotEmpty) {
              final digest = await hashFile(partFile);
              if (digest != expectedHash) {
                req.response.statusCode = 422;
                req.response.write('sha256 mismatch');
                await req.response.close();
                return;
              }
            }

            final existing = File(finalPath);
            if (await existing.exists()) await existing.delete();
            await partFile.rename(finalPath);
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
    }
  }

  Future<void> startUdp() async {
    try {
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
              final name = (map['name'] as String?) ?? ip;

              if (ip != localIp && mounted) {
                setState(() {
                  peers['$ip:$port'] = Peer(name: name, ip: ip, port: port);
                });
              }
            }
          } catch (_) {}
        }
      });

      udpTimer = Timer.periodic(const Duration(seconds: 3), (_) {
        final payload = utf8.encode(jsonEncode({
          'app': 'lanjet',
          'name': deviceName,
          'port': 8080,
        }));
        try {
          udp?.send(payload, InternetAddress('255.255.255.255'), 53318);
        } catch (_) {}
      });
    } catch (_) {}
  }

  Future<void> pickFile() async {
    final result = await FilePicker.platform.pickFiles();
    if (result != null && result.files.single.path != null) {
      setState(() {
        selectedFile = result.files.single.path;
      });
    }
  }

  Future<void> sendTo(String host, int port) async {
    final path = selectedFile;
    if (path == null) return;

    setState(() {
      sending = true;
      progress = 0;
      speedMb = 0;
      status = 'Sending to $host:$port ...';
    });

    await WakelockPlus.enable();

    final client = HttpClient()
      ..connectionTimeout = const Duration(seconds: 10);

    try {
      final file = File(path);
      final total = await file.length();
      final name = path.split(Platform.pathSeparator).last;
      final qName = Uri.encodeQueryComponent(name);

      final headReq = await client.headUrl(
        Uri.parse('http://$host:$port/upload?name=$qName'),
      );
      final headResp = await headReq.close();
      var offset = int.tryParse(headResp.headers.value('x-offset') ?? '0') ?? 0;
      await headResp.drain<void>();

      final digestSink = DigestSink();
      final hashSink = sha256.startChunkedConversion(digestSink);

      if (offset > 0) {
        final prefix = await file.open();
        var remaining = offset;
        while (remaining > 0) {
          final n = remaining > 1048576 ? 1048576 : remaining;
          final bytes = await prefix.read(n);
          if (bytes.isEmpty) break;
          hashSink.add(bytes);
          remaining -= bytes.length;
        }
        await prefix.close();
      }

      final raf = await file.open();
      await raf.setPosition(offset);

      const chunkSize = 8 * 1024 * 1024;
      final sw = Stopwatch()..start();
      var runBytes = 0;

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

        final uri = Uri.parse(
          'http://$host:$port/upload?name=$qName&offset=$chunkStart&total=$total'
          '${finalHash != null ? '&sha256=$finalHash' : ''}',
        );

        final post = await client.postUrl(uri);
        post.contentLength = bytes.length;
        post.add(bytes);

        final resp = await post.close();
        final body = await utf8.decoder.bind(resp).join();

        if (resp.statusCode != 200) {
          throw Exception('HTTP ${resp.statusCode}: $body');
        }

        final sec = sw.elapsedMilliseconds / 1000.0;
        if (sec > 0 && mounted) {
          setState(() {
            progress = total == 0 ? 1 : offset / total;
            speedMb = (runBytes / 1e6) / sec;
          });
        }
      }

      await raf.close();

      if (mounted) {
        setState(() {
          status = 'Sent: $name';
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() {
          status = 'Send error: $e';
        });
      }
    } finally {
      client.close(force: true);
      await WakelockPlus.disable();
      if (mounted) {
        setState(() {
          sending = false;
        });
      }
    }
  }

  void sendManual() {
    final value = ipController.text.trim();
    final parts = value.split(':');
    if (parts.length == 2) {
      final host = parts[0];
      final port = int.tryParse(parts[1]) ?? 8080;
      sendTo(host, port);
    }
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('LanJet')),
      body: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          Text(status),
          const SizedBox(height: 8),
          Text(
            'Local IP: $localIp  |  Received: $receiveDir',
            style: const TextStyle(fontSize: 12),
          ),
          const Divider(),
          const Text(
            'Discovered devices',
            style: TextStyle(fontWeight: FontWeight.bold),
          ),
          if (peers.isEmpty) const Text('None yet (same Wi-Fi needed)'),
          ...peers.values.map(
            (peer) => ListTile(
              title: Text(peer.name),
              subtitle: Text('${peer.ip}:${peer.port}'),
              trailing: const Icon(Icons.send),
              onTap: () {
                ipController.text = '${peer.ip}:${peer.port}';
              },
            ),
          ),
          const Divider(),
          TextField(
            controller: ipController,
            decoration: const InputDecoration(
              labelText: 'Device IP:port',
              hintText: '192.168.100.40:8080',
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
          LinearProgressIndicator(value: progress),
          Text(
            '${(progress * 100).toStringAsFixed(1)}%  |  '
            '${speedMb.toStringAsFixed(2)} MB/s',
          ),
        ],
      ),
    );
  }
}
