import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math' as math;

import 'package:crypto/crypto.dart';
import 'package:file_picker/file_picker.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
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
  final String platform;

  Peer({
    required this.name,
    required this.ip,
    required this.port,
    this.platform = '',
  });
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

class RemoteCancelledException implements Exception {}

class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  static const MethodChannel _lockChannel = MethodChannel('lanjet/locks');
  static const int _udpPort = 53318;

  HttpServer? server;
  int serverPort = 8080;
  RawDatagramSocket? udp;
  Timer? heartbeatTimer;
  Timer? discoveryTimer;
  Timer? receiveIdleTimer;

  final Map<String, Peer> peers = {};
  final TextEditingController ipController = TextEditingController();
  final TextEditingController nameController = TextEditingController();

  String localIp = '...';
  String deviceName = 'LanJet';
  String serverStatus = 'Starting server...';
  String receiveDir = '';
  String? selectedFile;

  bool showDevices = true;
  bool scanning = false;

  bool sending = false;
  bool lastCompletedSend = false;
  bool cancelSendRequested = false;
  double sendProgress = 0;
  double sendSpeedMb = 0;
  String sendStatus = 'Idle';
  String sendFileName = '';
  String sendTarget = '';
  HttpClient? activeSendClient;

  bool receiving = false;
  bool lastCompletedReceive = false;
  bool cancelReceiveRequested = false;
  double receiveProgress = 0;
  double receiveSpeedMb = 0;
  String receiveStatus = 'Idle';
  String receiveFileName = '';
  String receiveFrom = '';
  DateTime receiveSessionStart = DateTime.now();
  int receiveSessionStartBytes = 0;
  DateTime lastReceiveUi = DateTime.fromMillisecondsSinceEpoch(0);

  final List<String> logs = [];

  @override
  void initState() {
    super.initState();
    _acquireLocks();
    initApp();
    heartbeatTimer = Timer.periodic(const Duration(seconds: 3), (_) {
      sendUdpAnnounce();
      ensureServerAlive();
    });
    discoveryTimer = Timer.periodic(const Duration(seconds: 12), (_) {
      if (peers.isEmpty && !scanning) {
        scanLan(silent: true);
      }
    });
  }

  @override
  void dispose() {
    heartbeatTimer?.cancel();
    discoveryTimer?.cancel();
    receiveIdleTimer?.cancel();
    activeSendClient?.close(force: true);
    udp?.close();
    server?.close(force: true);
    ipController.dispose();
    nameController.dispose();
    _releaseLocks();
    super.dispose();
  }

  Future<void> _acquireLocks() async {
    try {
      await WakelockPlus.enable();
    } catch (_) {}
    if (Platform.isAndroid) {
      try {
        await _lockChannel.invokeMethod('acquire');
      } catch (_) {}
    }
  }

  Future<void> _releaseLocks() async {
    try {
      await WakelockPlus.disable();
    } catch (_) {}
    if (Platform.isAndroid) {
      try {
        await _lockChannel.invokeMethod('release');
      } catch (_) {}
    }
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
      try {
        dir = await getExternalStorageDirectory();
      } catch (_) {}
    }
    dir ??= await getApplicationDocumentsDirectory();

    final recv = Directory('${dir.path}${Platform.pathSeparator}LanJetReceived');
    await recv.create(recursive: true);
    receiveDir = recv.path;

    if (mounted) setState(() {});

    await startServer();
    await startUdp();
    Future.delayed(const Duration(seconds: 2), () {
      if (mounted) scanLan(silent: true);
    });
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

  void resetReceiveIdleTimer() {
    receiveIdleTimer?.cancel();
    receiveIdleTimer = Timer(const Duration(seconds: 8), () {
      if (mounted && receiving) {
        setState(() {
          receiving = false;
          receiveProgress = 0;
          receiveSpeedMb = 0;
          receiveStatus =
              'Receive idle / interrupted (partial saved for resume)';
        });
      }
    });
  }

  Future<void> _verifyReceivedFile(
    String finalPath,
    String expectedHash,
    String safeName,
    String fromName,
    String remoteIp,
  ) async {
    try {
      final digest = await hashFile(File(finalPath));
      if (digest == expectedHash) {
        addLog('SHA-256 OK: $safeName');
        if (mounted) {
          setState(() {
            receiveStatus =
                'Received successfully (SHA-256 OK): $safeName from $fromName ($remoteIp)';
          });
        }
      } else {
        addLog('SHA-256 MISMATCH: $safeName');
        if (mounted) {
          setState(() {
            lastCompletedReceive = false;
            receiveStatus =
                'Received but SHA-256 MISMATCH: $safeName from $fromName ($remoteIp)';
          });
        }
      }
    } catch (e) {
      addLog('Hash error: $e');
    }
  }

  Future<void> handleRequest(HttpRequest req) async {
    RandomAccessFile? raf;
    bool responseClosed = false;

    try {
      if (req.uri.path == '/ping') {
        req.response.headers.contentType = ContentType.json;
        req.response.write(jsonEncode({
          'app': 'lanjet',
          'name': deviceName,
          'port': serverPort,
          'platform': Platform.operatingSystem,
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
          if (cancelReceiveRequested) {
            cancelReceiveRequested = false;
            req.response.statusCode = 499;
            req.response.write('cancelled');
            await req.response.close();
            return;
          }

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

          if (!receiving || receiveFileName != safeName) {
            receiveSessionStart = DateTime.now();
            receiveSessionStartBytes = curLen;
          }
          receiving = true;
          lastCompletedReceive = false;
          receiveFileName = safeName;
          receiveFrom = '$fromName ($remoteIp)';
          receiveProgress =
              total > 0 ? (curLen / total).clamp(0.0, 1.0).toDouble() : 0;
          receiveStatus =
              'Receiving $safeName from $receiveFrom: ${(receiveProgress * 100).toStringAsFixed(1)}%';

          resetReceiveIdleTimer();
          raf = await partFile.open(mode: FileMode.append);
          int newLen = curLen;
          int receivedThisChunk = 0;
          final expectedChunk = req.contentLength;

          await for (final chunk in req) {
            if (cancelReceiveRequested) {
              cancelReceiveRequested = false;
              throw RemoteCancelledException();
            }
            await raf.writeFrom(chunk);
            receivedThisChunk += chunk.length;
            newLen += chunk.length;
            resetReceiveIdleTimer();

            final now = DateTime.now();
            if (mounted &&
                now.difference(lastReceiveUi).inMilliseconds >= 150) {
              lastReceiveUi = now;
              final el =
                  now.difference(receiveSessionStart).inMilliseconds / 1000.0;
              final bytes = newLen - receiveSessionStartBytes;
              setState(() {
                receiveProgress =
                    total > 0 ? (newLen / total).clamp(0.0, 1.0).toDouble() : 0;
                receiveSpeedMb = el > 0 ? (bytes / 1e6) / el : 0;
                receiveStatus =
                    'Receiving $safeName from $receiveFrom: ${(receiveProgress * 100).toStringAsFixed(1)}%';
              });
            }
          }

          await raf.flush();
          await raf.close();
          raf = null;

          if (expectedChunk > 0 && receivedThisChunk < expectedChunk) {
            receiveIdleTimer?.cancel();
            receiving = false;
            if (mounted) {
              setState(() {
                receiveProgress = total > 0
                    ? (newLen / total).clamp(0.0, 1.0).toDouble()
                    : 0;
                receiveSpeedMb = 0;
                receiveStatus =
                    'Receive interrupted mid-chunk ($safeName at ${(receiveProgress * 100).toStringAsFixed(1)}%) - partial saved for resume';
              });
            }
            req.response.statusCode = 500;
            req.response.write('incomplete chunk');
            await req.response.close();
            responseClosed = true;
            return;
          }

          if (total > 0 && newLen >= total) {
            final existing = File(finalPath);
            if (await existing.exists()) await existing.delete();
            await partFile.rename(finalPath);
            receiveIdleTimer?.cancel();
            receiving = false;
            if (mounted) {
              setState(() {
                receiveProgress = 1.0;
                receiveSpeedMb = 0;
                lastCompletedReceive = true;
                receiveStatus =
                    'Received successfully: $safeName from $receiveFrom';
              });
            }
            addLog('Received from $receiveFrom: $safeName');

            req.response.headers.contentType = ContentType.json;
            req.response.write(jsonEncode({'offset': newLen}));
            await req.response.close();
            responseClosed = true;

            if (expectedHash.isNotEmpty) {
              unawaited(
                _verifyReceivedFile(
                  finalPath,
                  expectedHash,
                  safeName,
                  fromName,
                  remoteIp,
                ),
              );
            }
            return;
          }

          final now = DateTime.now();
          if (mounted && now.difference(lastReceiveUi).inMilliseconds >= 150) {
            lastReceiveUi = now;
            final el =
                now.difference(receiveSessionStart).inMilliseconds / 1000.0;
            final bytes = newLen - receiveSessionStartBytes;
            setState(() {
              receiveProgress =
                  total > 0 ? (newLen / total).clamp(0.0, 1.0).toDouble() : 0;
              receiveSpeedMb = el > 0 ? (bytes / 1e6) / el : 0;
              receiveStatus =
                  'Receiving $safeName from $receiveFrom: ${(receiveProgress * 100).toStringAsFixed(1)}%';
            });
          }

          req.response.headers.contentType = ContentType.json;
          req.response.write(jsonEncode({'offset': newLen}));
          await req.response.close();
          responseClosed = true;
          return;
        }
      }

      req.response.statusCode = 404;
      await req.response.close();
    } on RemoteCancelledException {
      try {
        await raf?.flush();
        await raf?.close();
      } catch (_) {}
      receiveIdleTimer?.cancel();
      if (mounted) {
        setState(() {
          receiving = false;
          receiveProgress = 0;
          receiveSpeedMb = 0;
          receiveStatus = 'Receive cancelled by user (partial saved)';
        });
      }
      if (!responseClosed) {
        try {
          req.response.statusCode = 499;
          req.response.write('cancelled');
          await req.response.close();
        } catch (_) {}
      }
    } catch (e) {
      try {
        await raf?.flush();
        await raf?.close();
      } catch (_) {}
      receiveIdleTimer?.cancel();
      if (mounted) {
        setState(() {
          receiving = false;
          receiveProgress = 0;
          receiveSpeedMb = 0;
          receiveStatus = 'Receive error: $e';
        });
      }
      addLog('Receive error: $e');
      if (!responseClosed) {
        try {
          req.response.statusCode = 500;
          req.response.write('$e');
          await req.response.close();
        } catch (_) {}
      }
    }
  }

  Future<void> startUdp() async {
    try {
      udp?.close();
      udp = await RawDatagramSocket.bind(
        InternetAddress.anyIPv4,
        _udpPort,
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
              final platform = (map['platform'] as String?) ?? '';
              if (name.isEmpty || name.toLowerCase() == 'localhost') {
                name = 'Device ${ip.split('.').last}';
              }

              if (ip != localIp && ip != '127.0.0.1' && mounted) {
                setState(() {
                  peers[ip] = Peer(
                    name: name,
                    ip: ip,
                    port: port,
                    platform: platform,
                  );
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
      'platform': Platform.operatingSystem,
    }));

    try {
      udp?.send(payload, InternetAddress('255.255.255.255'), _udpPort);
    } catch (_) {}
    try {
      udp?.send(payload, InternetAddress('224.0.0.167'), _udpPort);
    } catch (_) {}

    final parts = localIp.split('.');
    if (parts.length == 4) {
      final prefix = '${parts[0]}.${parts[1]}.${parts[2]}';
      try {
        udp?.send(payload, InternetAddress('$prefix.255'), _udpPort);
      } catch (_) {}

      final myLast = int.tryParse(parts[3]) ?? 0;
      for (int i = 1; i <= 254; i++) {
        if (i == myLast) continue;
        try {
          udp?.send(payload, InternetAddress('$prefix.$i'), _udpPort);
        } catch (_) {}
      }
    }
  }

  Future<void> scanLan({bool silent = false}) async {
    if (scanning) return;
    scanning = true;
    if (!silent) {
      addLog('Scanning local network...');
    }

    sendUdpAnnounce();

    final parts = localIp.split('.');
    if (parts.length != 4) {
      scanning = false;
      return;
    }
    final prefix = '${parts[0]}.${parts[1]}.${parts[2]}';
    final ips = <String>[];
    for (int i = 1; i <= 254; i++) {
      final ip = '$prefix.$i';
      if (ip != localIp) ips.add(ip);
    }

    int index = 0;
    Future<void> worker() async {
      final client = HttpClient()
        ..connectionTimeout = const Duration(milliseconds: 250);
      client.idleTimeout = const Duration(seconds: 1);
      while (index < ips.length) {
        final ip = ips[index++];
        for (final port in [8080, 8081, 8082, 8088]) {
          try {
            final req = await client.getUrl(Uri.parse('http://$ip:$port/ping'));
            final resp =
                await req.close().timeout(const Duration(milliseconds: 350));
            final body = await utf8.decoder
                .bind(resp)
                .join()
                .timeout(const Duration(milliseconds: 350));
            if (resp.statusCode == 200 && body.contains('"app":"lanjet"')) {
              final map = jsonDecode(body) as Map<String, dynamic>;
              final name = (map['name'] as String?) ?? 'Device $ip';
              final p = (map['port'] as num?)?.toInt() ?? port;
              final platform = (map['platform'] as String?) ?? '';
              if (mounted && ip != localIp) {
                setState(() {
                  peers[ip] = Peer(
                    name: name,
                    ip: ip,
                    port: p,
                    platform: platform,
                  );
                });
              }
              break;
            }
          } catch (_) {}
        }
      }
      client.close(force: true);
    }

    await Future.wait(List.generate(50, (_) => worker()));
    scanning = false;
    if (!silent) {
      addLog('Scan done. Devices found: ${peers.length}');
    }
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
          receiveStatus = 'Save folder: $path';
        });
      }
      addLog('Save folder changed: $path');
    } catch (e) {
      if (mounted) {
        setState(() {
          receiveStatus = 'Folder not writable: $e';
        });
      }
    }
  }

  Future<void> pickFile() async {
    if (sending) return;
    final result = await FilePicker.platform.pickFiles(allowMultiple: false);
    if (result != null && result.files.single.path != null) {
      final p = result.files.single.path!;
      if (receiving &&
          receiveFileName.isNotEmpty &&
          p == '$receiveDir${Platform.pathSeparator}$receiveFileName') {
        if (mounted) {
          setState(() {
            sendStatus =
                'Cannot send file that is currently being received';
          });
        }
        return;
      }
      if (mounted) {
        setState(() {
          selectedFile = p;
          lastCompletedSend = false;
          sendProgress = 0;
          sendSpeedMb = 0;
          sendFileName = p.split(Platform.pathSeparator).last;
          sendStatus = 'Selected: $sendFileName';
        });
      }
    }
  }

  Future<int> fetchServerOffset(
    HttpClient client,
    String host,
    int port,
    String qName,
    String qFrom,
  ) async {
    final headUri = Uri.parse(
      'http://$host:$port/upload?name=$qName&fromName=$qFrom',
    );
    final headReq = await client.headUrl(headUri);
    final headResp = await headReq.close();
    final val = int.tryParse(headResp.headers.value('x-offset') ?? '0') ?? 0;
    await headResp.drain<void>();
    return val;
  }

  Future<void> postChunk(
    HttpClient client,
    String host,
    int port,
    String qName,
    String qFrom,
    int startOffset,
    int total,
    List<int> bytes,
    String? finalHash,
  ) async {
    final uri = Uri.parse(
      'http://$host:$port/upload?name=$qName&fromName=$qFrom&offset=$startOffset&total=$total'
      '${finalHash != null ? '&sha256=$finalHash' : ''}',
    );
    final post = await client.postUrl(uri);
    post.headers.set(HttpHeaders.connectionHeader, 'keep-alive');
    post.contentLength = bytes.length;
    if (bytes.isNotEmpty) post.add(bytes);
    final resp = await post.close();
    final body = await utf8.decoder.bind(resp).join();
    if (resp.statusCode == 499) {
      throw RemoteCancelledException();
    }
    if (resp.statusCode != 200) {
      throw Exception('HTTP ${resp.statusCode}: $body');
    }
  }

  Future<void> sendTo(String host, int port) async {
    final path = selectedFile;
    final cleanHost = host.trim();
    if (path == null || cleanHost.isEmpty) {
      if (mounted) {
        setState(() {
          sendStatus = 'Select a file and device IP:port first';
        });
      }
      return;
    }
    if (sending) return;

    cancelSendRequested = false;
    lastCompletedSend = false;

    setState(() {
      sending = true;
      sendProgress = 0;
      sendSpeedMb = 0;
      sendTarget = '$cleanHost:$port';
      sendStatus = 'Connecting to $sendTarget ...';
    });

    await _acquireLocks();

    HttpClient client = HttpClient()
      ..connectionTimeout = const Duration(seconds: 15);
    client.idleTimeout = const Duration(minutes: 5);
    activeSendClient = client;

    RandomAccessFile? raf;

    try {
      final file = File(path);
      final total = await file.length();
      final name = path.split(Platform.pathSeparator).last;
      sendFileName = name;
      final qName = Uri.encodeQueryComponent(name);
      final qFrom = Uri.encodeQueryComponent(deviceName);

      int offset = await fetchServerOffset(
        client,
        cleanHost,
        port,
        qName,
        qFrom,
      );
      if (offset < 0 || offset > total) offset = 0;

      bool hashValid = offset == 0;
      final digestSink = DigestSink();
      final hashSink = sha256.startChunkedConversion(digestSink);

      raf = await file.open();
      await raf.setPosition(offset);

      const int chunkSize = 1024 * 1024;
      final sw = Stopwatch()..start();
      int runBytes = 0;
      int consecutiveErrors = 0;

      while (offset < total) {
        if (cancelSendRequested) {
          throw Exception('Cancelled by user');
        }

        final chunkStart = offset;
        final int toRead = math.min<int>(chunkSize, total - chunkStart);
        await raf.setPosition(chunkStart);
        final bytes = await raf.read(toRead);
        if (bytes.isEmpty) {
          throw Exception('Unexpected EOF reading file at $chunkStart');
        }

        if (hashValid) {
          hashSink.add(bytes);
        }

        final isFinal = chunkStart + bytes.length >= total;
        String? finalHash;
        if (isFinal && hashValid) {
          hashSink.close();
          finalHash = digestSink.value?.toString();
        }

        bool done = false;
        bool advancedByServer = false;

        while (!done) {
          if (cancelSendRequested) {
            throw Exception('Cancelled by user');
          }
          try {
            await postChunk(
              client,
              cleanHost,
              port,
              qName,
              qFrom,
              chunkStart,
              total,
              bytes,
              finalHash,
            );
            done = true;
            consecutiveErrors = 0;
          } on RemoteCancelledException {
            throw Exception('Receiver cancelled the transfer');
          } catch (e) {
            if (cancelSendRequested) {
              throw Exception('Cancelled by user');
            }
            consecutiveErrors++;
            hashValid = false;
            if (consecutiveErrors > 40) {
              rethrow;
            }

            try {
              client.close(force: true);
            } catch (_) {}
            client = HttpClient()
              ..connectionTimeout = const Duration(seconds: 15);
            client.idleTimeout = const Duration(minutes: 5);
            activeSendClient = client;

            await Future.delayed(
              Duration(
                milliseconds:
                    math.min<int>(2000, 300 * consecutiveErrors),
              ),
            );

            int serverOffset;
            try {
              serverOffset = await fetchServerOffset(
                client,
                cleanHost,
                port,
                qName,
                qFrom,
              );
            } catch (_) {
              await Future.delayed(const Duration(milliseconds: 500));
              continue;
            }

            if (serverOffset == chunkStart + bytes.length) {
              done = true;
              consecutiveErrors = 0;
            } else if (serverOffset != chunkStart) {
              offset = serverOffset;
              await raf.setPosition(offset);
              advancedByServer = true;
              done = true;
            } else {
              await raf.setPosition(chunkStart);
            }
          }
        }

        if (advancedByServer) {
          final sec = sw.elapsedMilliseconds / 1000.0;
          if (mounted) {
            setState(() {
              sendProgress =
                  total == 0 ? 1 : (offset / total).clamp(0.0, 1.0).toDouble();
              sendSpeedMb = sec > 0 ? (runBytes / 1e6) / sec : 0;
              sendStatus =
                  'Resuming $name to $cleanHost:$port: ${(sendProgress * 100).toStringAsFixed(1)}%';
            });
          }
          continue;
        }

        offset = chunkStart + bytes.length;
        runBytes += bytes.length;

        final sec = sw.elapsedMilliseconds / 1000.0;
        if (mounted) {
          setState(() {
            sendProgress =
                total == 0 ? 1 : (offset / total).clamp(0.0, 1.0).toDouble();
            sendSpeedMb = sec > 0 ? (runBytes / 1e6) / sec : 0;
            sendStatus =
                'Sending $name to $cleanHost:$port: ${(sendProgress * 100).toStringAsFixed(1)}%';
          });
        }
      }

      await raf.close();
      raf = null;

      if (mounted) {
        setState(() {
          sending = false;
          lastCompletedSend = true;
          sendProgress = 1.0;
          sendSpeedMb = 0;
          sendStatus =
              'Sent successfully: $name to $cleanHost:$port from $deviceName';
        });
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(content: Text('Sent: $name')),
        );
      }
      addLog('Sent to $cleanHost:$port: $name');
    } catch (e) {
      try {
        await raf?.close();
      } catch (_) {}
      if (mounted) {
        setState(() {
          sending = false;
          lastCompletedSend = false;
          sendProgress = 0;
          sendSpeedMb = 0;
          sendStatus = cancelSendRequested
              ? 'Send cancelled by user (partial saved on receiver, press Send to resume)'
              : 'Send error: $e (press Send to resume)';
        });
      }
      addLog(
        cancelSendRequested
            ? 'Send cancelled: $path'
            : 'Send error to $cleanHost:$port: $e',
      );
    } finally {
      activeSendClient = null;
      try {
        client.close(force: true);
      } catch (_) {}
    }
  }

  void cancelSend() {
    cancelSendRequested = true;
    try {
      activeSendClient?.close(force: true);
    } catch (_) {}
    if (mounted) {
      setState(() {
        sendStatus = 'Cancelling send...';
      });
    }
  }

  void cancelReceive() {
    cancelReceiveRequested = true;
    receiveIdleTimer?.cancel();
    if (mounted) {
      setState(() {
        receiving = false;
        receiveProgress = 0;
        receiveSpeedMb = 0;
        receiveStatus = 'Receive cancelled by user (partial saved)';
      });
    }
    addLog('Receive cancelled by user');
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
        if (logs.length > 12) logs.removeLast();
      });
    }
  }

  Color? _statusColor(String status, bool completed) {
    if (completed) return Colors.greenAccent;
    if (status.startsWith('Send error') ||
        status.startsWith('Receive error') ||
        status.startsWith('Receive interrupted') ||
        status.contains('mismatch') ||
        status.contains('cancelled') ||
        status.contains('Cannot')) {
      return Colors.redAccent;
    }
    return null;
  }

  Widget _buildSendCard() {
    final bool ok = lastCompletedSend && !sending;
    return Card(
      margin: const EdgeInsets.only(bottom: 10),
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text(
              'SENDING',
              style: TextStyle(fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 4),
            Text(
              sendStatus,
              style: TextStyle(
                fontWeight: FontWeight.bold,
                color: _statusColor(sendStatus, ok),
              ),
            ),
            const SizedBox(height: 6),
            LinearProgressIndicator(
              value: sendProgress,
              color: ok ? Colors.greenAccent : null,
            ),
            const SizedBox(height: 4),
            Row(
              children: [
                Text(
                  '${(sendProgress * 100).toStringAsFixed(1)}% | ${sendSpeedMb.toStringAsFixed(2)} MB/s',
                ),
                const Spacer(),
                if (sending)
                  TextButton(
                    onPressed: cancelSend,
                    child: const Text(
                      'Cancel Send',
                      style: TextStyle(color: Colors.redAccent),
                    ),
                  ),
              ],
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildReceiveCard() {
    final bool ok = lastCompletedReceive && !receiving;
    return Card(
      margin: const EdgeInsets.only(bottom: 10),
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text(
              'RECEIVING',
              style: TextStyle(fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 4),
            Text(
              receiveStatus,
              style: TextStyle(
                fontWeight: FontWeight.bold,
                color: _statusColor(receiveStatus, ok),
              ),
            ),
            if (receiveFileName.isNotEmpty || receiveFrom.isNotEmpty) ...[
              const SizedBox(height: 2),
              Text(
                'File: $receiveFileName   From: $receiveFrom',
                style: const TextStyle(fontSize: 12),
              ),
            ],
            const SizedBox(height: 6),
            LinearProgressIndicator(
              value: receiveProgress,
              color: ok ? Colors.greenAccent : null,
            ),
            const SizedBox(height: 4),
            Row(
              children: [
                Text(
                  '${(receiveProgress * 100).toStringAsFixed(1)}% | ${receiveSpeedMb.toStringAsFixed(2)} MB/s',
                ),
                const Spacer(),
                if (receiving)
                  TextButton(
                    onPressed: cancelReceive,
                    child: const Text(
                      'Cancel Receive',
                      style: TextStyle(color: Colors.redAccent),
                    ),
                  ),
              ],
            ),
          ],
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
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
                child: const Text('Restart'),
              ),
              TextButton(
                onPressed: () => scanLan(silent: false),
                child: const Text('Scan LAN'),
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
          Row(
            children: [
              const Text(
                'Discovered devices',
                style: TextStyle(fontWeight: FontWeight.bold),
              ),
              const Spacer(),
              TextButton(
                onPressed: () => scanLan(silent: false),
                child: const Text('Scan'),
              ),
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
              const Text('None yet (same Wi-Fi, keep app open, press Scan)'),
            ...peers.values.map(
              (peer) => ListTile(
                dense: true,
                title: Text(
                  peer.platform.isNotEmpty
                      ? '${peer.name} (${peer.platform})'
                      : peer.name,
                ),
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
            onPressed: sending ? null : pickFile,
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
          const SizedBox(height: 12),
          _buildSendCard(),
          _buildReceiveCard(),
          const SizedBox(height: 8),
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
