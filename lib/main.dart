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

class TransferStopped implements Exception {
  TransferStopped(this.message);
  final String message;

  @override
  String toString() => message;
}

class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> with WidgetsBindingObserver {
  static const MethodChannel _lockChannel = MethodChannel('lanjet/locks');
  static const MethodChannel _safChannel = MethodChannel('lanjet/saf');
  static const int _udpPort = 53318;
  static const String _multicastGroup = '224.0.0.167';
  static const Duration _stallTimeout = Duration(seconds: 25);

  static const int _chunkSize = 8 * 1024 * 1024;
  static const int _streamSliceSize = 128 * 1024;
  static const int _maxSendWorkers = 2;
  static const int _maxReceiveUploads = 2;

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
  String safTreeUri = '';
  String prefsFilePath = '';
  String? selectedFile;
  String? lastSendHost;
  int? lastSendPort;
  bool interruptedByBackground = false;
  bool userCancelledSend = false;

  // 0 = Unlimited, 1..100 = MB/s real streaming rate limit
  double sendSpeedLimitMb = 0;

  bool showDevices = true;
  bool scanning = false;

  bool sending = false;
  bool lastCompletedSend = false;
  bool cancelSendRequested = false;
  double sendProgress = 0;
  double sendSpeedMb = 0;
  String sendStatus = 'Idle';
  final Set<HttpClient> _activeSendClients = {};

  bool receiving = false;
  bool lastCompletedReceive = false;
  double receiveProgress = 0;
  double receiveSpeedMb = 0;
  String receiveStatus = 'Idle';
  String receiveFileName = '';
  String receiveFrom = '';
  int _activeUploadCount = 0;
  Future<void> _diskWriteQueue = Future<void>.value();
  String? sessionKey;
  String? cancelledKey;
  DateTime cancelUntil = DateTime.fromMillisecondsSinceEpoch(0);
  final Map<String, String> completedUploads = {};
  DateTime receiveSessionStart = DateTime.now();
  int receiveSessionStartBytes = 0;
  DateTime lastReceiveUi = DateTime.fromMillisecondsSinceEpoch(0);

  final List<String> logs = [];

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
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
    WidgetsBinding.instance.removeObserver(this);
    heartbeatTimer?.cancel();
    discoveryTimer?.cancel();
    receiveIdleTimer?.cancel();
    _closeAllSendClients();
    udp?.close();
    server?.close(force: true);
    ipController.dispose();
    nameController.dispose();
    _releaseLocks();
    super.dispose();
  }

  void _closeAllSendClients() {
    for (final c in _activeSendClients.toList()) {
      try {
        c.close(force: true);
      } catch (_) {}
    }
    _activeSendClients.clear();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.paused ||
        state == AppLifecycleState.hidden ||
        state == AppLifecycleState.inactive) {
      if (sending && !userCancelledSend) {
        interruptedByBackground = true;
      }
      unawaited(_acquireLocks());
    } else if (state == AppLifecycleState.resumed) {
      unawaited(_acquireLocks());
      unawaited(ensureServerAlive());
      sendUdpAnnounce();
      if (!sending &&
          interruptedByBackground &&
          !userCancelledSend &&
          selectedFile != null &&
          lastSendHost != null &&
          lastSendPort != null) {
        interruptedByBackground = false;
        addLog('Resuming send after returning from background...');
        unawaited(sendTo(lastSendHost!, lastSendPort!, isAutoResume: true));
      }
    }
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

  Future<void> _savePrefs() async {
    if (prefsFilePath.isEmpty) return;
    try {
      final f = File(prefsFilePath);
      await f.writeAsString(jsonEncode({
        'receiveDir': receiveDir,
        'safTreeUri': safTreeUri,
        'sendSpeedLimitMb': sendSpeedLimitMb,
      }));
    } catch (_) {}
  }

  Future<void> _loadPrefs() async {
    if (prefsFilePath.isEmpty) return;
    try {
      final f = File(prefsFilePath);
      if (!await f.exists()) return;
      final data = jsonDecode(await f.readAsString()) as Map<String, dynamic>;
      final savedDir = (data['receiveDir'] as String?) ?? '';
      if (savedDir.isNotEmpty) {
        final d = Directory(savedDir);
        if (await d.exists()) {
          receiveDir = savedDir;
        }
      }
      safTreeUri = (data['safTreeUri'] as String?) ?? '';
      final limit = (data['sendSpeedLimitMb'] as num?)?.toDouble();
      if (limit != null) {
        sendSpeedLimitMb = limit.clamp(0, 100);
      }
    } catch (_) {}
  }

  Future<void> chooseSafFolder() async {
    if (!Platform.isAndroid || receiving) return;
    try {
      final uri = await _safChannel.invokeMethod<String>('pickFolderUri');
      if (uri == null || uri.isEmpty) return;
      safTreeUri = uri;
      await _savePrefs();
      if (mounted) {
        setState(() => receiveStatus = 'SAF export folder linked');
      }
      addLog('SAF save folder linked');
    } catch (e) {
      addLog('SAF picker error: $e');
    }
  }

  Future<void> _exportCompletedFile(String finalPath, String safeName) async {
    if (!Platform.isAndroid || safTreeUri.isEmpty) return;
    try {
      final ok = await _safChannel.invokeMethod<bool>('exportFile', {
        'treeUri': safTreeUri,
        'srcPath': finalPath,
        'fileName': safeName,
      });
      addLog(
        ok == true
            ? 'Exported to selected folder: $safeName'
            : 'SAF export failed; kept in $receiveDir',
      );
    } catch (e) {
      addLog('SAF export error: $e');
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

    final appDoc = await getApplicationDocumentsDirectory();
    prefsFilePath = '${appDoc.path}${Platform.pathSeparator}lanjet_prefs.json';

    Directory? dir;
    if (Platform.isAndroid) {
      try {
        dir = await getExternalStorageDirectory();
      } catch (_) {}
    }
    dir ??= appDoc;

    final recv = Directory('${dir.path}${Platform.pathSeparator}LanJetReceived');
    await recv.create(recursive: true);
    receiveDir = recv.path;

    await _loadPrefs();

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
      final all = [
        for (final iface in ifaces)
          for (final addr in iface.addresses)
            if (!addr.isLoopback) addr.address,
      ];
      final lan = RegExp(r'^(192\.168\.|10\.|172\.(1[6-9]|2\d|3[01])\.)');
      for (final prefix in [RegExp(r'^192\.168\.'), lan]) {
        for (final ip in all) {
          if (prefix.hasMatch(ip)) return ip;
        }
      }
      if (all.isNotEmpty) return all.first;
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
        bound.idleTimeout = const Duration(seconds: 180);
        server = bound;
        serverPort = candidatePort;

        bound.listen(
          handleRequest,
          onError: (Object e) {
            if (mounted) {
              setState(() => serverStatus = 'Server stream error: $e');
            }
          },
          onDone: () {
            if (server != bound) return;
            server = null;
            if (mounted) {
              setState(() => serverStatus = 'Server stopped');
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
      setState(() => serverStatus = 'Server ERROR: $lastErr');
    }
  }

  Future<void> restartServer() async {
    final old = server;
    server = null;
    try {
      await old?.close(force: true);
    } catch (_) {}
    if (mounted) {
      setState(() => serverStatus = 'Restarting server...');
    }
    await startServer();
  }

  Future<String> hashFile(File file) async {
    final digest = await sha256.bind(file.openRead()).first;
    return digest.toString();
  }

  Future<void> _safeCloseResponse(HttpRequest req) async {
    try {
      await req.response.close();
    } catch (_) {}
  }

  Future<void> _reply(HttpRequest req, int code, {int? offset}) async {
    try {
      req.response.statusCode = code;
      if (offset != null) {
        req.response.headers.set('X-Offset', offset.toString());
        req.response.headers.contentType = ContentType.json;
        req.response.write(jsonEncode({'offset': offset}));
      }
    } catch (_) {}
    await _safeCloseResponse(req);
  }

  Future<void> _reject(HttpRequest req, int code, {int? offset}) async {
    try {
      await req.timeout(_stallTimeout).drain<void>();
    } catch (_) {}
    await _reply(req, code, offset: offset);
  }

  bool _isCancelled(String key) =>
      key == cancelledKey && DateTime.now().isBefore(cancelUntil);

  void _endReceive(String status) {
    receiveIdleTimer?.cancel();
    receiving = false;
    sessionKey = null;
    if (mounted) {
      setState(() {
        receiveProgress = 0;
        receiveSpeedMb = 0;
        receiveStatus = status;
      });
    }
    addLog(status);
  }

  void _showReceive(int length, int total) {
    if (!mounted) return;
    lastReceiveUi = DateTime.now();
    final sec =
        lastReceiveUi.difference(receiveSessionStart).inMilliseconds / 1000.0;
    setState(() {
      receiveProgress =
          total > 0 ? (length / total).clamp(0.0, 1.0).toDouble() : 0;
      receiveSpeedMb =
          sec > 0 ? ((length - receiveSessionStartBytes) / 1e6) / sec : 0;
      receiveStatus = 'Receiving $receiveFileName from $receiveFrom: '
          '${(receiveProgress * 100).toStringAsFixed(1)}%';
    });
  }

  Future<T> _runSerializedDisk<T>(Future<T> Function() action) async {
    final completer = Completer<void>();
    final prev = _diskWriteQueue;
    _diskWriteQueue = completer.future;
    await prev;
    try {
      return await action();
    } finally {
      completer.complete();
    }
  }

  Future<void> handleRequest(HttpRequest req) async {
    try {
      if (req.uri.path == '/ping') {
        req.response.headers.contentType = ContentType.json;
        req.response.write(jsonEncode({
          'app': 'lanjet',
          'name': deviceName,
          'port': serverPort,
          'platform': Platform.operatingSystem,
        }));
        await _safeCloseResponse(req);
        return;
      }

      if (req.uri.path != '/upload' ||
          (req.method != 'HEAD' && req.method != 'POST')) {
        await _reply(req, 404);
        return;
      }
      if (receiveDir.isEmpty) {
        await _reject(req, 500);
        return;
      }

      var safeName = (req.uri.queryParameters['name'] ?? 'file.bin')
          .replaceAll(RegExp(r'[\\/:*?"<>|\x00-\x1f]'), '_');
      if (safeName.isEmpty || safeName == '.' || safeName == '..') {
        safeName = 'file.bin';
      }
      final fromName = (req.uri.queryParameters['fromName'] ?? 'Unknown')
          .replaceAll(RegExp(r'[\r\n]'), ' ');
      final finalPath = '$receiveDir${Platform.pathSeparator}$safeName';
      final partFile = File('$finalPath.part');

      if (req.method == 'HEAD') {
        final len = await partFile.exists() ? await partFile.length() : 0;
        req.response.headers.set('X-Offset', len.toString());
        await _safeCloseResponse(req);
        return;
      }

      if (_activeUploadCount >= _maxReceiveUploads) {
        await _reject(req, 503);
        return;
      }

      await _handleChunk(req, safeName, fromName, finalPath, partFile);
    } catch (e) {
      addLog('Request error: $e');
      await _safeCloseResponse(req);
    }
  }

  Future<void> _handleChunk(
    HttpRequest req,
    String safeName,
    String fromName,
    String finalPath,
    File partFile,
  ) async {
    _activeUploadCount++;
    final key = '$safeName|$fromName';

    try {
      final query = req.uri.queryParameters;
      final offset = int.tryParse(query['offset'] ?? '') ?? -1;
      final total = int.tryParse(query['total'] ?? '') ?? -1;
      final expectedHash = query['sha256'] ?? '';
      if (offset < 0 || total < 0) {
        await _reject(req, 400);
        return;
      }
      if (_isCancelled(key)) {
        await _reject(req, 499);
        return;
      }

      var curLen = await partFile.exists() ? await partFile.length() : 0;
      if (offset == 0 && curLen > total) {
        await partFile.delete();
        curLen = 0;
      }

      final sig = '$total|$expectedHash';
      if (offset == total &&
          req.contentLength == 0 &&
          (completedUploads[key] == sig ||
              (expectedHash.isNotEmpty &&
                  completedUploads[key]?.startsWith('$total|') == true)) &&
          !(await partFile.exists())) {
        receiveIdleTimer?.cancel();
        receiving = false;
        sessionKey = null;
        if (mounted) {
          setState(() {
            receiveProgress = 1;
            receiveSpeedMb = 0;
            lastCompletedReceive = true;
            receiveStatus = 'Received successfully: $safeName from $receiveFrom';
          });
        }
        await _reject(req, 200, offset: total);
        return;
      }

      receiveIdleTimer?.cancel();
      if (!receiving || sessionKey != key) {
        receiveSessionStart = DateTime.now();
        receiveSessionStartBytes = curLen;
        unawaited(_acquireLocks());
      }
      sessionKey = key;
      receiving = true;
      lastCompletedReceive = false;
      receiveFileName = safeName;
      final remoteIp =
          req.connectionInfo?.remoteAddress.address ?? 'unknown-ip';
      receiveFrom = '$fromName ($remoteIp)';
      _showReceive(curLen, total);

      var newLen = offset;
      var cancelled = false;

      await for (final chunk in req.timeout(_stallTimeout)) {
        cancelled = cancelled || _isCancelled(key);
        if (cancelled) continue;
        final writeOffset = newLen;
        await _runSerializedDisk(() async {
          final raf = await partFile.open(mode: FileMode.writeOnlyAppend);
          try {
            await raf.setPosition(writeOffset);
            await raf.writeFrom(chunk);
          } finally {
            await raf.close();
          }
        });
        newLen += chunk.length;
        if (DateTime.now().difference(lastReceiveUi).inMilliseconds >= 120) {
          _showReceive(math.max(curLen, newLen), total);
        }
      }

      if (cancelled) {
        _endReceive('Receive cancelled (partial saved for resume)');
        await _reply(req, 499);
        return;
      }

      final diskLen = await partFile.exists() ? await partFile.length() : 0;
      if (diskLen < total) {
        _showReceive(diskLen, total);
        receiveIdleTimer = Timer(_stallTimeout, () {
          if (receiving && _activeUploadCount == 0) {
            _endReceive('Receive paused (partial saved for resume)');
          }
        });
        await _reply(req, 200, offset: diskLen);
        return;
      }

      if (expectedHash.isNotEmpty) {
        if (mounted) {
          setState(() => receiveStatus = 'Verifying $safeName ...');
        }
        if (await hashFile(partFile) != expectedHash) {
          await partFile.delete();
          _endReceive('Receive error: SHA-256 mismatch for $safeName');
          await _reply(req, 422);
          return;
        }
      }

      final existing = File(finalPath);
      if (await existing.exists()) await existing.delete();
      try {
        await partFile.rename(finalPath);
      } catch (_) {
        await partFile.copy(finalPath);
        await partFile.delete();
      }

      completedUploads[key] = sig;
      receiveIdleTimer?.cancel();
      await _exportCompletedFile(finalPath, safeName);

      receiving = false;
      sessionKey = null;
      if (mounted) {
        setState(() {
          receiveProgress = 1;
          receiveSpeedMb = 0;
          lastCompletedReceive = true;
          receiveStatus = 'Received successfully: $safeName from $receiveFrom';
        });
      }
      addLog('Received from $receiveFrom: $safeName -> $finalPath');
      await _reply(req, 200, offset: total);
    } catch (e) {
      _endReceive('Receive error: $e (partial saved for resume)');
      await _reply(req, 500);
    } finally {
      _activeUploadCount = math.max(0, _activeUploadCount - 1);
    }
  }

  Future<void> startUdp() async {
    try {
      udp?.close();
      final socket = await RawDatagramSocket.bind(
        InternetAddress.anyIPv4,
        _udpPort,
        reuseAddress: true,
      );
      udp = socket;
      socket.broadcastEnabled = true;
      try {
        socket.joinMulticast(InternetAddress(_multicastGroup));
      } catch (_) {}

      socket.listen((event) {
        if (event != RawSocketEvent.read) return;
        final dg = socket.receive();
        if (dg == null) return;
        try {
          final map = jsonDecode(utf8.decode(dg.data)) as Map<String, dynamic>;
          if (map['app'] != 'lanjet') return;
          final ip = dg.address.address;
          if (ip == localIp || ip == '127.0.0.1' || !mounted) return;
          var name = (map['name'] as String?) ?? '';
          if (name.isEmpty || name.toLowerCase() == 'localhost') {
            name = 'Device ${ip.split('.').last}';
          }
          setState(() {
            peers[ip] = Peer(
              name: name,
              ip: ip,
              port: (map['port'] as num?)?.toInt() ?? 8080,
              platform: (map['platform'] as String?) ?? '',
            );
          });
        } catch (_) {}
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

    final parts = localIp.split('.');
    final targets = [
      '255.255.255.255',
      _multicastGroup,
      if (parts.length == 4) '${parts[0]}.${parts[1]}.${parts[2]}.255',
    ];
    for (final target in targets) {
      try {
        udp?.send(payload, InternetAddress(target), _udpPort);
      } catch (_) {}
    }
  }

  Future<void> scanLan({bool silent = false}) async {
    if (scanning) return;
    final parts = localIp.split('.');
    if (parts.length != 4) return;
    scanning = true;
    if (!silent) addLog('Scanning local network...');
    sendUdpAnnounce();

    final prefix = '${parts[0]}.${parts[1]}.${parts[2]}';
    final ips = <String>[
      for (int i = 1; i <= 254; i++)
        if ('$prefix.$i' != localIp) '$prefix.$i',
    ];

    int index = 0;
    Future<void> worker() async {
      final client = HttpClient()
        ..connectionTimeout = const Duration(milliseconds: 300)
        ..idleTimeout = const Duration(seconds: 1);
      while (index < ips.length) {
        final ip = ips[index++];
        for (final port in [8080, 8081, 8082, 8088]) {
          try {
            final req = await client.getUrl(Uri.parse('http://$ip:$port/ping'));
            final resp =
                await req.close().timeout(const Duration(milliseconds: 450));
            final body = await utf8.decoder
                .bind(resp)
                .join()
                .timeout(const Duration(milliseconds: 450));
            if (resp.statusCode == 200 && body.contains('"app":"lanjet"')) {
              final map = jsonDecode(body) as Map<String, dynamic>;
              if (mounted) {
                setState(() {
                  peers[ip] = Peer(
                    name: (map['name'] as String?) ?? 'Device $ip',
                    ip: ip,
                    port: (map['port'] as num?)?.toInt() ?? port,
                    platform: (map['platform'] as String?) ?? '',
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

    await Future.wait(List.generate(40, (_) => worker()));
    scanning = false;
    if (!silent) addLog('Scan done. Devices found: ${peers.length}');
  }

  Future<void> chooseReceiveFolder() async {
    try {
      final path = await FilePicker.platform.getDirectoryPath(
        dialogTitle: 'Select save folder',
      );
      if (path == null || path.isEmpty || receiving) return;

      final testFile = File('$path${Platform.pathSeparator}.lanjet_test');
      await testFile.writeAsString('ok');
      await testFile.delete();

      receiveDir = path;
      await _savePrefs();

      if (mounted) {
        setState(() {
          receiveStatus = 'Save folder saved: $path';
        });
      }
      addLog('Save folder saved: $path');
    } catch (e) {
      if (mounted) {
        setState(() => receiveStatus = 'Folder not writable directly: $e');
      }
      addLog('Folder error (kept previous): $e');
    }
  }

  Future<void> pickFile() async {
    if (sending) return;
    final result = await FilePicker.platform.pickFiles(allowMultiple: false);
    if (result == null || result.files.single.path == null) return;
    final p = result.files.single.path!;
    if (!mounted) return;
    setState(() {
      if (receiving &&
          p == '$receiveDir${Platform.pathSeparator}$receiveFileName') {
        sendStatus = 'Cannot send file that is currently being received';
        return;
      }
      selectedFile = p;
      lastCompletedSend = false;
      userCancelledSend = false;
      interruptedByBackground = false;
      sendProgress = 0;
      sendSpeedMb = 0;
      sendStatus = 'Selected: ${p.split(Platform.pathSeparator).last}';
    });
  }

  HttpClient _newSendClient() {
    final client = HttpClient()
      ..connectionTimeout = const Duration(seconds: 10)
      ..idleTimeout = const Duration(seconds: 30)
      ..maxConnectionsPerHost = _maxSendWorkers;
    _activeSendClients.add(client);
    return client;
  }

  Future<int> fetchServerOffset(HttpClient client, Uri base) async {
    const limit = Duration(seconds: 10);
    final head = await client.headUrl(base);
    head.headers.set(HttpHeaders.connectionHeader, 'close');
    final resp = await head.close().timeout(limit);
    final value = int.tryParse(resp.headers.value('x-offset') ?? '0') ?? 0;
    await resp.drain<void>().timeout(limit);
    if (resp.statusCode != 200) {
      throw HttpException('HEAD failed: ${resp.statusCode}');
    }
    return value;
  }

  // Real streaming paced POST so Send speed limit works on every chunk/file size
  Future<void> postChunk(
    HttpClient client,
    Uri base,
    int startOffset,
    int total,
    List<int> bytes,
    String? finalHash,
  ) async {
    if (cancelSendRequested) throw TransferStopped('Cancelled by user');
    final uri = Uri.parse(
      '$base&offset=$startOffset&total=$total'
      '${finalHash != null ? '&sha256=$finalHash' : ''}',
    );
    final limit = finalHash != null
        ? const Duration(minutes: 15)
        : const Duration(seconds: 120);
    final post = await client.postUrl(uri).timeout(const Duration(seconds: 12));
    post.headers.set(HttpHeaders.connectionHeader, 'close');
    post.contentLength = bytes.length;

    if (bytes.isNotEmpty) {
      final limitMb = sendSpeedLimitMb;
      if (limitMb <= 0) {
        post.add(bytes);
      } else {
        final bytesPerSec = limitMb * 1e6;
        final sw = Stopwatch()..start();
        var sentInPost = 0;
        for (int pos = 0; pos < bytes.length; pos += _streamSliceSize) {
          _checkCancel();
          final end = math.min(bytes.length, pos + _streamSliceSize);
          final slice = bytes.sublist(pos, end);
          post.add(slice);
          sentInPost += slice.length;
          final expectedMs = (sentInPost / bytesPerSec) * 1000.0;
          final waitMs = (expectedMs - sw.elapsedMilliseconds).round();
          if (waitMs > 0) {
            await Future.delayed(Duration(milliseconds: waitMs));
          }
        }
      }
    }

    final resp = await post.close().timeout(limit);
    await resp.drain<void>().timeout(limit);
    if (resp.statusCode == 499) {
      throw TransferStopped('Receiver cancelled (resumable)');
    }
    if (resp.statusCode == 422) {
      throw TransferStopped('SHA-256 mismatch on receiver');
    }
    if (resp.statusCode != 200) {
      throw HttpException('HTTP ${resp.statusCode}');
    }
  }

  void _checkCancel() {
    if (cancelSendRequested) throw TransferStopped('Cancelled by user');
  }

  void _setSendStatus(String status) {
    if (mounted) setState(() => sendStatus = status);
  }

  Future<void> sendTo(
    String host,
    int port, {
    bool isAutoResume = false,
  }) async {
    final path = selectedFile;
    final cleanHost = host.trim();
    if (path == null || cleanHost.isEmpty) {
      _setSendStatus('Select a file and device IP:port first');
      return;
    }
    if (sending) return;

    final file = File(path);
    final isSelf = cleanHost == localIp ||
        cleanHost == 'localhost' ||
        cleanHost.startsWith('127.');
    if (isSelf &&
        file.parent.absolute.path == Directory(receiveDir).absolute.path) {
      _setSendStatus('Cannot send a file from the save folder to this device');
      return;
    }

    lastSendHost = cleanHost;
    lastSendPort = port;
    userCancelledSend = false;
    interruptedByBackground = false;
    cancelSendRequested = false;

    setState(() {
      sending = true;
      lastCompletedSend = false;
      if (!isAutoResume) sendProgress = 0;
      sendSpeedMb = 0;
      sendStatus = isAutoResume
          ? 'Resuming send to $cleanHost:$port ...'
          : 'Connecting to $cleanHost:$port ...';
    });

    await _acquireLocks();
    final client = _newSendClient();

    try {
      final total = await file.length();
      final workers =
          (sendSpeedLimitMb <= 0 && total > 32 * 1024 * 1024)
              ? _maxSendWorkers
              : 1;

      final name = path.split(Platform.pathSeparator).last;
      final base = Uri.parse(
        'http://$cleanHost:$port/upload'
        '?name=${Uri.encodeQueryComponent(name)}'
        '&fromName=${Uri.encodeQueryComponent(deviceName)}',
      );

      final serverOffset = await fetchServerOffset(client, base);
      var nextOffset = serverOffset > total ? 0 : serverOffset;
      var sentBytes = nextOffset;
      final sw = Stopwatch()..start();
      var lastUi = DateTime.fromMillisecondsSinceEpoch(0);

      int claimNextStart() {
        if (nextOffset >= total) return -1;
        final start = nextOffset;
        nextOffset = math.min(total, start + _chunkSize);
        return start;
      }

      Future<void> workerLoop() async {
        final raf = await file.open();
        try {
          while (true) {
            _checkCancel();
            final start = claimNextStart();
            if (start < 0) break;
            final len = math.min(_chunkSize, total - start);
            await raf.setPosition(start);
            final bytes = await raf.read(len);
            if (bytes.length != len) {
              throw TransferStopped('Unexpected EOF at $start');
            }

            var retries = 0;
            while (true) {
              _checkCancel();
              try {
                await postChunk(client, base, start, total, bytes, null);
                sentBytes = math.min(total, sentBytes + bytes.length);
                if (mounted &&
                    DateTime.now().difference(lastUi).inMilliseconds >= 150) {
                  lastUi = DateTime.now();
                  final sec = sw.elapsedMilliseconds / 1000.0;
                  final delta = math.max(0, sentBytes - serverOffset);
                  setState(() {
                    sendProgress = total == 0 ? 1 : sentBytes / total;
                    sendSpeedMb = sec > 0 ? (delta / 1e6) / sec : 0;
                    sendStatus =
                        'Sending $name: ${(sendProgress * 100).toStringAsFixed(1)}%';
                  });
                }
                break;
              } on TransferStopped catch (e) {
                if (e.message.contains('resumable')) {
                  if (++retries > 20) rethrow;
                  _setSendStatus('Receiver cancelled — waiting to resume...');
                  await Future.delayed(const Duration(seconds: 2));
                  continue;
                }
                rethrow;
              } catch (_) {
                _checkCancel();
                if (++retries > 25) rethrow;
                _setSendStatus('Reconnecting ($retries/25) ...');
                await Future.delayed(
                  Duration(milliseconds: math.min(2000, 300 * retries)),
                );
              }
            }
          }
        } finally {
          try {
            await raf.close().timeout(const Duration(seconds: 3));
          } catch (_) {}
        }
      }

      await Future.wait(<Future<void>>[
        for (int i = 0; i < workers; i++) workerLoop(),
      ]);

      _checkCancel();
      _setSendStatus('Verifying SHA-256 checksum...');
      final fullHash = await hashFile(file);
      await postChunk(client, base, total, total, const <int>[], fullHash);

      if (mounted) {
        setState(() {
          lastCompletedSend = true;
          sendProgress = 1;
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
      if (mounted) {
        setState(() {
          sendSpeedMb = 0;
          sendStatus = userCancelledSend
              ? 'Send cancelled by user (press Send to resume)'
              : 'Send paused: $e (press Send to resume)';
        });
      }
      addLog('Send stopped ($cleanHost:$port): $e');
    } finally {
      _activeSendClients.remove(client);
      try {
        client.close(force: true);
      } catch (_) {}
      cancelSendRequested = false;
      if (mounted) {
        setState(() {
          sending = false;
          sendSpeedMb = 0;
        });
      }
    }
  }

  void cancelSend() {
    userCancelledSend = true;
    interruptedByBackground = false;
    cancelSendRequested = true;
    _closeAllSendClients();
    if (mounted) {
      setState(() {
        sending = false;
        sendSpeedMb = 0;
        sendStatus = 'Send cancelled by user (press Send to resume)';
      });
    }
    addLog('Send cancelled by user');
  }

  void cancelReceive() {
    cancelledKey = sessionKey;
    cancelUntil = DateTime.now().add(const Duration(seconds: 3));
    if (_activeUploadCount == 0) {
      _endReceive('Receive cancelled (partial saved for resume)');
    } else if (mounted) {
      setState(() => receiveStatus = 'Cancelling receive...');
    }
  }

  void sendManual() {
    final value = ipController.text.trim();
    if (value.isEmpty) return;
    final parts = value.split(':');
    final port = parts.length > 1
        ? (int.tryParse(parts[1].trim()) ?? serverPort)
        : serverPort;
    sendTo(parts[0].trim(), port);
  }

  void addLog(String message) {
    final now = DateTime.now();
    final ts = [now.hour, now.minute, now.second]
        .map((v) => v.toString().padLeft(2, '0'))
        .join(':');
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
        status.startsWith('Receive paused') ||
        status.contains('cancelled') ||
        status.contains('Cannot')) {
      return Colors.redAccent;
    }
    return null;
  }

  Widget _buildTransferCard({
    required String title,
    required String status,
    required String detail,
    required double progress,
    required double speed,
    required bool completed,
    required bool active,
    required String cancelLabel,
    required VoidCallback onCancel,
  }) {
    return Card(
      margin: const EdgeInsets.only(bottom: 10),
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text(title, style: const TextStyle(fontWeight: FontWeight.bold)),
            const SizedBox(height: 4),
            Text(
              status,
              style: TextStyle(
                fontWeight: FontWeight.bold,
                color: _statusColor(status, completed),
              ),
            ),
            if (detail.isNotEmpty)
              Text(detail, style: const TextStyle(fontSize: 12)),
            const SizedBox(height: 6),
            LinearProgressIndicator(
              value: progress,
              color: completed ? Colors.greenAccent : null,
            ),
            const SizedBox(height: 4),
            Row(
              children: [
                Text(
                  '${(progress * 100).toStringAsFixed(1)}% | '
                  '${speed.toStringAsFixed(2)} MB/s',
                ),
                const Spacer(),
                if (active)
                  TextButton(
                    onPressed: onCancel,
                    child: Text(
                      cancelLabel,
                      style: const TextStyle(color: Colors.redAccent),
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
    final limitText = sendSpeedLimitMb <= 0
        ? 'Unlimited'
        : '${sendSpeedLimitMb.round()} MB/s';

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
          Text(
            'SAF folder: ${safTreeUri.isEmpty ? "Not linked" : "Linked"}',
            style: const TextStyle(fontSize: 12),
          ),
          Wrap(
            spacing: 8,
            children: [
              TextButton(
                onPressed: receiving ? null : chooseReceiveFolder,
                child: const Text('Choose Save Folder'),
              ),
              if (Platform.isAndroid)
                TextButton(
                  onPressed: receiving ? null : chooseSafFolder,
                  child: const Text('Link SAF Folder'),
                ),
            ],
          ),
          const SizedBox(height: 4),
          Text(
            'Send speed limit (saved): $limitText',
            style: const TextStyle(fontSize: 12),
          ),
          Slider(
            value: sendSpeedLimitMb,
            min: 0,
            max: 100,
            divisions: 100,
            label: limitText,
            onChanged: (v) {
              setState(() => sendSpeedLimitMb = v);
              unawaited(_savePrefs());
            },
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
                onPressed: () => setState(() => showDevices = !showDevices),
                child: Text(showDevices ? 'Hide' : 'Show'),
              ),
              TextButton(
                onPressed: () => setState(peers.clear),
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
          _buildTransferCard(
            title: 'SENDING',
            status: sendStatus,
            detail: '',
            progress: sendProgress,
            speed: sendSpeedMb,
            completed: lastCompletedSend && !sending,
            active: sending,
            cancelLabel: 'Cancel Send',
            onCancel: cancelSend,
          ),
          _buildTransferCard(
            title: 'RECEIVING',
            status: receiveStatus,
            detail: receiveFileName.isEmpty
                ? ''
                : 'File: $receiveFileName   From: $receiveFrom',
            progress: receiveProgress,
            speed: receiveSpeedMb,
            completed: lastCompletedReceive && !receiving,
            active: receiving,
            cancelLabel: 'Cancel Receive',
            onCancel: cancelReceive,
          ),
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
