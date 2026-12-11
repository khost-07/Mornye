import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/utils/logger.dart';

final _log = AppLogger('StreamPlaybackCache');

const String streamSourceScheme = 'mornye-stream';

bool isStreamPlaybackSource(String source) =>
    source.startsWith('$streamSourceScheme://');

/// Canonical virtual source URI identifying an online track to stream through
/// the ephemeral playback cache.
String buildStreamPlaybackSource(Track track, {String? recommendedService}) {
  final trackId = track.id.trim();
  final service = recommendedService?.trim() ?? '';
  return Uri(
    scheme: streamSourceScheme,
    host: 'track',
    pathSegments: [trackId.isEmpty ? 'unknown' : trackId],
    queryParameters: service.isEmpty ? null : {'service': service},
  ).toString();
}

/// Optional preferred service hint encoded inside a `mornye-stream://` URI.
String? parseStreamRecommendedService(String source) {
  final uri = Uri.tryParse(source);
  if (uri == null || uri.scheme != streamSourceScheme) return null;
  final service = uri.queryParameters['service']?.trim();
  return (service == null || service.isEmpty) ? null : service;
}

/// Completed local audio file produced by a [StreamPlaybackTransfer].
class StreamCacheFetchResult {
  const StreamCacheFetchResult({
    required this.filePath,
    this.quality,
    this.format,
    this.bitDepth,
    this.sampleRate,
  });

  final String filePath;
  final String? quality;
  final String? format;
  final int? bitDepth;
  final int? sampleRate;
}

class StreamPlaybackCancelledException implements Exception {
  const StreamPlaybackCancelledException([
    this.message = 'Stream request cancelled',
  ]);

  final String message;

  @override
  String toString() => message;
}

/// One remote track transfer into a staging directory.
abstract interface class StreamPlaybackTransfer {
  Future<StreamCacheFetchResult> fetch({
    required String source,
    required Track track,
    required Directory stagingDir,
    String? recommendedService,
    required bool interactive,
  });

  Future<void> cancel();
}

class _StreamEntry {
  _StreamEntry({
    required this.file,
    required this.size,
    this.quality,
    this.format,
    this.bitDepth,
    this.sampleRate,
  });

  final String file;
  final int size;
  final String? quality;
  final String? format;
  final int? bitDepth;
  final int? sampleRate;

  Map<String, Object?> toJson(String source) => {
    'source': source,
    'file': file,
    'size': size,
    if (quality != null && quality!.isNotEmpty) 'quality': quality,
    if (format != null && format!.isNotEmpty) 'format': format,
    if (bitDepth != null && bitDepth! > 0) 'bitDepth': bitDepth,
    if (sampleRate != null && sampleRate! > 0) 'sampleRate': sampleRate,
  };
}

class _StreamJob {
  _StreamJob({
    required this.id,
    required this.source,
    required this.track,
    required this.transfer,
    required this.stagingDir,
    required this.interactive,
  });

  final String id;
  final String source;
  final Track track;
  final StreamPlaybackTransfer transfer;
  final Directory stagingDir;
  bool interactive;
  bool cancelled = false;
  final Completer<String> result = Completer<String>();
  final Completer<void> done = Completer<void>();

  Future<void> cancel() async {
    if (cancelled) return;
    cancelled = true;
    try {
      await transfer.cancel();
    } catch (_) {}
  }

  void checkCancelled() {
    if (cancelled) throw const StreamPlaybackCancelledException();
  }
}

typedef StreamTransferFactory = StreamPlaybackTransfer Function();
typedef StreamQualityProvider = String Function();
typedef StreamPathPinChecker = bool Function(String path);

/// Bounded LRU disk cache of ephemeral decoded/decrypted audio files for
/// online streaming without writing permanent tracks or download history.
class StreamPlaybackCache {
  StreamPlaybackCache({
    Future<Directory> Function()? directory,
    StreamTransferFactory? transfer,
    StreamQualityProvider? currentQuality,
    StreamPathPinChecker? isPinned,
    DateTime Function()? now,
    this.maxBytes = 512 * 1024 * 1024,
    this.maxFiles = 24,
    this.maxFileBytes = 512 * 1024 * 1024,
    this.retryAfter = const Duration(minutes: 3),
  }) : _directory = directory ?? _defaultDirectory,
       _transferFactory = transfer,
       _currentQuality = currentQuality,
       _isPinned = isPinned,
       _now = now ?? DateTime.now;

  static final instance = StreamPlaybackCache();

  final Future<Directory> Function() _directory;
  StreamTransferFactory? _transferFactory;
  StreamQualityProvider? _currentQuality;
  StreamPathPinChecker? _isPinned;
  final DateTime Function() _now;
  final int maxBytes;
  final int maxFiles;
  final int maxFileBytes;
  final Duration retryAfter;

  static const _indexName = 'index.json';
  static const _allowedExtensions = <String>{'.flac', '.m4a', '.mp3', '.opus'};

  final _entries = <String, _StreamEntry>{};
  final _failed = <String, DateTime>{};
  final _tooLarge = <String>{};
  final _waiters = <String, Completer<bool>>{};
  final _epochs = <String, int>{};
  final _recent = <String>[];

  List<String> _wantedOrder = const [];
  final _wantedTracks = <String, Track>{};

  _StreamJob? _active;
  Future<void>? _loading;
  Future<void> _saving = Future.value();
  String? _root;
  bool _pumping = false;
  bool _unavailable = false;
  int _jobSequence = 0;
  int _interactiveSequence = 0;
  int _interactivePending = 0;

  static Future<Directory> _defaultDirectory() async => Directory(
    p.join((await getApplicationCacheDirectory()).path, 'stream_playback'),
  );

  /// Binds runtime collaborators (extension fetcher, desired quality, pin
  /// checker) after the widget/provider tree starts.
  void configure({
    StreamTransferFactory? transfer,
    StreamQualityProvider? currentQuality,
    StreamPathPinChecker? isPinned,
  }) {
    if (transfer != null) _transferFactory = transfer;
    if (currentQuality != null) _currentQuality = currentQuality;
    if (isPinned != null) _isPinned = isPinned;
  }

  /// Whether [path] belongs to this ephemeral stream cache.
  bool owns(String path) {
    final root = _root;
    return root != null && p.isWithin(root, path);
  }

  bool _qualityMatches(_StreamEntry entry) {
    final expected = _currentQuality?.call().trim() ?? '';
    final cached = entry.quality?.trim() ?? '';
    if (expected.isEmpty || cached.isEmpty) return true;
    return expected.toUpperCase() == cached.toUpperCase();
  }

  /// Returns an already cached playable path for [source], or null on miss or
  /// quality mismatch.
  Future<String?> lookup(String source) async {
    if (_unavailable || !isStreamPlaybackSource(source)) return null;
    try {
      await _ensureLoaded();
    } catch (_) {
      return null;
    }
    final entry = _entries[source];
    if (entry == null) return null;
    final file = File(p.join(_root!, entry.file));
    if (!await file.exists() ||
        await file.length() != entry.size ||
        !_qualityMatches(entry)) {
      await _drop(source, entry);
      return null;
    }
    _touchRecent(source, entry);
    _save();
    return file.path;
  }

  /// Resolves [source] to a local playable file path, waiting for an ongoing
  /// matching transfer or cancelling any lower-priority transfer so the user's
  /// current selection finishes first.
  Future<String> resolve(String source, Track track) async {
    if (!isStreamPlaybackSource(source)) {
      throw ArgumentError.value(source, 'source', 'Not a mornye-stream URI');
    }
    await _ensureLoaded();

    final seq = ++_interactiveSequence;
    _interactivePending++;
    try {
      while (true) {
        if (seq != _interactiveSequence) {
          throw const StreamPlaybackCancelledException();
        }
        final cached = await lookup(source);
        if (cached != null) {
          return cached;
        }
        final active = _active;
        if (active == null) break;
        if (active.source == source && !active.cancelled) {
          active.interactive = true;
          return await active.result.future;
        }
        await active.cancel();
        await active.done.future;
      }

      if (seq != _interactiveSequence) {
        throw const StreamPlaybackCancelledException();
      }
      final cachedAgain = await lookup(source);
      if (cachedAgain != null) {
        return cachedAgain;
      }

      // Interactive tap explicitly retries tracks that previously failed
      // background prefetch.
      _failed.remove(source);
      final job = _startJob(source: source, track: track, interactive: true);
      try {
        return await job.result.future;
      } finally {
        await job.done.future;
      }
    } finally {
      _interactivePending--;
      if (_interactivePending == 0 && _wantedOrder.isNotEmpty) {
        unawaited(_pump());
      }
    }
  }

  /// Updates the prioritized list of upcoming stream tracks to keep warm in
  /// the background.
  void want(List<({String source, Track track})> items) {
    if (_unavailable) return;
    final order = <String>[];
    final tracks = <String, Track>{};
    for (final item in items) {
      if (!isStreamPlaybackSource(item.source)) continue;
      if (tracks.containsKey(item.source)) continue;
      order.add(item.source);
      tracks[item.source] = item.track;
    }
    if (order.isEmpty && _wantedOrder.isEmpty && _active == null) return;
    _wantedOrder = List.unmodifiable(order);
    _wantedTracks
      ..clear()
      ..addAll(tracks);

    final active = _active;
    if (active != null &&
        !active.interactive &&
        !_wantedTracks.containsKey(active.source)) {
      unawaited(active.cancel());
    }
    for (final source in _waiters.keys.toList()) {
      if (!_wantedTracks.containsKey(source) && _active?.source != source) {
        _completeWaiter(source, false);
      }
    }
    unawaited(_pump());
  }

  /// Waits up to [within] for [source] to finish caching (e.g. before gapless
  /// handoff).
  Future<bool> ready(String source, Duration within) async {
    if (_unavailable || !isStreamPlaybackSource(source)) return false;
    try {
      await _ensureLoaded();
    } catch (_) {
      return false;
    }
    final existing = await lookup(source);
    if (existing != null) return true;
    final active = _active;
    final inFlightForSource =
        active != null && active.source == source && !active.cancelled;
    if (!inFlightForSource &&
        (!_wantedTracks.containsKey(source) || _failedRecently(source))) {
      return false;
    }
    if (within <= Duration.zero) return false;
    final waiter = _waiters.putIfAbsent(source, Completer<bool>.new);
    return waiter.future.timeout(within, onTimeout: () => false);
  }

  /// Cancels any active transfer (e.g. when playback is stopped).
  Future<void> cancelActive() async {
    _interactiveSequence++;
    _wantedOrder = const [];
    _wantedTracks.clear();
    final active = _active;
    if (active != null) {
      await active.cancel();
      await active.done.future;
    }
    for (final source in _waiters.keys.toList()) {
      _completeWaiter(source, false);
    }
  }

  /// Forgets a single cached track and deletes its temporary file.
  Future<void> invalidate(String source) async {
    _epochs[source] = (_epochs[source] ?? 0) + 1;
    _failed.remove(source);
    _tooLarge.remove(source);
    final active = _active;
    if (active != null && active.source == source) {
      await active.cancel();
      await active.done.future;
    }
    if (_loading == null || _unavailable) return;
    try {
      await _ensureLoaded();
    } catch (_) {
      return;
    }
    final entry = _entries[source];
    if (entry != null) await _drop(source, entry);
  }

  /// Removes all cached temporary stream files and resets the cache index.
  Future<void> clear() async {
    await cancelActive();
    _epochs.clear();
    _failed.clear();
    _tooLarge.clear();
    _recent.clear();
    if (_loading == null && _root == null) {
      final root = await _directory();
      _root = root.path;
      if (await root.exists()) {
        try {
          await root.delete(recursive: true);
        } on FileSystemException {
          // Best-effort cleanup; open files drop on the next startup sweep.
        }
      }
      _entries.clear();
      return;
    }
    try {
      await _ensureLoaded();
    } catch (_) {
      _entries.clear();
      return;
    }
    await _saving;
    for (final entry in _entries.entries.toList()) {
      _epochs[entry.key] = (_epochs[entry.key] ?? 0) + 1;
    }
    _entries.clear();
    final root = _root;
    if (root != null) {
      final dir = Directory(root);
      if (await dir.exists()) {
        await for (final entity in dir.list(followLinks: false)) {
          try {
            await entity.delete(recursive: true);
          } on FileSystemException {
            // Skip files currently held open by the OS/audio engine.
          }
        }
      }
      _save();
      await _saving;
    }
  }

  bool _failedRecently(String source) {
    if (_tooLarge.contains(source)) return true;
    final failedAt = _failed[source];
    return failedAt != null && _now().difference(failedAt) < retryAfter;
  }

  void _touchRecent(String source, _StreamEntry entry) {
    _entries
      ..remove(source)
      ..[source] = entry;
    _recent
      ..remove(source)
      ..add(source);
    if (_recent.length > 2) _recent.removeAt(0);
  }

  void _completeWaiter(String source, bool ready) {
    final waiter = _waiters.remove(source);
    if (waiter != null && !waiter.isCompleted) {
      waiter.complete(ready);
    }
  }

  Future<void> _ensureLoaded() => _loading ??= _load();

  Future<void> _load() async {
    try {
      final root = await _directory();
      await root.create(recursive: true);
      _root = root.path;
      final index = File(p.join(root.path, _indexName));
      final kept = <String>{};
      if (await index.exists()) {
        try {
          final json = jsonDecode(await index.readAsString()) as Map;
          for (final row in json['entries'] as List) {
            final map = row as Map;
            final source = map['source'] as String;
            final name = map['file'] as String;
            final size = (map['size'] as num).toInt();
            final file = File(p.join(root.path, name));
            if (p.basename(name) != name ||
                !await file.exists() ||
                await file.length() != size) {
              continue;
            }
            _entries.remove(source);
            _entries[source] = _StreamEntry(
              file: name,
              size: size,
              quality: map['quality'] as String?,
              format: map['format'] as String?,
              bitDepth: (map['bitDepth'] as num?)?.toInt(),
              sampleRate: (map['sampleRate'] as num?)?.toInt(),
            );
            kept.add(name);
          }
        } catch (error) {
          _log.w('Stream playback index was unreadable: $error');
          _entries.clear();
          kept.clear();
        }
      }
      await for (final entity in root.list(followLinks: false)) {
        final name = p.basename(entity.path);
        if (name == _indexName || kept.contains(name)) continue;
        try {
          await entity.delete(recursive: true);
        } on FileSystemException {
          // Still open elsewhere; the next start removes it.
        }
      }
      _save();
    } catch (_) {
      _unavailable = true;
      for (final source in _waiters.keys.toList()) {
        _completeWaiter(source, false);
      }
      rethrow;
    }
  }

  void _save() {
    final root = _root;
    if (root == null) return;
    final rows = [
      for (final MapEntry(:key, :value) in _entries.entries) value.toJson(key),
    ];
    _saving = _saving.then((_) async {
      final temp = File(p.join(root, '$_indexName.tmp'));
      try {
        if (!await Directory(root).exists()) return;
        await temp.writeAsString(jsonEncode({'entries': rows}), flush: true);
        await temp.rename(p.join(root, _indexName));
      } catch (error) {
        _log.w('Stream playback index was not saved: $error');
      }
    });
  }

  Future<void> _drop(String source, _StreamEntry entry) async {
    if (identical(_entries[source], entry)) _entries.remove(source);
    _save();
    try {
      await File(p.join(_root!, entry.file)).delete();
    } on FileSystemException {
      // Ignore deletion errors for files still opened by playback.
    }
  }

  Future<void> _pump() async {
    if (_pumping || _unavailable) return;
    if (_transferFactory == null) return;
    _pumping = true;
    try {
      await _ensureLoaded();
      while (true) {
        if (_active != null || _interactivePending > 0) break;
        final nextSource = _wantedOrder
            .where(
              (s) =>
                  !_failedRecently(s) &&
                  (_entries[s] == null || !_qualityMatches(_entries[s]!)),
            )
            .firstOrNull;
        if (nextSource == null) break;
        final track = _wantedTracks[nextSource];
        if (track == null) break;
        final cached = await lookup(nextSource);
        if (cached != null) continue;
        final job = _startJob(
          source: nextSource,
          track: track,
          interactive: false,
        );
        try {
          await job.result.future;
        } catch (_) {
          // Recorded inside _runJob.
        } finally {
          await job.done.future;
        }
      }
    } catch (error) {
      _log.w('Stream playback prefetch stopped: $error');
    } finally {
      _pumping = false;
    }
    for (final source in _waiters.keys.toList()) {
      if (!_wantedTracks.containsKey(source) ||
          _entries.containsKey(source) ||
          _failedRecently(source)) {
        _completeWaiter(source, _entries.containsKey(source));
      }
    }
  }

  _StreamJob _startJob({
    required String source,
    required Track track,
    required bool interactive,
  }) {
    final factory = _transferFactory;
    if (factory == null) {
      throw StateError('Streaming transfer provider is not configured');
    }
    final root = _root!;
    final id = 'job_${++_jobSequence}_${_now().microsecondsSinceEpoch}';
    final stagingDir = Directory(p.join(root, '.staging_$id'));
    final job = _StreamJob(
      id: id,
      source: source,
      track: track,
      transfer: factory(),
      stagingDir: stagingDir,
      interactive: interactive,
    );
    _active = job;
    unawaited(_runJob(job));
    return job;
  }

  Future<void> _runJob(_StreamJob job) async {
    final epoch = _epochs[job.source] ?? 0;
    final root = _root!;
    try {
      job.checkCancelled();
      await job.stagingDir.create(recursive: true);
      final fetched = await job.transfer.fetch(
        source: job.source,
        track: job.track,
        stagingDir: job.stagingDir,
        recommendedService: parseStreamRecommendedService(job.source),
        interactive: job.interactive,
      );
      job.checkCancelled();
      if ((_epochs[job.source] ?? 0) != epoch) {
        throw const StreamPlaybackCancelledException();
      }
      final sourceFile = File(fetched.filePath);
      if (!await sourceFile.exists()) {
        throw FileSystemException('Stream file missing', fetched.filePath);
      }
      final size = await sourceFile.length();
      if (size <= 0) {
        throw const FileSystemException('Stream file was empty');
      }
      if (size > maxFileBytes) {
        _tooLarge.add(job.source);
        throw StateError('Stream file exceeds cache limit ($size bytes)');
      }
      final rawExt = p.extension(sourceFile.path).toLowerCase();
      final ext = _allowedExtensions.contains(rawExt) ? rawExt : '.flac';
      final version =
          '${_now().microsecondsSinceEpoch}_${fetched.quality ?? ''}';
      final key = sha256.convert(utf8.encode('${job.source}\n$version'));
      final finalName = '$key$ext';
      final finalFile = File(p.join(root, finalName));
      await Directory(root).create(recursive: true);
      await _moveFile(sourceFile, finalFile);

      if (job.cancelled || (_epochs[job.source] ?? 0) != epoch) {
        await _deleteQuietly(finalFile);
        throw const StreamPlaybackCancelledException();
      }

      final previous = _entries.remove(job.source);
      if (previous != null && previous.file != finalName) {
        await _deleteQuietly(File(p.join(root, previous.file)));
      }
      final entry = _StreamEntry(
        file: finalName,
        size: size,
        quality: fetched.quality,
        format: fetched.format,
        bitDepth: fetched.bitDepth,
        sampleRate: fetched.sampleRate,
      );
      _touchRecent(job.source, entry);
      _failed.remove(job.source);
      await _evict();
      _save();
      _completeWaiter(job.source, true);
      if (!job.result.isCompleted) {
        job.result.complete(finalFile.path);
      }
    } on StreamPlaybackCancelledException catch (error) {
      if (!_wantedTracks.containsKey(job.source)) {
        _completeWaiter(job.source, false);
      }
      if (!job.result.isCompleted) {
        job.result.completeError(error);
      }
    } catch (error, stackTrace) {
      if (job.cancelled) {
        if (!_wantedTracks.containsKey(job.source)) {
          _completeWaiter(job.source, false);
        }
        if (!job.result.isCompleted) {
          job.result.completeError(const StreamPlaybackCancelledException());
        }
      } else {
        _log.w('Stream transfer failed for ${job.track.name}: $error');
        if (!job.interactive) {
          _failed[job.source] = _now();
        }
        _completeWaiter(job.source, false);
        if (!job.result.isCompleted) {
          job.result.completeError(error, stackTrace);
        }
      }
    } finally {
      await _deleteDirQuietly(job.stagingDir);
      if (identical(_active, job)) _active = null;
      if (!job.done.isCompleted) job.done.complete();
    }
  }

  static Future<void> _moveFile(File source, File target) async {
    try {
      await source.rename(target.path);
    } on FileSystemException {
      await source.copy(target.path);
      await _deleteQuietly(source);
    }
  }

  Future<void> _evict() async {
    var bytes = _entries.values.fold<int>(0, (sum, entry) => sum + entry.size);
    final root = _root;
    if (root == null) return;
    final kept = <String>{
      ..._wantedOrder,
      ..._recent,
      if (_active != null) _active!.source,
    };
    for (final source in _entries.keys.toList()) {
      if (bytes <= maxBytes && _entries.length <= maxFiles) break;
      if (kept.contains(source)) continue;
      final entry = _entries[source]!;
      final file = File(p.join(root, entry.file));
      if (_isPinned?.call(file.path) == true) continue;
      try {
        await file.delete();
      } on FileSystemException {
        if (await file.exists()) continue;
      }
      _entries.remove(source);
      bytes -= entry.size;
    }
  }

  static Future<void> _deleteQuietly(File file) async {
    try {
      await file.delete();
    } on FileSystemException {
      // Ignore cleanup errors for missing or locked temporary files.
    }
  }

  static Future<void> _deleteDirQuietly(Directory dir) async {
    try {
      if (await dir.exists()) {
        await dir.delete(recursive: true);
      }
    } on FileSystemException {
      // Ignore cleanup errors for temporary staging directories.
    }
  }
}
