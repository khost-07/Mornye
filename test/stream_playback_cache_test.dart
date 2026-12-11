import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:mornye/models/extension.dart';
import 'package:mornye/models/settings.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/services/extension_stream_fetcher.dart';
import 'package:mornye/services/playable_media.dart';
import 'package:mornye/services/stream_playback_cache.dart';
import 'package:path/path.dart' as p;

Track _track(String id, {String title = 'Track', String? source}) => Track(
  id: id,
  name: '$title $id',
  artistName: 'Artist $id',
  albumName: 'Album $id',
  coverUrl: 'https://example.com/$id.jpg',
  duration: 210,
  source: source,
);

class _FakeBackend {
  final holds = <String, Completer<void>>{};
  final started = <String>[];
  final cancelled = <String>[];
  final failures = <String>{};
  int fetchCount = 0;

  Completer<void> hold(String source) => holds[source] = Completer<void>();

  Future<void> waitUntilStarted(String source) async {
    for (var i = 0; i < 200 && !started.contains(source); i++) {
      await Future<void>.delayed(const Duration(milliseconds: 5));
    }
    expect(started, contains(source));
  }
}

class _FakeTransfer implements StreamPlaybackTransfer {
  _FakeTransfer(this.backend);

  final _FakeBackend backend;
  final _cancelCompleter = Completer<void>();
  bool _cancelled = false;
  String? _source;

  @override
  Future<StreamCacheFetchResult> fetch({
    required String source,
    required Track track,
    required Directory stagingDir,
    String? recommendedService,
    required bool interactive,
  }) async {
    _source = source;
    backend.fetchCount++;
    backend.started.add(source);

    final hold = backend.holds.remove(source);
    if (hold != null) {
      await Future.any([hold.future, _cancelCompleter.future]);
    }
    if (_cancelled) {
      throw const StreamPlaybackCancelledException();
    }
    if (backend.failures.contains(source)) {
      throw StateError('Simulated transfer failure for $source');
    }

    final file = File(p.join(stagingDir.path, 'fetched.flac'));
    await file.writeAsBytes(utf8.encode('audio-$source-${track.id}'));
    return StreamCacheFetchResult(
      filePath: file.path,
      quality: 'LOSSLESS',
      format: 'flac',
      bitDepth: 16,
      sampleRate: 44100,
    );
  }

  @override
  Future<void> cancel() async {
    if (_cancelled) return;
    _cancelled = true;
    if (!_cancelCompleter.isCompleted) {
      _cancelCompleter.complete();
    }
    if (_source case final source?) {
      backend.cancelled.add(source);
    }
  }
}

void main() {
  late Directory root;
  late _FakeBackend backend;
  late DateTime now;
  late String currentQuality;
  final pinnedPaths = <String>{};

  setUp(() async {
    root = await Directory.systemTemp.createTemp('stream-playback-cache-');
    backend = _FakeBackend();
    now = DateTime(2026, 5, 1);
    currentQuality = 'LOSSLESS';
    pinnedPaths.clear();
  });

  tearDown(() async {
    await Future<void>.delayed(const Duration(milliseconds: 50));
    if (await root.exists()) {
      try {
        await root.delete(recursive: true);
      } on FileSystemException {
        // Best-effort cleanup after background saves settle.
      }
    }
  });

  StreamPlaybackCache createCache({
    int maxBytes = 1024 * 1024,
    int maxFiles = 10,
  }) {
    return StreamPlaybackCache(
      directory: () async => Directory(p.join(root.path, 'cache')),
      transfer: () => _FakeTransfer(backend),
      currentQuality: () => currentQuality,
      isPinned: pinnedPaths.contains,
      now: () => now,
      maxBytes: maxBytes,
      maxFiles: maxFiles,
    );
  }

  group('stream URI and PlayableMedia serialization', () {
    test('encodes recommended service and round-trips streamTrack', () {
      final track = _track('tidal:12345', title: 'Song', source: 'tidal-ext');
      final media = playableStreamFromTrack(
        track,
        recommendedService: 'tidal-ext',
      );

      expect(media.isStream, isTrue);
      expect(isStreamPlaybackSource(media.source), isTrue);
      expect(parseStreamRecommendedService(media.source), 'tidal-ext');

      final restored = PlayableMedia.fromJson(media.toJson());
      expect(restored, isNotNull);
      expect(restored!.isStream, isTrue);
      expect(restored.source, media.source);
      expect(restored.toStreamTrack()?.id, 'tidal:12345');
      expect(restored.toStreamTrack()?.name, 'Song tidal:12345');
    });
  });

  group('resolveStreamDownloadService', () {
    Extension ext(
      String id, {
      bool enabled = true,
      bool hasDownload = true,
      List<String> replaces = const [],
    }) => Extension(
      id: id,
      name: id,
      displayName: id,
      version: '1.0.0',
      description: '',
      enabled: enabled,
      status: 'loaded',
      hasDownloadProvider: hasDownload,
      permissions: const [],
      capabilities: {
        if (replaces.isNotEmpty) 'replacesBuiltInProviders': replaces,
      },
    );

    test('prefers matching service or replacement over defaultService', () {
      final state = ExtensionState(
        extensions: [
          ext('qobuz-ext', replaces: ['qobuz']),
          ext('tidal-ext', replaces: ['tidal']),
        ],
      );
      const settings = AppSettings(defaultService: 'qobuz-ext');

      expect(
        resolveStreamDownloadService(
          recommendedService: 'tidal',
          settings: settings,
          extensionState: state,
        ),
        'tidal-ext',
      );
      expect(
        resolveStreamDownloadService(
          recommendedService: 'spotify',
          settings: settings,
          extensionState: state,
        ),
        'qobuz-ext',
      );
    });
  });

  group('StreamPlaybackCache', () {
    test('caches resolved file cleanly and serves hits from disk', () async {
      final cache = createCache();
      final track = _track('1');
      final source = buildStreamPlaybackSource(track);

      final firstPath = await cache.resolve(source, track);
      expect(await File(firstPath).exists(), isTrue);
      expect(cache.owns(firstPath), isTrue);
      expect(backend.fetchCount, 1);

      // Staging dir must be cleaned up.
      final cacheDir = Directory(p.join(root.path, 'cache'));
      final leftovers = await cacheDir
          .list()
          .where((e) => p.basename(e.path).startsWith('.staging_'))
          .toList();
      expect(leftovers, isEmpty);

      final secondPath = await cache.resolve(source, track);
      expect(secondPath, firstPath);
      expect(backend.fetchCount, 1);
    });

    test('interactive resolve joins matching in-flight prefetch', () async {
      final cache = createCache();
      final track = _track('join');
      final source = buildStreamPlaybackSource(track);
      final hold = backend.hold(source);

      cache.want([(source: source, track: track)]);
      await backend.waitUntilStarted(source);

      final interactiveFuture = cache.resolve(source, track);
      hold.complete();
      final path = await interactiveFuture;

      expect(await File(path).exists(), isTrue);
      expect(backend.fetchCount, 1);
      expect(backend.cancelled, isEmpty);
    });

    test('interactive resolve cancels different background prefetch', () async {
      final cache = createCache();
      final prefetchTrack = _track('bg');
      final prefetchSource = buildStreamPlaybackSource(prefetchTrack);
      final tapTrack = _track('tap');
      final tapSource = buildStreamPlaybackSource(tapTrack);

      backend.hold(prefetchSource);
      cache.want([(source: prefetchSource, track: prefetchTrack)]);
      await backend.waitUntilStarted(prefetchSource);

      final tapPath = await cache.resolve(tapSource, tapTrack);
      expect(await File(tapPath).exists(), isTrue);
      expect(backend.cancelled, contains(prefetchSource));
    });

    test('invalidates cached entry when quality setting changes', () async {
      final cache = createCache();
      final track = _track('q');
      final source = buildStreamPlaybackSource(track);

      final first = await cache.resolve(source, track);
      expect(await cache.lookup(source), first);

      currentQuality = 'HI_RES_LOSSLESS';
      expect(await cache.lookup(source), isNull);

      final refetched = await cache.resolve(source, track);
      expect(backend.fetchCount, 2);
      expect(await File(refetched).exists(), isTrue);
    });

    test('evicts LRU entries while keeping pinned and recent files', () async {
      final cache = createCache(maxFiles: 2);
      final t1 = _track('e1');
      final t2 = _track('e2');
      final t3 = _track('e3');
      final t4 = _track('e4');
      final s1 = buildStreamPlaybackSource(t1);
      final s2 = buildStreamPlaybackSource(t2);
      final s3 = buildStreamPlaybackSource(t3);
      final s4 = buildStreamPlaybackSource(t4);

      final p1 = await cache.resolve(s1, t1);
      pinnedPaths.add(p1);
      await cache.resolve(s2, t2);
      await cache.resolve(s3, t3);
      await cache.resolve(s4, t4);

      // Pinned p1 must survive eviction; oldest unpinned entries should drop.
      expect(await File(p1).exists(), isTrue);
      expect(await cache.lookup(s2), isNull);
    });

    test('skips failed prefetch until cooldown or interactive retry', () async {
      final cache = createCache();
      final track = _track('retry');
      final source = buildStreamPlaybackSource(track);
      backend.failures.add(source);

      cache.want([(source: source, track: track)]);
      await backend.waitUntilStarted(source);
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(backend.fetchCount, 1);

      // Second want within cooldown should not re-fetch automatically.
      cache.want([]);
      cache.want([(source: source, track: track)]);
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(backend.fetchCount, 1);

      // Interactive resolve bypasses cooldown and succeeds once backend clears.
      backend.failures.remove(source);
      final resolved = await cache.resolve(source, track);
      expect(await File(resolved).exists(), isTrue);
      expect(backend.fetchCount, 2);
    });

    test('clear cancels transfers and empties cache directory', () async {
      final cache = createCache();
      final track = _track('clr');
      final source = buildStreamPlaybackSource(track);
      final path = await cache.resolve(source, track);
      expect(await File(path).exists(), isTrue);

      await cache.clear();
      expect(await File(path).exists(), isFalse);
      expect(await cache.lookup(source), isNull);
    });
  });
}
