import 'dart:async';
import 'dart:io';

import 'package:flutter/foundation.dart';
import 'package:path/path.dart' as p;
import 'package:mornye/controllers/extension_auth_launcher.dart';
import 'package:mornye/models/download_item.dart';
import 'package:mornye/models/download_result.dart';
import 'package:mornye/models/extension.dart';
import 'package:mornye/models/settings.dart';
import 'package:mornye/models/track.dart';
import 'package:mornye/services/download_container_finalizer.dart';
import 'package:mornye/services/download_file_finalizer.dart';
import 'package:mornye/services/download_metadata_resolver.dart';
import 'package:mornye/services/download_request_payload.dart';
import 'package:mornye/services/ffmpeg_conversion.dart';
import 'package:mornye/services/ffmpeg_decryption.dart';
import 'package:mornye/services/ffmpeg_probe.dart';
import 'package:mornye/services/platform_bridge.dart';
import 'package:mornye/services/stream_playback_cache.dart';
import 'package:mornye/utils/audio_format_utils.dart';
import 'package:mornye/utils/logger.dart';

final _log = AppLogger('ExtensionStreamFetcher');

/// Picks the enabled download extension for streaming [recommendedService]
/// (when explicitly matched) or falls back to the user's configured default
/// download service.
String resolveStreamDownloadService({
  required String? recommendedService,
  required AppSettings settings,
  required ExtensionState extensionState,
}) {
  final preferred = (recommendedService ?? '').trim();
  if (preferred.isNotEmpty) {
    final normalized = preferred.toLowerCase();
    final enabled = extensionState.extensions.where(
      (ext) => ext.enabled && ext.hasDownloadProvider,
    );
    final exact = enabled
        .where((ext) => ext.id.trim().toLowerCase() == normalized)
        .firstOrNull;
    if (exact != null) return exact.id;

    final replacement = enabled
        .where((ext) => ext.replacesBuiltInProviders.contains(normalized))
        .firstOrNull;
    if (replacement != null) return replacement.id;
  }
  return resolveEffectiveDownloadService(
    settings.defaultService,
    extensionState,
  );
}

/// Fetches temporary streamable audio files using active QuickJS extensions,
/// skipping permanent library storage, history recording, sidecars, and cover
/// embedding while retaining decryption and container normalization.
class ExtensionStreamFetcher {
  ExtensionStreamFetcher({
    required AppSettings Function() readSettings,
    required ExtensionState Function() readExtensions,
    DownloadMetadataResolver? metadataResolver,
  }) : _readSettings = readSettings,
       _readExtensions = readExtensions,
       _metadataResolver = metadataResolver ?? DownloadMetadataResolver();

  final AppSettings Function() _readSettings;
  final ExtensionState Function() _readExtensions;
  final DownloadMetadataResolver _metadataResolver;

  StreamPlaybackTransfer createTransfer() => _ExtensionStreamTransfer(
    readSettings: _readSettings,
    readExtensions: _readExtensions,
    metadataResolver: _metadataResolver,
  );
}

class _ExtensionStreamTransfer implements StreamPlaybackTransfer {
  _ExtensionStreamTransfer({
    required this.readSettings,
    required this.readExtensions,
    required this.metadataResolver,
  });

  final AppSettings Function() readSettings;
  final ExtensionState Function() readExtensions;
  final DownloadMetadataResolver metadataResolver;

  final Completer<void> _cancelCompleter = Completer<void>();
  bool _cancelled = false;
  String? _activeItemId;
  int _sequence = 0;

  void _checkCancelled() {
    if (_cancelled) throw const StreamPlaybackCancelledException();
  }

  @override
  Future<void> cancel() async {
    _cancelled = true;
    if (!_cancelCompleter.isCompleted) {
      _cancelCompleter.complete();
    }
    final itemId = _activeItemId;
    if (itemId != null && itemId.isNotEmpty) {
      try {
        await PlatformBridge.cancelDownload(itemId);
      } catch (_) {}
    }
  }

  @override
  Future<StreamCacheFetchResult> fetch({
    required String source,
    required Track track,
    required Directory stagingDir,
    String? recommendedService,
    required bool interactive,
  }) async {
    _checkCancelled();
    final settings = readSettings();
    final extensionState = readExtensions();
    final service = resolveStreamDownloadService(
      recommendedService: recommendedService,
      settings: settings,
      extensionState: extensionState,
    );
    if (service.isEmpty) {
      throw StateError('No enabled download extension available to stream');
    }

    final itemId =
        'stream-${DateTime.now().microsecondsSinceEpoch}-${++_sequence}';
    _activeItemId = itemId;
    try {
      await PlatformBridge.resetDownloadCancel(itemId);
    } catch (_) {}

    final quality = settings.audioQuality.trim().isEmpty
        ? 'LOSSLESS'
        : settings.audioQuality.trim();
    final outputExt = _determineOutputExt(quality, service, extensionState);
    final selectedExtension = _findDownloadExtension(service, extensionState);
    final useExtensions =
        settings.useExtensionProviders &&
        extensionState.extensions.any((ext) => ext.enabled);

    var resolvedTrack = await metadataResolver.prepareSourceTrack(track);
    _checkCancelled();

    String? deezerTrackId;
    final skipMetadataEnrichment =
        DownloadMetadataResolver.shouldSkipMetadataEnrichment(
          extensionState,
          resolvedTrack.source,
          service,
        );
    if (skipMetadataEnrichment) {
      deezerTrackId = DownloadMetadataResolver.knownDeezerTrackId(
        resolvedTrack,
      );
    } else {
      deezerTrackId = await metadataResolver.resolveDeezerIdFromKnownOrIsrc(
        resolvedTrack,
        itemId,
        lookupContext: 'ISRC',
      );
      _checkCancelled();

      final providerResolved = await metadataResolver
          .resolveDeezerIdViaProviderIfNeeded(
            resolvedTrack,
            deezerTrackId,
            itemId,
            extensionState: extensionState,
          );
      resolvedTrack = providerResolved.track;
      deezerTrackId = providerResolved.deezerTrackId;
      _checkCancelled();

      if ((resolvedTrack.isrc ?? '').trim().isEmpty &&
          deezerTrackId == null &&
          resolvedTrack.id.isNotEmpty &&
          !resolvedTrack.id.startsWith('deezer:') &&
          !resolvedTrack.id.startsWith('extension:') &&
          !resolvedTrack.id.startsWith('tidal:') &&
          !resolvedTrack.id.startsWith('qobuz:')) {
        final spotifyLookup = await metadataResolver
            .resolveSpotifyTrackViaDeezer(resolvedTrack);
        resolvedTrack = spotifyLookup.track;
        deezerTrackId ??= spotifyLookup.deezerTrackId;
        _checkCancelled();
      }
    }

    final directoryLease = await PlatformBridge.acquireDownloadDirectory(
      stagingDir.path,
    );
    try {
      _checkCancelled();
      final payload = _buildPayload(
        track: resolvedTrack,
        itemId: itemId,
        service: service,
        quality: quality,
        outputDir: stagingDir.path,
        outputExt: outputExt,
        settings: settings,
        extensionState: extensionState,
        selectedExtension: selectedExtension,
        deezerTrackId: deezerTrackId,
      );

      var response = DownloadResult.fromMap(
        await PlatformBridge.downloadByStrategy(
          payload: payload,
          useExtensions: useExtensions,
          useFallback: settings.autoFallback,
        ),
      );
      _checkCancelled();

      if (!response.success) {
        final failure = response.failure;
        if (failure?.cancelled == true) {
          throw const StreamPlaybackCancelledException();
        }
        if (interactive &&
            failure?.type == DownloadErrorType.verificationRequired) {
          final targetService = (failure?.service ?? '').trim().isNotEmpty
              ? failure!.service!.trim()
              : service;
          final granted = await openVerificationAndAwaitGrant(
            targetService,
            browserMode: settings.extensionVerificationBrowserMode,
            cancellationSignal: _cancelCompleter.future,
          );
          _checkCancelled();
          if (granted) {
            try {
              await PlatformBridge.resetDownloadCancel(itemId);
            } catch (_) {}
            response = DownloadResult.fromMap(
              await PlatformBridge.downloadByStrategy(
                payload: payload,
                useExtensions: useExtensions,
                useFallback: settings.autoFallback,
              ),
            );
            _checkCancelled();
          }
        }
      }

      if (!response.success) {
        final failure = response.failure;
        if (failure?.cancelled == true) {
          throw const StreamPlaybackCancelledException();
        }
        throw StateError(failure?.message ?? 'Stream transfer failed');
      }

      var filePath = response.filePath;
      if (filePath == null || filePath.trim().isEmpty) {
        throw StateError('Extension returned empty stream file path');
      }

      final actualService = (response.service ?? service).trim().toLowerCase();
      final forceContainerConversion = _shouldForceContainerConversion(
        response: response,
        actualService: actualService,
        outputExt: outputExt,
        extensionState: extensionState,
      );

      if (response.decryption != null) {
        final decryptOutcome = await _fileFinalizer.decrypt(
          result: response,
          filePath: filePath,
          useSaf: false,
          relativeDir: '',
          baseName: 'stream_track',
          extensionFallback: '.flac',
          repairContainer: true,
        );
        _checkCancelled();
        if (decryptOutcome.path == null) {
          throw StateError('Failed to decrypt streamed audio');
        }
        filePath = decryptOutcome.path!;
      }

      final finalized = await _containerFinalizer.finalize(
        result: response,
        filePath: filePath,
        requestedExtension: outputExt,
        forceConversion: forceContainerConversion,
        useSaf: false,
      );
      _checkCancelled();
      if (finalized != null && finalized.trim().isNotEmpty) {
        filePath = finalized;
      }

      var bitDepth = response.actualBitDepth;
      var sampleRate = response.actualSampleRate;
      var format = normalizeAudioFormatValue(response.reportedFormat);
      if ((bitDepth == null || sampleRate == null || format == null) &&
          !kIsWeb) {
        final probed = await FFmpegProbe.audioProperties(filePath);
        _checkCancelled();
        bitDepth ??= probed.bitDepth;
        sampleRate ??= probed.sampleRate;
        format ??= normalizeAudioFormatValue(probed.codec);
      }
      format ??= audioFormatForPath(filePath);

      _log.d(
        'Prepared stream file for ${resolvedTrack.name}: '
        '${p.basename(filePath)} ($format, ${bitDepth ?? 0}bit/${sampleRate ?? 0}Hz)',
      );

      return StreamCacheFetchResult(
        filePath: filePath,
        quality: quality,
        format: format,
        bitDepth: bitDepth,
        sampleRate: sampleRate,
      );
    } finally {
      try {
        await PlatformBridge.clearItemProgress(itemId);
      } catch (_) {}
      try {
        await PlatformBridge.releaseDownloadDirectory(directoryLease);
      } catch (_) {}
    }
  }

  DownloadFileFinalizer get _fileFinalizer => DownloadFileFinalizer(
    decryptFile: FFmpegDecryption.decrypt,
    probeCodec: FFmpegProbe.audioCodec,
    repairAc4: (path, source) async {
      await PlatformBridge.ensureAC4Config(path, source);
    },
    convertAudio:
        ({
          required inputPath,
          required targetFormat,
          required bitrate,
          required deleteOriginal,
          required losslessQuality,
        }) async => null,
    replaceSafFile:
        ({
          required uri,
          required treeUri,
          required relativeDir,
          required op,
          avoidOverwrite = false,
          onPublishedFileName,
        }) async => null,
    warn: _log.w,
    info: _log.i,
  );

  DownloadContainerFinalizer get _containerFinalizer =>
      DownloadContainerFinalizer(
        probeCodec: FFmpegProbe.audioCodec,
        isNativeFlac: FFmpegProbe.isNativeFlacFile,
        ensureFlacExtension: FFmpegConversion.ensureNativeFlacExtension,
        convertToFlac: FFmpegConversion.convertM4aToFlac,
        replaceSafFile:
            ({
              required uri,
              required treeUri,
              required relativeDir,
              required op,
              avoidOverwrite = false,
              onPublishedFileName,
            }) async => null,
        debug: _log.d,
      );

  static Extension? _findDownloadExtension(
    String service,
    ExtensionState extensionState,
  ) {
    final normalized = service.trim().toLowerCase();
    return extensionState.extensions
        .where(
          (ext) =>
              ext.enabled &&
              ext.hasDownloadProvider &&
              ext.id.trim().toLowerCase() == normalized,
        )
        .firstOrNull;
  }

  static bool _replacesLegacyProvider(
    String service,
    String legacyProviderId,
    ExtensionState extensionState,
  ) {
    final normalizedService = service.trim().toLowerCase();
    final normalizedLegacy = legacyProviderId.trim().toLowerCase();
    if (normalizedService == normalizedLegacy) return true;
    return _findDownloadExtension(
          normalizedService,
          extensionState,
        )?.replacesBuiltInProviders.contains(normalizedLegacy) ??
        false;
  }

  static String _determineOutputExt(
    String quality,
    String service,
    ExtensionState extensionState,
  ) {
    final preferred = _findDownloadExtension(
      service,
      extensionState,
    )?.preferredDownloadOutputExtension;
    if (preferred != null) {
      final normalized = preferred.startsWith('.')
          ? preferred.toLowerCase()
          : '.${preferred.toLowerCase()}';
      if (normalized == '.mp4') return '.m4a';
      if (const {'.flac', '.m4a', '.mp3', '.opus'}.contains(normalized)) {
        return normalized;
      }
    }
    if (_replacesLegacyProvider(service, 'tidal', extensionState) &&
        quality == 'HIGH') {
      return '.m4a';
    }
    final q = quality.toLowerCase();
    if (q == 'alac' || q.startsWith('aac')) return '.m4a';
    if (q.startsWith('opus')) return '.opus';
    if (q.startsWith('mp3')) return '.mp3';
    return '.flac';
  }

  static bool _shouldForceContainerConversion({
    required DownloadResult response,
    required String actualService,
    required String outputExt,
    required ExtensionState extensionState,
  }) {
    final audioFormat = normalizeAudioFormatValue(response.audioCodec);
    final isKnownLossy =
        isLossyAudioFormat(audioFormat) && !isInconclusiveAudioCodec(audioFormat);
    final extensionRequires =
        outputExt.trim().toLowerCase() == '.flac' &&
        extensionState.extensions.any(
          (ext) =>
              ext.enabled &&
              ext.hasDownloadProvider &&
              (ext.id.trim().toLowerCase() == actualService ||
                  ext.replacesBuiltInProviders.contains(actualService)) &&
              ext.requiresNativeContainerConversion,
        );
    return response.requiresContainerConversion ||
        (!isKnownLossy && extensionRequires);
  }

  static String _knownProviderTrackId(Track track, String provider) {
    final normalizedProvider = provider.trim().toLowerCase();
    final normalizedSource = track.source?.trim().toLowerCase() ?? '';
    final rawId = track.id.trim();
    if (rawId.isEmpty) return '';
    final separator = rawId.indexOf(':');
    if (normalizedSource == normalizedProvider && normalizedSource.isNotEmpty) {
      return separator >= 0 && separator + 1 < rawId.length
          ? rawId.substring(separator + 1)
          : rawId;
    }
    if (separator > 0 &&
        rawId.substring(0, separator).toLowerCase() == normalizedProvider) {
      return rawId.substring(separator + 1);
    }
    return '';
  }

  static DownloadRequestPayload _buildPayload({
    required Track track,
    required String itemId,
    required String service,
    required String quality,
    required String outputDir,
    required String outputExt,
    required AppSettings settings,
    required ExtensionState extensionState,
    required Extension? selectedExtension,
    String? deezerTrackId,
  }) {
    var payloadSpotifyId = track.id;
    var payloadQobuzId = '';
    var payloadTidalId = '';
    if (track.id.startsWith('qobuz:')) {
      payloadQobuzId = track.id.substring(6);
      if (_replacesLegacyProvider(service, 'qobuz', extensionState)) {
        payloadSpotifyId = '';
      }
    }
    if (track.id.startsWith('tidal:')) {
      payloadTidalId = track.id.substring(6);
      if (_replacesLegacyProvider(service, 'tidal', extensionState)) {
        payloadSpotifyId = '';
      }
    }

    return DownloadRequestPayload(
      isrc: track.isrc ?? '',
      service: service,
      downloadProvider: service,
      providerTrackId: _knownProviderTrackId(track, service),
      spotifyId: payloadSpotifyId,
      trackName: track.name,
      artistName: track.artistName,
      albumName: track.albumName,
      albumArtist:
          DownloadMetadataResolver.albumArtistForMetadata(track, settings) ??
          '',
      outputDir: outputDir,
      filenameFormat: 'stream_track',
      quality: quality,
      embedMetadata: false,
      embedLyrics: false,
      embedReplayGain: false,
      postProcessingEnabled: false,
      autoConvertDownloads: false,
      trackNumber: (track.trackNumber ?? 0) > 0 ? track.trackNumber! : 0,
      discNumber: (track.discNumber ?? 0) > 0 ? track.discNumber! : 0,
      totalTracks: track.totalTracks ?? 0,
      totalDiscs: track.totalDiscs ?? 0,
      releaseDate: track.releaseDate ?? '',
      itemId: itemId,
      durationMs: track.duration * 1000,
      source: track.source ?? '',
      explicit: track.explicit == true,
      albumType: track.albumType ?? '',
      upc: track.upc ?? '',
      qobuzId: payloadQobuzId,
      tidalId: payloadTidalId,
      deezerId: deezerTrackId ?? '',
      lyricsMode: 'none',
      storageMode: 'app',
      outputExt: outputExt,
      requiresContainerConversion: _shouldForceContainerConversion(
        response: DownloadResult.fromMap(const {}),
        actualService: service.toLowerCase(),
        outputExt: outputExt,
        extensionState: extensionState,
      ),
      songLinkRegion: settings.songLinkRegion,
      networkConcurrencyLimit:
          selectedExtension?.downloadTransferPolicy.maxConcurrentDownloads ?? 3,
    );
  }
}
