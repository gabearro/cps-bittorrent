## Keep authenticated magnet identity separate from untrusted network hints.
## Exact sources may describe the swarm, but only the original magnet may
## select another routing key, provide a credential or request a private URL.

import std/[sets, strutils, uri]
import ./[magnet_fetch, metadata, metainfo, tracker_exchange, utils]

proc sourceTracker(url: string): bool =
  if url.len notin 8..480 or '?' in url: return false
  # Apply the same conservative path rules as tracker exchange without
  # allowing WebTorrent trackers to propagate via lt_tex.
  let checked = if url.startsWith("wss://"): "https://" & url[6..^1] else: url
  validTrackerUrl(checked, exchange = true) and validPublicHost(parseUri(checked).hostname)

proc sanitizeMagnetHints*(hints: MagnetSourceHints): MagnetSourceHints {.gcsafe.} =
  ## Validate both freshly fetched and cached hints. No credentials, tracker
  ## passkeys, private addresses or HTTP downgrades enter the hint cache.
  if hints.sourceKey.len != 64 or not hints.sourceKey.allCharsInSet(HexDigits): return
  result.sourceKey = hints.sourceKey.toLowerAscii
  var seen: HashSet[string]
  for tier in hints.trackerTiers:
    if seen.len >= MaxTrackerUrls: break
    var row: seq[string]
    for url in tier:
      if seen.len >= MaxTrackerUrls: break
      if sourceTracker(url) and not seen.containsOrIncl(normalizedTrackerUrl(url)):
        row.add(url)
    if row.len > 0: result.trackerTiers.add(move row)
  for seed in hints.webSeeds:
    if result.webSeeds.len >= MaxMagnetSeeds: break
    if '?' notin seed and validMagnetSourceUrl(seed) and seed notin result.webSeeds:
      result.webSeeds.add(seed)

proc applyMagnetHints*(meta: var TorrentMetainfo, magnet: MagnetLink,
                       hints: MagnetSourceHints = MagnetSourceHints()) {.gcsafe.} =
  ## The caller has already checked the exact topics. Restore the original
  ## link first, preserving explicit tracker precedence and tier boundaries.
  meta.trackersFromMagnet = true
  meta.announce = ""
  meta.announceList = @[]
  meta.urlList = @[]
  meta.httpSeeds = @[]
  meta.magnetHints = MagnetSourceHints()
  var known: HashSet[string]
  for url in magnet.trackers:
    if url.len == 0: continue
    let key = normalizedTrackerUrl(url)
    if key.len > 0 and known.containsOrIncl(key): continue
    meta.announceList.add(@[url])
  if not meta.info.isPrivate:
    for seed in magnet.webSeeds:
      if meta.urlList.len >= MaxMagnetSeeds: break
      if validMagnetSourceUrl(seed) and seed notin meta.urlList: meta.urlList.add(seed)
    if hints.sourceKey.len == 64:
      for url in magnet.exactSources:
        if validMagnetSourceUrl(url) and bytesToHex(sha256(url)) == hints.sourceKey:
          meta.magnetHints = sanitizeMagnetHints(hints)
          break
    for tier in meta.magnetHints.trackerTiers:
      var row: seq[string]
      for url in tier:
        if not known.containsOrIncl(normalizedTrackerUrl(url)): row.add(url)
      if row.len > 0: meta.announceList.add(move row)
    for seed in meta.magnetHints.webSeeds:
      if seed notin meta.urlList: meta.urlList.add(seed)
  if meta.announceList.len > 0: meta.announce = meta.announceList[0][0]

proc parseMagnetSource*(magnet: MagnetLink, source, data: string): TorrentMetainfo {.gcsafe.} =
  ## Require *every* exact topic, including full BTMH and both hybrid hashes.
  ## parseTorrent also validates all supplied v2 piece layers. Never trust a
  ## .torrent's top-level announce or seed fields merely because info matched.
  if source notin magnet.exactSources or not validMagnetSourceUrl(source):
    raise newException(MetainfoError, "Unrecognized HTTPS metadata source")
  result = parseTorrent(data)
  if (magnet.hasV1 and (not result.info.hasV1 or magnet.infoHash != result.info.infoHashV1)) or
      (not magnet.hasV1 and (magnet.infoHashV2 == default(Hash256) or
                             magnet.infoHashV2.truncated != magnet.infoHash)) or
      (magnet.infoHashV2 != default(Hash256) and result.info.infoHashV2 != magnet.infoHashV2):
    raise newException(MetainfoError, "Metadata does not match all magnet topics")
  result.info.infoHash = magnet.infoHash
  var hints = MagnetSourceHints(sourceKey: bytesToHex(sha256(source)),
    trackerTiers: move(result.announceList), webSeeds: move(result.urlList))
  if result.announce.len > 0:
    var found = false
    for tier in hints.trackerTiers:
      if result.announce in tier:
        found = true
        break
    if not found: hints.trackerTiers.insert(@[result.announce], 0)
  result.applyMagnetHints(magnet, hints)

proc sourceTrackerOnly*(meta: TorrentMetainfo, url: string): bool =
  ## Even after a restart, resolve these trackers only to public endpoints.
  for tier in meta.magnetHints.trackerTiers:
    if url in tier: return true
