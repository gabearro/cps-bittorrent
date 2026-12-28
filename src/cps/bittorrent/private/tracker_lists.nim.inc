## User-edited tracker tiers and BEP 28 exchange are distinct sources. Never
## promote a peer-supplied URL to trusted metainfo or to a saved override.

proc collectTrackerUrls(metainfo: TorrentMetainfo): seq[string]

const MaxWebTrackerSessions* = 8  ## Persistent WebSocket limit per torrent.

proc trackerAllowed(client: TorrentClient, url: string): bool {.inline.} =
  if url.isWebSocketTracker: return client.webTorrentEnabled()
  if client.config.route.isProxied and client.metainfo.sourceTrackerOnly(url): return false
  not client.config.disableTrackerUrlData or not requiresTrackerUrlData(url)

proc permittedTrackers(client: TorrentClient, urls: seq[string]): seq[string] =
  # Apply this before private failover picks its first URL. Keep all source
  # tiers intact so edits and exports preserve the original tracker identity.
  var webTrackers = 0
  for url in urls:
    if not client.trackerAllowed(url): continue
    # Announce permits protect connection setup. WebSockets outlive the
    # permits, so bound the resident set separately in original tier order.
    if url.isWebSocketTracker:
      if webTrackers >= MaxWebTrackerSessions: continue
      inc webTrackers
    result.add(url)

proc webTrackerStandby*(client: TorrentClient, url: string): bool =
  ## True for an enabled WebSocket tracker waiting outside the resident set.
  ## Inspect on the torrent's executor, like trackerTiers.
  client.webTorrentEnabled and url.isWebSocketTracker and
    client.trackers != nil and url notin client.trackers.urls

proc validateTrackerTiers*(tiers: seq[seq[string]]): bool =
  ## Check an explicit public tracker edit, without resolving any host.
  ## Empty lists disable tracking. Empty tiers and malformed URLs are invalid.
  var count = 0
  for tier in tiers:
    if tier.len == 0: return false
    for url in tier:
      inc count
      if count > MaxTrackerUrls or not validTrackerUrl(url): return false
  true

proc effectiveTrackerTiers(legacy: string, tiers: seq[seq[string]]): seq[seq[string]] =
  # BEP 12: a parsed announce-list supersedes the legacy announce URL.
  # Explicit edits and magnet hints already have their own ordered tiers.
  if tiers.len > 0: return tiers
  if legacy.len > 0: result = @[@[legacy]]

proc trackerTiers*(client: TorrentClient): seq[seq[string]] =
  ## Configured trackers in tier order, excluding untrusted peer suggestions.
  ## As with other client state, read on the owning executor.
  if client == nil: return
  effectiveTrackerTiers(client.metainfo.announce, client.metainfo.announceList)

proc originalTrackerTiers*(client: TorrentClient): seq[seq[string]] =
  ## Baseline tiers for restoring a manual override, never TEX suggestions.
  if client != nil and client.hasTrackerOriginal:
    return effectiveTrackerTiers(client.originalAnnounce, client.originalAnnounceList)
  client.trackerTiers()

proc canExchangeTrackers(client: TorrentClient): bool {.inline.} =
  client.config.enableTrackerExchange and not client.config.route.isProxied and not client.isPrivate and
    not client.config.metadataOnly and client.metadataExchange == nil

iterator exchangedTrackers*(client: TorrentClient): string =
  ## Active, peer-suggested additions only. A retired tracker's last
  ## response can outlive the route until its stopped announce completes.
  if client.canExchangeTrackers and not client.config.overrideTrackers:
    for url in client.texCandidates: yield url

proc trackerSource*(client: TorrentClient, url: string): string =
  ## Classify an active tracker row on the owner executor. A magnet's
  ## original hints remain magnet hints after a metadata cache restore.
  if client == nil: return ""
  if client.config.overrideTrackers and client.hasTrackerOriginal: return "Manual"
  if client.texLog != nil and url in client.texLog.sources: return "Peer Exchange"
  if client.metainfo.trackersFromMagnet: "Magnet" else: "Original"

proc trackerContributor*(client: TorrentClient, url: string): string =
  ## First peer to contribute this active suggestion, on the owner executor.
  if client != nil and client.texLog != nil:
    result = client.texLog.sources.getOrDefault(url).peer

proc trackerExchangeVerified*(client: TorrentClient, url: string): bool =
  ## True after a successful announce to this active suggestion, including
  ## either route of a hybrid. Scrapes do not qualify. Owner executor only.
  client != nil and client.texLog != nil and client.texLog.sources.getOrDefault(url).verified

proc trackerExchangePeerStats*(client: TorrentClient, peer: PeerConn): PeerTrackerExchangeStats =
  ## Snapshot on the owner executor. Read between awaits, or inside an
  ## existing client.mtx section. No locks are acquired here.
  if client == nil or peer == nil: return
  if peer.texTraffic != nil: result = peer.texTraffic.stats
  result.advertised = peer.state == psActive and peer.extensions.supportsExtension(ExtLtTrackers)
  result.negotiated = result.advertised and client.canExchangeTrackers and
    peer.extensions.localId(ExtLtTrackers) != 0

proc trackerExchangeStats*(client: TorrentClient): TrackerExchangeStats =
  ## Owned, bounded activity snapshot. Call on the owner executor between
  ## awaits. Safe inside an existing client.mtx or trackerLock section.
  ## Session totals survive list edits. Active and successful counts refer
  ## only to current suggestions. Manual lists can send but reject additions.
  if client == nil: return
  let log = client.texLog
  if log != nil:
    result = log.totals
    for event in log.recent: result.recent.add(event)
    result.activeUrls = client.texCandidates.len
    for source in log.sources.values:
      if source.verified: inc result.successfulUrls
  result.enabled = client.config.enableTrackerExchange
  result.available = client.canExchangeTrackers and client.localExtensions.localId(ExtLtTrackers) != 0
  result.shareableUrls = client.texPublic.len
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    let stats = client.trackerExchangePeerStats(peer)
    if stats.advertised: inc result.advertisedPeers
    if stats.negotiated: inc result.negotiatedPeers

const TexActivityLimit = 32

proc recordTex(log: TrackerExchangeLog, now: float, action, peer, reason: string,
               count: int, url = "") =
  log.totals.lastActivity = now
  log.totals.lastPeer = peer
  if log.recent.len == TexActivityLimit: discard log.recent.popLast()
  log.recent.addFirst(TrackerExchangeActivity(time: now, action: action, peer: peer,
    reason: reason, count: count, url: url))

proc trackTex(client: TorrentClient, peer: PeerConn): TrackerExchangeLog =
  # Capture the ledger only. Neither a queued message nor a disconnected
  # peer should keep a reference to the transfer's connection graph.
  if client.texLog == nil: client.texLog = TrackerExchangeLog()
  let log = client.texLog
  if peer.texTraffic == nil:
    peer.texTraffic = TrackerExchangeTraffic()
    peer.texTraffic.didSend = proc(p: PeerConn, count: int, now: float) =
      inc p.texTraffic.stats.messagesSent
      p.texTraffic.stats.urlsSent += count
      p.texTraffic.stats.lastActivity = now
      inc log.totals.messagesSent
      log.totals.urlsSent += count
      log.recordTex(now, "sent", p.cachedAddr, "Sent tracker update", count)
  log

proc noteTexAnnounce(client: TorrentClient, url: string, success: bool, now: float,
                     retire: bool) =
  let log = client.texLog
  if log == nil or not client.canExchangeTrackers or client.config.overrideTrackers: return
  log.sources.withValue(url, source):
    if retire:
      source.verified = false
      client.texVerified.excl(url)
      let index = client.texCandidates.find(url)
      if index >= 0: client.texCandidates.delete(index)
      log.recordTex(now, "failed", source.peer, "Removed after repeated announce failures", 1, url)
    elif success:
      if source.verified: return
      source.verified = true
      log.recordTex(now, "announced", source.peer, "Tracker accepted the announce", 1, url)
    else:
      log.recordTex(now, "failed", source.peer, "Tracker announce failed", 1, url)

proc updateTexList(client: TorrentClient) =
  if not client.canExchangeTrackers: return
  var next: seq[string]
  var known: HashSet[string]
  for url in collectTrackerUrls(client.metainfo) & client.texCandidates:
    if next.len >= TexLimit: break
    if url in client.texVerified and client.trackerAllowed(url) and validTrackerUrl(url, exchange = true) and
        not known.containsOrIncl(normalizedTrackerUrl(url)):
      next.add(url)
  let registry = addr client.localExtensions
  if registry[].localId(ExtLtTrackers) != 0 and client.texPublic == next: return
  discard registry[].registerExtension(ExtLtTrackers)
  client.texPublic = move(next)
  registry.localTrackerHash = trackerListHash(client.texPublic)
  # A magnet never negotiates TEX before authenticating the private flag.
  # Teach peers that connected during metadata exchange the new local ID.
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer == nil: continue
    let newlyEnabled = peer.extensions.localId(ExtLtTrackers) == 0
    discard peer.extensions.registerExtension(ExtLtTrackers)
    peer.extensions.localTrackerHash = registry.localTrackerHash
    if newlyEnabled and peer.peerSupportsExtensions and peer.state == psActive:
      discard peer.commands.trySend(extendedMsg(ExtHandshakeId, encodeExtHandshake(
        peer.extensions, peer.localMetadataSize, peer.localUtpPort, MaxQueuedUploads)))

proc configureTrackerList(client: TorrentClient, embedded = true) =
  if client.isPrivate:
    client.config.overrideTrackers = false
    client.config.trackerTiers.setLen(0)
    if client.trackers != nil:
      let safe = client.permittedTrackers(client.trackers.urls)
      if safe.len != client.trackers.urls.len:
        client.trackers.urls = safe
        client.trackers.privateIndex = 0
        client.trackers.changed.set()
    if client.trackers != nil and client.trackers.urls.len > 1:
      client.trackers.switchPrivate = true
      client.trackers.changed.set()
    return
  if client.config.overrideTrackers:
    if not validateTrackerTiers(client.config.trackerTiers):
      raise newException(ValueError, "Invalid tracker list")
    if not client.hasTrackerOriginal:
      client.originalAnnounce = client.metainfo.announce
      client.originalAnnounceList = client.metainfo.announceList
      client.hasTrackerOriginal = true
    var seen: HashSet[string]
    var tiers: seq[seq[string]]
    for tier in client.config.trackerTiers:
      var row: seq[string]
      for url in tier:
        if not seen.containsOrIncl(normalizedTrackerUrl(url)): row.add(url)
      if row.len > 0: tiers.add(move(row))
    client.metainfo.announceList = tiers
    client.metainfo.announce = if tiers.len > 0: tiers[0][0] else: ""
    client.config.trackerTiers = move(tiers)
    client.texCandidates.setLen(0)
    client.texVerified.clear()
    if client.texLog != nil: client.texLog.sources.clear()
    if client.trackers != nil:
      client.trackers.urls = client.permittedTrackers(collectTrackerUrls(client.metainfo))
      client.trackers.changed.set()
  if client.canExchangeTrackers:
    # A magnet can receive a successful start reply before metadata
    # establishes its privacy. Reuse that evidence on resolution and edits.
    for url in collectTrackerUrls(client.metainfo):
      if client.texVerified.len >= TexLimit: break
      if not client.trackerAllowed(url) or not validTrackerUrl(url, exchange = true): continue
      # Authentication of a cached magnet's info dictionary does not
      # verify its separate tracker hints. A .torrent embeds its own list.
      var verified = embedded and not client.metainfo.trackersFromMagnet and
                     not client.config.overrideTrackers
      if not verified:
        withSpinLock(client.trackerLock):
          verified = client.trackerRuntime.getOrDefault(url).announced
      if verified: client.texVerified.incl(url)
  client.updateTexList()

proc replaceTrackers*(client: TorrentClient, tiers: seq[seq[string]]): bool =
  ## Apply an explicit edit on the client executor. As before, public URLs
  ## announce concurrently. Tier order is preserved for display and restore.
  ## Unchanged routes retain their interval, tracker ID and event history.
  ## Private or unresolved torrents cannot be redirected by an edit.
  if client == nil or client.state in {csStopping, csStopped} or client.isPrivate or
      client.metadataExchange != nil or not validateTrackerTiers(tiers): return false
  client.config.overrideTrackers = true
  client.config.trackerTiers = tiers
  client.configureTrackerList(embedded = false)
  true

proc restoreTrackers*(client: TorrentClient): bool =
  ## Release the override as well as restoring the original URL list. This
  ## allows opt-in tracker exchange to accept suggestions again. Never take
  ## original URLs from the UI or promote an exchanged URL to metainfo.
  if client == nil or client.state in {csStopping, csStopped} or client.isPrivate or
      client.metadataExchange != nil: return false
  if not client.hasTrackerOriginal: return not client.config.overrideTrackers
  client.metainfo.announce = move client.originalAnnounce
  client.metainfo.announceList = move client.originalAnnounceList
  client.hasTrackerOriginal = false
  client.config.overrideTrackers = false
  client.config.trackerTiers.setLen(0)
  client.texCandidates.setLen(0)
  client.texVerified.clear()
  if client.texLog != nil: client.texLog.sources.clear()
  if client.trackers != nil:
    client.trackers.urls = client.permittedTrackers(collectTrackerUrls(client.metainfo))
    client.trackers.changed.set()
  client.configureTrackerList()
  true

proc sendTex(client: TorrentClient, peer: PeerConn, now: float) =
  if not client.canExchangeTrackers or peer.state != psActive or
      peer.extensions.localId(ExtLtTrackers) == 0: return
  let id = peer.extensions.remoteId(ExtLtTrackers)
  if id == 0 or peer.sentTrackers == client.texPublic or
      (peer.lastTexSent > 0 and now - peer.lastTexSent < TexInterval): return
  if peer.extensions.trackerHash == client.localExtensions.localTrackerHash:
    peer.sentTrackers = client.texPublic
    return
  var added: seq[string]
  for url in client.texPublic:
    if url notin peer.sentTrackers: added.add(url)
  if added.len == 0: return
  let payload = encodeTrackerExchange(added)
  if payload.len == 0: return
  discard client.trackTex(peer)
  var msg = extendedMsg(id, payload)
  msg.texUrlCount = added.len.uint8
  if peer.commands.trySend(move(msg)):
    peer.sentTrackers = client.texPublic
    peer.lastTexSent = now

proc receiveTex(client: TorrentClient, peer: PeerConn, payload: string, now: float) =
  if not client.canExchangeTrackers or peer.extensions.localId(ExtLtTrackers) == 0: return
  let log = client.trackTex(peer)
  inc log.totals.messagesReceived
  inc peer.texTraffic.stats.messagesReceived
  peer.texTraffic.stats.lastActivity = now
  # Manual lists, even empty ones, are authoritative. A blocked or withdrawn
  # negotiation cannot consume the next valid update's pacing window.
  let policy =
    if not peer.extensions.supportsExtension(ExtLtTrackers): "Tracker exchange is not negotiated"
    elif client.config.overrideTrackers: "Manual tracker list"
    elif log.sources.len >= TexLimit: "Tracker limit reached"
    elif peer.lastTexReceived > 0 and now - peer.lastTexReceived < TexInterval:
      "Updates are limited to one every two minutes"
    else: ""
  if policy.len == 0: peer.lastTexReceived = now
  var report: TrackerExchangeReport
  let urls = decodeTrackerExchange(payload, report, countOnly = policy.len != 0)
  if not report.valid:
    inc log.totals.invalidMessages
    log.recordTex(now, "rejected", peer.cachedAddr, "Malformed or oversized message", 0)
    return
  log.totals.urlsReceived += report.received
  peer.texTraffic.stats.urlsReceived += report.received
  log.recordTex(now, "received", peer.cachedAddr, "Received tracker update", report.received)
  template reject(count: int, reason: string) =
    if count > 0:
      log.totals.urlsRejected += count
      peer.texTraffic.stats.urlsRejected += count
      log.recordTex(now, "rejected", peer.cachedAddr, reason, count)
  if policy.len != 0:
    reject(report.received, policy)
    return
  reject(report.invalid, "Invalid tracker URL")
  reject(report.sensitive, "Credentials, query, fragment or nonstandard path")
  reject(report.nonPublic, "Non-public tracker address")
  var known: HashSet[string]
  if urls.len != 0:
    for url in collectTrackerUrls(client.metainfo):
      known.incl(normalizedTrackerUrl(url))
    for url in log.sources.keys:
      known.incl(normalizedTrackerUrl(url))
  var full, added = 0
  for url in urls:
    if not client.trackerAllowed(url):
      reject(1, "UDP tracker URL data disabled")
      continue
    if known.containsOrIncl(normalizedTrackerUrl(url)):
      inc report.duplicate
    elif log.sources.len >= TexLimit:
      inc full
    else:
      client.texCandidates.add(url)
      log.sources[url] = (peer.cachedAddr, false)
      inc added
      log.recordTex(now, "accepted", peer.cachedAddr, "Accepted for announce", 1, url)
  reject(report.duplicate, "Duplicate tracker")
  reject(full, "Tracker limit reached")
  log.totals.urlsAccepted += added
  peer.texTraffic.stats.urlsAccepted += added
  if added > 0 and client.trackers != nil: client.trackers.changed.set()
