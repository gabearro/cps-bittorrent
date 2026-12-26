## Per-torrent contact history stays with the client executor. The blocking
## worker receives a detached, bounded snapshot and never visits peer state.

proc peerHistoryEnabled(client: TorrentClient): bool {.inline.} =
  client.config.peerCacheDir.len > 0 and client.initialCheckComplete and
    client.pieceMgr != nil and not client.config.metadataOnly and
    not client.isPrivate and not client.metainfo.info.isPrivate

proc historyRoot(client: TorrentClient): string =
  if not client.peerHistoryEnabled(): return ""
  let root = client.config.peerCacheDir.normalizedPath
  let payload = (client.config.downloadDir / client.metainfo.info.name).normalizedPath
  if root == payload or root.startsWith(payload & DirSep): return ""
  root

proc historyAddress(ip: string, port: uint16): CompactPeer =
  let plain = unmapIpv4(ip)
  if ':' in plain:
    try:
      return (canonicalizeIpv6(plain), port)
    except ValueError:
      return
  (plain, port)

proc allowedHistory(client: TorrentClient, address: CompactPeer): bool =
  if address.port == 0 or not isRoutableIp(address.ip) or
     address in client.excludedHistory or (address.ip, 0'u16) in client.excludedHistory:
    return false
  not client.peerIpBlocked(address.ip)

proc dropHint(client: TorrentClient, address: CompactPeer) =
  if address in client.peerHints:
    client.peerHints.del(address)
    client.historyDirty = true
    let key = peerKey(address.ip, address.port)
    if key in client.pendingPeerKeys:
      for i in 0 ..< client.pendingPeers.len:
        if client.pendingPeers[i].key == key and client.pendingPeers[i].source == srcUnknown:
          client.removePendingPeer(key)
          break

proc historyDialAllowed(client: TorrentClient, ip: string, port: uint16): bool =
  # A saturated queue can outlive a restored endpoint's remaining lifetime.
  let address = historyAddress(ip, port)
  if address in client.excludedHistory or (address.ip, 0'u16) in client.excludedHistory:
    return false
  # A retry may have been queued after the original attempt expired or
  # evicted the record. Only fresh discovery can authorize that address.
  if address notin client.peerHints: return false
  if client.peerHistoryEnabled() and client.allowedHistory(address) and
      client.peerHints[address].current(getTime().toUnix):
    return true
  client.dropHint(address)

proc forgetCachedPeer*(client: TorrentClient, ip: string, port: uint16 = 0) =
  ## Call on the client executor when excluding a peer. A zero port removes
  ## all endpoints at this IP. Suppress future history during this session,
  ## including any restoration or verified contribution still in flight.
  ## Use the IP filter as well to block independent tracker discoveries.
  if client.config.peerCacheDir.len == 0: return
  let rejected = historyAddress(ip, port)
  if rejected.ip.len == 0: return
  client.excludedHistory.incl(rejected)
  for address in safeTableKeys(client.peerHints):
    if address.ip == rejected.ip and (port == 0 or address.port == port):
      client.dropHint(address)

proc hintRank(hint: PeerHint): int64 =
  # Prefer recent peers, with a limited bonus for repeat contributions.
  hint.seen + min(int(hint.confirmed), 10) * 120

proc rememberContributor(client: TorrentClient, key: string) =
  # The piece was hashed and persisted before this point. Exclude inbound
  # ephemeral ports, LAN contacts, failed dials and relay-only transports.
  if not client.peerHistoryEnabled() or key.len == 0: return
  let peer = client.peers.getOrDefault(key)
  if peer == nil or peer.inbound or peer.transport == ptWebRtc or
     not peer.wasConnected or peer.bytesDownloaded <= 0 or
     peer.source in {srcIncoming, srcLsd, srcHolepunch}: return
  let address = historyAddress(peer.ip, peer.port)
  if not client.allowedHistory(address): return
  let now = getTime().toUnix
  let previous = client.peerHints.getOrDefault(address)
  if previous.confirmed == 0 and client.peerHints.len >= peer_cache.MaxPeerHistory:
    var worst: CompactPeer
    var rank = high(int64)
    for endpoint, hint in client.peerHints:
      if hint.hintRank < rank:
        worst = endpoint
        rank = hint.hintRank
    client.dropHint(worst)
  let count = if previous.current(now): min(255, previous.confirmed.int + 1) else: 1
  client.peerHints[address] = PeerHint(address: address, seen: now, confirmed: uint8(count),
    alternate: client.swarmFor(peer.infoHash) == srAlternate)
  client.historyDirty = true

proc loadHints(directory, key: string): CpsFuture[PeerSnapshot] =
  if currentRuntime().runtimeFlavor == rfMultiThread:
    return spawnBlocking(proc(): PeerSnapshot {.gcsafe.} =
      readPeerHistory(directory, key))
  completedFuture(readPeerHistory(directory, key))

proc saveHints(directory, key: string, hints: seq[PeerHint]): CpsVoidFuture =
  if currentRuntime().runtimeFlavor == rfMultiThread:
    return spawnBlocking(proc() {.gcsafe.} =
      writePeerHistory(directory, key, hints))
  writePeerHistory(directory, key, hints)
  completedVoidFuture()

proc restorePeerHistory(client: TorrentClient): CpsVoidFuture {.cps.} =
  let directory = client.historyRoot()
  if directory.len == 0: return
  let key = client.metainfo.info.peerCacheKey()
  if key.len == 0: return
  var snapshot: PeerSnapshot
  try:
    snapshot = await loadHints(directory, key)
  except CatchableError:
    return
  if not snapshot.found or client.stopSignal.finished or not client.peerHistoryEnabled(): return
  client.historyDirty = snapshot.pruned
  # Feed the ordinary admission path, including self checks, blocked IPs,
  # connection backoff and the same bounded candidate queue as discovery.
  let now = getTime().toUnix
  # Restored seeds have no payload requests to drive peer selection.
  # Try just a few previous contributors when no tracker can introduce us.
  var seedSlots = if client.pieceMgr.isComplete and client.trackerlessPex:
                    min(SeedPexTarget, max(0, client.config.maxPeers - 1))
                  else: 0
  for hint in snapshot.peers:
    let address = historyAddress(hint.address.ip, hint.address.port)
    if not hint.current(now) or not client.allowedHistory(address) or
        (hint.alternate and not client.hasAlternate):
      client.historyDirty = true
    else:
      client.peerHints[address] = hint
      if not client.pieceMgr.isComplete or seedSlots > 0:
        let swarm = if hint.alternate: srAlternate else: srPrimary
        if client.queuePeerIfNeeded(address.ip, address.port, srcUnknown, swarm = swarm) and seedSlots > 0:
          dec seedSlots

proc savePeerHistory(client: TorrentClient): CpsVoidFuture {.cps.} =
  if not client.historyDirty and client.peerHints.len == 0: return
  let directory = client.historyRoot()
  if directory.len == 0: return
  let key = client.metainfo.info.peerCacheKey()
  if key.len == 0: return
  let now = getTime().toUnix
  var hints: seq[PeerHint]
  for address, hint in client.peerHints:
    if hint.current(now) and client.allowedHistory(address):
      hints.add(hint)
  if not client.historyDirty and hints.len == client.peerHints.len: return
  hints.sort(proc(a, b: PeerHint): int = cmp(b.hintRank, a.hintRank))
  try:
    await saveHints(directory, key, hints)
  except CatchableError:
    discard # Failure to persist optional history must never prevent stopping.
