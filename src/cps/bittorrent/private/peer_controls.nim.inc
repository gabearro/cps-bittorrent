## Synchronous controls. Call from the client's executor under client.mtx.
## Retired peers still deliver pekDisconnected for cleanup of reservations,
## connection slots, the availability map and the active request windows.

proc prunePeerPolicy(client: TorrentClient) =
  let now = epochTime()
  for ip in safeTableKeys(client.disconnectedUntil):
    if client.disconnectedUntil[ip] <= now: client.disconnectedUntil.del(ip)
  # Rebuild in one pass so heap reordering cannot skip another blocked IP.
  var keep: HeapQueue[PendingPeer]
  while client.pendingPeers.len > 0:
    let item = client.pendingPeers.pop()
    if client.peerIpBlocked(item.ip):
      client.pendingPeerKeys.del(item.key)
      client.forgetPeerRoutes(item.key)
    else:
      keep.push(item)
  client.pendingPeers = move(keep)
  for key in safeTableKeys(client.pexPeerFlags):
    if client.peerIpBlocked(peerIpFromKey(key)):
      client.forgetPexTarget(key)
      client.hp.removeTarget(key)
  for key in client.snapshotPeerKeys():
    let peer = client.peers.getOrDefault(key)
    if peer == nil or not client.peerIpBlocked(peer.ip): continue
    client.forgetPeerRoutes(key)
    client.hp.removeTarget(key)
    client.hp.forgetRelay(key)
    client.forgetPexTransport(key)
    client.utpReconnectState.del(key)
    client.utpReconnectInProgress.excl(key)
    peer.closedByPolicy = true
    if peer.closeReason.len == 0: peer.closeReason = "Blocked by peer policy"
    peer.retirePeer()

proc updatePeerPolicy*(client: TorrentClient, list: PeerIpFilter, ips: openArray[string]) =
  ## A live blocklist refresh rechecks pending and connected peers as well.
  client.config.setPeerBans(ips)
  client.config.peerFilter = list
  client.prunePeerPolicy()

proc disconnectPeer*(client: TorrentClient, endpoint: string, generation: uint32,
                     ban = false): bool =
  ## A stale inspector must never act on a replacement at the same address.
  let peer = client.peers.getOrDefault(endpoint)
  if peer == nil or peer.connGeneration != generation or
      peer.state == psDisconnected or client.state notin {csDownloading, csSeeding}:
    return false
  let host = canonicalPeerIp(peer.ip)
  if ban:
    if client.config.peerBans.len >= MaxPeerBans and host notin client.config.peerBans:
      return false
    client.config.peerBans.incl(host)
    when declared(forgetCachedPeer): client.forgetCachedPeer(host)
    peer.closeReason = "Banned by user"
  else:
    # Peer discovery would otherwise reconnect to the same IP in the next
    # pass, often at a different listen port from the original connection.
    client.disconnectedUntil[host] = epochTime() + ManualDisconnectSeconds
    peer.closeReason = "Disconnected by user"
  client.prunePeerPolicy()
  true

proc removePeerBan*(client: TorrentClient, ip: string): bool =
  let host = canonicalPeerIp(ip)
  result = host in client.config.peerBans
  client.config.peerBans.excl(host)

proc addManualPeer*(client: TorrentClient, endpoint: string): bool =
  ## Local user action only. Numeric LAN addresses are allowed, private
  ## torrents keep their tracker-only policy and other peers keep their slots.
  if client.isPrivate or client.state notin {csDownloading, csSeeding}: return false
  let (ip, port) = parsePeerEndpoint(endpoint)
  if not client.supportsPeerFamily(ip) or client.config.peerFilter.blocks(ip) or
      ip in client.config.peerBans or
      client.isOwnAddress(ip, port): return false
  let key = peerKey(ip, port)
  if key in client.peers: return false
  for active in client.peerKeysCached:
    if peerIpFromKey(active) == ip: return false
  var trackerRoutes: set[SwarmRoute]
  if key in client.pendingPeerKeys:
    # Reprioritize the manual hint without losing independent authorization
    # if the magnet turns out to be private after metadata arrives.
    if client.metadataWindow != nil:
      client.metadataWindow.confirmedRoutes.withValue(key, confirmed):
        trackerRoutes.incl(confirmed[])
      let other = client.otherPeerRoutes.getOrDefault(key)
      if other.source == srcTracker: trackerRoutes.incl(other.swarm)
      for i in 0 ..< client.pendingPeers.len:
        if client.pendingPeers[i].key == key:
          if client.pendingPeers[i].source == srcTracker:
            trackerRoutes.incl(client.pendingPeers[i].swarm)
          break
    client.removePendingPeer(key)
  elif client.pendingPeers.len >= MaxPendingPeers:
    # Retain queued manual requests ahead of automatically learned ones.
    var worst = -1
    for i in 0 ..< client.pendingPeers.len:
      if client.pendingPeers[i].source == srcManual: continue
      if worst < 0 or client.pendingPeers[worst] < client.pendingPeers[i]: worst = i
    if worst < 0: return false
    client.removePendingPeer(client.pendingPeers[worst].key)
  client.disconnectedUntil.del(ip)
  client.failedIps.del(ip)
  client.failedPeers.del(key)
  client.alternateFailures.del(key)
  client.knownSeeders.del(key)
  if client.metadataWindow != nil: client.metadataWindow.hasExplicitPeers = true
  result = client.queuePeerIfNeeded(ip, port, srcManual)
  if result and client.hasAlternate:
    discard client.queuePeerIfNeeded(ip, port, srcManual, swarm = srAlternate)
  for swarm in trackerRoutes:
    discard client.queuePeerIfNeeded(ip, port, srcTracker, swarm = swarm)
