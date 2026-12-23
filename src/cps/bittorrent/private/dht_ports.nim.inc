## BEP 5 PORT exchange. The peer event loop never performs UDP I/O or
## waits for a slot. One service worker confirms candidates before routing.

const
  DhtHintCapacity = 24
  DhtHintHistory = 128
  DhtHintLifetime = 60.0

proc currentDhtPort(client: TorrentClient, ip: string): uint16 =
  # A magnet's privacy is unknown until metadata has been authenticated.
  if client.pieceMgr == nil or client.config.metadataOnly or client.isPrivate or
      not client.dhtEnabled or not client.config.enableDht or
      client.state notin {csDownloading, csSeeding} or
      client.stopSignal.finished or client.dhtStop.finished: return 0
  let service = client.dht
  if service == nil or service.readOnly or service.closed or service.stopSignal.finished or
      service.boundPort == 0 or service.portHints == nil or service.portHints.isClosed or
      service.dhtSock == nil or service.dhtSock.closed: return 0
  let host = unmapIpv4(ip)
  if isIpv6(host) and service.dhtSock.domain == AF_INET: return 0
  when declared(peerIpBlocked):
    if client.peerIpBlocked(host): return 0
  var marker: NodeId
  marker[0] = 1  # The node ID is unknown until the first response.
  if service.shouldAcceptDhtNode(marker, host): return service.boundPort

proc portExchangeActive(client: TorrentClient, peer: PeerConn): bool =
  peer.wasConnected and peer.state == psActive and peer.peerSupportsDht and
    peer.localDhtPort != 0 and peer.localDhtPort == client.currentDhtPort(peer.ip)

proc claimPortHint(service: DhtService, key: string, now: float): bool =
  # Deduplicate across every torrent sharing this socket.
  withSpinLock(service.dhtSpinLock):
    if service.portCooldown.getOrDefault(key) > now: return false
    if service.portCooldown.len >= DhtHintHistory:
      var old: seq[string]
      for endpoint, deadline in service.portCooldown:
        if deadline <= now: old.add(endpoint)
      for endpoint in old: service.portCooldown.del(endpoint)
      if service.portCooldown.len >= DhtHintHistory: return false
    service.portCooldown[key] = now + DhtHintLifetime
    result = true

proc offerDhtPort(client: TorrentClient, peer: PeerConn, port: uint16) =
  if port == 0 or peer.receivedDhtPort or not client.portExchangeActive(peer): return
  peer.receivedDhtPort = true
  let endpoint = unmapIpv4(peer.ip)
  let host = if isIpv6(endpoint): canonicalizeIpv6(endpoint) else: endpoint
  let service = client.dht
  if host in ["127.0.0.1", "::1"] and port == service.boundPort: return
  let key = peerKey(host, port)
  if not service.claimPortHint(key, epochTime()): return
  let hint = DhtPortHint(peer: peer, stopped: client.dhtStop,
                         node: DhtNode(ip: host, port: port))
  if not service.portHints.trySend(hint):
    withSpinLock(service.dhtSpinLock):
      service.portCooldown.del(key)

proc hintActive(hint: DhtPortHint): bool =
  # The owning torrent may have stopped while this hint waited in the
  # queue or while a shared lookup permit was pending.
  not hint.stopped.finished and hint.peer.state == psActive and not hint.peer.commands.isClosed
