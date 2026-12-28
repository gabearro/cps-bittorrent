## Exercise actual client admission and disconnect cleanup without a public swarm.
include cps/bittorrent/client
include holepunch_fixture

proc fixture(): TorrentClient =
  localClient(TorrentMetainfo(info: TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))))

proc attach(tc: TorrentClient, ip: string, generation: uint32): PeerConn =
  result = newPeerConn(ip, 6881, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.connGeneration = generation
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc terminal(tc: TorrentClient, p: PeerConn, reason = "") =
  p.state = psDisconnected
  if reason.len > 0:
    runCps(tc.handlePeerEvent(PeerEvent(kind: pekError, peerAddr: p.cachedAddr,
      connGeneration: p.connGeneration, errMsg: reason)))
  runCps(tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration)))

block:
  let tc = fixture()
  tc.config.peerFilter = parsePeerIpFilter("192.0.2.0/24\n2001:db8::/32")
  for source in PeerSource:
    doAssert not tc.queuePeerIfNeeded("::ffff:c000:201", 6881, source)
    doAssert not tc.queuePeerIfNeeded("2001:db8::1", 6881, source)
  doAssert not runCps(tc.addPeer("192.0.2.3", 6881, srcHolepunch, bypassBackoff = true))
  doAssert tc.peers.len == 0 and tc.halfOpenCount == 0
  tc.processPexPeers(@[("192.0.2.3", 6881'u16)], @[uint8(pexHolepunch)], "198.51.100.1:8080")
  doAssert tc.pexPeerFlags.len == 0
  doAssert not tc.addManualPeer("192.0.2.3:6881")
  doAssert tc.addManualPeer("[fd00::4]:6000")
  doAssert not tc.queuePeerIfNeeded("fd00::5", 6000, srcTracker)
  doAssert tc.popPendingPeer().source == srcManual
  tc.config.listenPort = 6000
  doAssert not tc.addManualPeer("127.0.0.1:6000")
  doAssert tc.addManualPeer("127.0.0.1:6001")
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  doAssert not tc.addManualPeer("198.51.100.4:6000")
  doAssert tc.pendingPeerKeys.len == 0
  tc.releaseTransfers()
  echo "PASS: every peer source, direct rendezvous, LAN, self and private gates"

block:
  let tc = fixture()
  const half = MaxPendingPeers div 2
  for i in 1..half:
    doAssert tc.queuePeerIfNeeded("192.0.2." & $i, 7000, srcDht)
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 7000, srcPex)
  let a = tc.attach("192.0.2.140", 19)
  let b = tc.attach("2001:db8:0::9", 20)
  tc.updatePeerPolicy(parsePeerIpFilter("192.0.2.0/24"), @[])
  doAssert a.commands.isClosed and not b.commands.isClosed
  doAssert tc.pendingPeers.len == half and tc.pendingPeerKeys.len == half
  for i in 1..half: doAssert tc.popPendingPeer().ip.startsWith("203.0.113.")
  tc.terminal(a, "Socket closed")
  doAssert tc.connectedPeerCount == 1
  doAssert tc.recentPeerEvents(1)[0].detail == "Blocked by peer policy"
  doAssert not tc.disconnectPeer(b.cachedAddr, 19, ban = true)
  doAssert not b.commands.isClosed and tc.config.bannedPeerIps.len == 0
  doAssert tc.disconnectPeer(b.cachedAddr, 20, ban = true)
  doAssert tc.config.bannedPeerIps == @["2001:db8::9"]
  tc.terminal(b)
  doAssert tc.recentPeerEvents(1)[0].detail == "Banned by user"
  doAssert tc.connectedPeerCount == 0
  doAssert not tc.addManualPeer("[2001:db8::9]:7000")
  doAssert tc.removePeerBan("2001:DB8::9")
  doAssert tc.addManualPeer("[2001:db8::9]:7000")
  tc.releaseTransfers()
  echo "PASS: live policy refresh, heap integrity, stale inspector, ban and unban"

block:
  let tc = fixture()
  let p = tc.attach("192.0.2.1", 1)
  doAssert tc.disconnectPeer(p.cachedAddr, 1)
  tc.terminal(p)
  doAssert not tc.queuePeerIfNeeded("192.0.2.1", 6000, srcTracker)
  doAssert tc.config.bannedPeerIps.len == 0
  doAssert tc.addManualPeer("192.0.2.1:6881")
  doAssert tc.popPendingPeer().source == srcManual
  let q = tc.attach("198.51.100.10", 2)
  tc.terminal(q, "Connection refused\nPrivate detail")
  doAssert tc.recentPeerEvents(1)[0].detail == "Connection refused"
  for i in 0 .. 99: tc.recordPeer(q.cachedAddr, $i, 2)
  doAssert tc.recentPeerEvents().len == MaxPeerHistory
  doAssert tc.recentPeerEvents(1)[0].detail == "99"
  doAssert tc.recentPeerEvents(0).len == 0
  tc.releaseTransfers()
  echo "PASS: disconnect cooldown, explicit retry, bounded failures and timeout history"

block livePeerHistory:
  let tc = fixture()
  let p = tc.attach("2001:db8::11", 5)
  p.transport = ptWebRtc
  p.inbound = true
  p.timeline.channelAt = 1.0
  p.timeline.establishedAt = 2.0
  tc.appendPeerEvent(p.webEvent(true))
  tc.appendPeerEvent(p.webEvent(false))
  let original = tc.peerEventsFor(p)
  doAssert original.len == 2 and original[0].detail == WebPeerConnected
  doAssert original[1].detail == WebChannelOpened and original[1].source == "Incoming"
  for i in 0 ..< 20:
    p.noteTransition(if i mod 2 == 0: ptInterested else: ptNotInterested)
  doAssert p.timeline.changes.len == 12
  for i in 0 ..< MaxPeerHistory: tc.recordPeer("other", $i, 7)
  let current = tc.peerEventsFor(p)
  doAssert current.len == 14 and current[^2] == original[0] and current[^1] == original[1]
  var global = tc.recentPeerEvents()
  doAssert global.len == MaxPeerHistory and global[^1].endpoint == "other"
  global.includeWebHistory(tc.olderWebRtcEvents())
  doAssert global.len == MaxPeerHistory and global[^2] == original[0] and global[^1] == original[1]
  # When a newer channel is already at the bottom, keep that one too.
  tc.appendPeerEvent(PeerRecord(timestamp: 3, transport: "WebRTC", detail: "newer"))
  for i in 1 ..< MaxPeerHistory: tc.recordPeer("other", $i, 7)
  global = tc.recentPeerEvents()
  global.includeWebHistory(tc.olderWebRtcEvents())
  doAssert global.len == MaxPeerHistory and global[^3].detail == "newer"
  doAssert global[^2] == original[0] and global[^1] == original[1]
  for i in 0 ..< 100:
    tc.appendPeerEvent(PeerRecord(timestamp: float(100 + i), transport: "WebRTC", detail: $i))
  doAssert tc.olderWebRtcEvents.len == WebHistoryReserve
  global = tc.recentPeerEvents()
  global.includeWebHistory(tc.olderWebRtcEvents())
  doAssert global == tc.recentPeerEvents()
  tc.releaseTransfers()
  echo "PASS: WebRTC history survives busy swarms without duplicate or unbounded entries"

proc hybridMagnet(): TorrentClient =
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('a', 40) &
    "&xt=urn:btmh:1220" & repeat('b', 64))
  result = newMagnetClient(link, ClientConfig(maxPeers: 4))
  result.state = csDownloading

block boundPolicy:
  let tc = fixture()
  tc.config.route.bindAddress = "127.0.0.1"
  for i in 1..MaxPendingPeers:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 6700, srcTracker)
  let host = "2001:db8::1"
  let key = peerKey(host, 6800)
  tc.disconnectedUntil[host] = epochTime() + 30
  tc.failedPeers[key] = epochTime()
  doAssert not tc.addManualPeer(key)
  doAssert tc.pendingPeers.len == MaxPendingPeers and tc.peerIpBlocked(host)
  doAssert key in tc.failedPeers
  let relay = tc.attach("198.51.100.1", 1)
  relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  tc.processPexPeers(@[(host, 6800'u16)], @[uint8(pexHolepunch)], relay.cachedAddr)
  doAssert key notin tc.pexPeerFlags and not tc.hp.hasRelay(key)
  let wrongFamily = newBufferStream()
  tc.handleIncomingPeer(wrongFamily, "::1", 6701)
  doAssert wrongFamily.closed and tc.halfOpenCount == 0
  tc.config.enableUtp = false
  let disabled = newBufferStream()
  tc.handleIncomingPeer(disabled, "127.0.0.1", 6702, ptUtp)
  doAssert disabled.closed and tc.halfOpenCount == 0
  tc.config.route.bindAddress = "192.0.2.3"
  tc.config.listenPort = 6881
  doAssert not tc.addManualPeer("192.0.2.3:6881")
  tc.releaseTransfers()
  echo "PASS: unsupported manual, PEX and inbound routes preserve slots and cooldowns"

block hybridManual:
  let tc = hybridMagnet()
  let ip = "203.0.113.7"
  let key = peerKey(ip, 6881)
  tc.alternateFailures[key] = epochTime()
  tc.failedPeers[key] = epochTime()
  doAssert tc.addManualPeer(key)
  doAssert key notin tc.failedPeers and key notin tc.alternateFailures
  doAssert tc.pendingPeers.len == 1 and tc.otherPeerRoutes[key].swarm == srAlternate
  let pending = tc.popPendingPeer()
  doAssert pending.source == srcManual and pending.swarm == srPrimary
  let dial = newPeerConn(ip, 6881, tc.swarmHash(pending.swarm), tc.peerId,
                         tc.peerEvents, tc.localExtensions)
  dial.source = pending.source
  tc.setPeer(key, dial)
  inc tc.halfOpenCount
  tc.terminal(dial, "Primary route failed")
  doAssert tc.halfOpenCount == 0 and tc.pendingPeers.len == 1
  doAssert tc.pendingPeerKeys[key] == srAlternate and tc.pendingPeers[0].source == srcManual
  tc.updatePeerPolicy(nil, @[ip])
  doAssert tc.pendingPeers.len == 0 and tc.otherPeerRoutes.len == 0
  doAssert not tc.addManualPeer(key)
  tc.releaseTransfers()
  echo "PASS: manual hybrid hints retain one alternate route through primary failure"

block controlledClosure:
  let tc = fixture()
  let peer = tc.attach("2001:db8::1", 3)
  doAssert tc.disconnectPeer(peer.cachedAddr, 3, ban = true)
  let inbound = newBufferStream()
  tc.handleIncomingPeer(inbound, "2001:db8:0:0::1", 4444)
  doAssert inbound.closed
  doAssert tc.removePeerBan(peer.ip)
  tc.terminal(peer, "Socket closed")
  doAssert tc.recentPeerEvents(1)[0].detail == "Banned by user"
  doAssert peer.cachedAddr notin tc.failedPeers and peer.ip notin tc.failedIps
  doAssert tc.queuePeerIfNeeded(peer.ip, peer.port, srcDht)
  tc.releaseTransfers()
  echo "PASS: removing a ban before terminal delivery does not manufacture a failed dial"

block addressAliases:
  let tc = fixture()
  var listener: TcpListener
  try:
    listener = tcpListen("::1", 0, domain = AF_INET6)
  except CatchableError:
    echo "SKIP: IPv6 loopback unavailable for the per-IP connection cap"
  if listener != nil:
    let local = tc.attach("::1", 1)
    try:
      doAssert not runCps(tc.addPeer("0:0:0:0:0:0:0:1", listener.localPort.uint16, srcManual))
      doAssert tc.peers.len == 1 and tc.halfOpenCount == 0
    finally:
      listener.close()
    local.bytesUploaded = 4
    tc.terminal(local)
  tc.config.route.bindAddress = "2001:db8::1"
  tc.config.listenPort = 6881
  doAssert not tc.queuePeerIfNeeded("2001:0DB8:0:0:0:0:0:1", 6881, srcTracker)
  doAssert tc.queuePeerIfNeeded("2001:0DB8:0:0:0:0:0:2", 6881, srcTracker)
  let queued = tc.popPendingPeer()
  doAssert queued.ip == "2001:db8::2"
  let remote = tc.attach("2001:0DB8:0:0:0:0:0:2", 2)
  tc.terminal(remote)
  # An idle but established connection cools down only this endpoint.
  doAssert queued.key in tc.failedPeers and queued.ip notin tc.failedIps
  doAssert tc.addManualPeer(queued.key)
  doAssert tc.popPendingPeer().key == queued.key and queued.key notin tc.failedPeers
  # A failed handshake still counts against all textual forms of the IP.
  let dial = newPeerConn("2001:0DB8:0:0:0:0:0:2", queued.port,
    tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents, tc.localExtensions)
  tc.setPeer(dial.cachedAddr, dial)
  inc tc.halfOpenCount
  tc.terminal(dial, "Handshake failed")
  doAssert tc.halfOpenCount == 0
  doAssert queued.ip in tc.failedIps and tc.addManualPeer(queued.key)
  doAssert tc.failedIps.len == 0
  tc.releaseTransfers()
  echo "PASS: IPv6 aliases share the same per-IP cap, listener exclusion and retry history"

block relayCooldown:
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let socket = loopbackSocket()
  let port = socket.localPort.uint16
  let relay = tc.attach("::1", 11)
  relay.peerSupportsExtensions = true
  relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  let target = tc.attach("127.0.0.1", 12)
  let key = peerKey(target.ip, port)
  doAssert tc.disconnectPeer(target.cachedAddr, 12)
  tc.terminal(target)
  let invitation = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr, connGeneration: 11,
    extName: UtHolepunchName, hpReceivedAt: epochTime(), extPayload: encodeHolepunchMsg(connectMsg(target.ip, port)))
  runCps(tc.handlePeerEvent(invitation))
  tc.processPexPeers(@[(target.ip, port)], @[uint8(pexHolepunch)], relay.cachedAddr)
  doAssert not tc.hp.hasRelay(key) and key notin tc.pexPeerFlags
  doAssert tc.halfOpenCount == 0 and tc.hp.attempts == 0
  tc.disconnectedUntil[target.ip] = epochTime() - 1
  tc.processPexPeers(@[(target.ip, port)], @[uint8(pexHolepunch)], relay.cachedAddr)
  doAssert tc.hp.hasRelay(key) and key in tc.pexPeerFlags
  tc.updatePeerPolicy(nil, @[target.ip])
  runCps(tc.handlePeerEvent(invitation))
  doAssert not tc.hp.hasRelay(key) and key notin tc.pexPeerFlags
  doAssert tc.halfOpenCount == 0 and tc.hp.attempts == 0
  socket.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  echo "PASS: disconnect and ban exclude PEX and relay invitations across ports"

block trustedManual:
  for trackerFirst in [true, false]:
    let tc = hybridMagnet()
    let ip = "203.0.113.22"
    let key = peerKey(ip, 6881)
    if trackerFirst: doAssert tc.queuePeerIfNeeded(ip, 6881, srcTracker)
    doAssert tc.addManualPeer(key)
    if not trackerFirst: doAssert not tc.queuePeerIfNeeded(ip, 6881, srcTracker)
    tc.isPrivate = true
    tc.applyPrivateProtocolGating()
    doAssert tc.pendingPeers.len == 1 and tc.popPendingPeer().source == srcTracker
    doAssert tc.otherPeerRoutes.len == 0
    tc.releaseTransfers()
  echo "PASS: private metadata retains only independently tracker-confirmed routes"

block trackerProvenance:
  let ip = "203.0.113.23"
  let key = peerKey(ip, 6881)
  for source in [srcDht, srcPex]:
    for swarm in [srPrimary, srAlternate]:
      for manual in [false, true]:
        let tc = hybridMagnet()
        doAssert tc.queuePeerIfNeeded(ip, 6881, source)
        doAssert tc.queuePeerIfNeeded(ip, 6882, source)
        doAssert not tc.queuePeerIfNeeded(ip, 6881, srcTracker, swarm = swarm)
        if manual: doAssert tc.addManualPeer(key)
        tc.isPrivate = true
        tc.applyPrivateProtocolGating()
        doAssert tc.pendingPeerKeys.len == 1 and tc.pendingPeers.len == 1
        let retained = tc.popPendingPeer()
        doAssert retained.key == key and retained.source == srcTracker
        doAssert retained.swarm == swarm and tc.otherPeerRoutes.len == 0
        tc.releaseTransfers()
    let active = hybridMagnet()
    let peer = active.attach(ip, 1)
    peer.source = source
    doAssert not active.queuePeerIfNeeded(ip, 6881, srcTracker)
    doAssert peer.source == source
    active.isPrivate = true
    active.applyPrivateProtocolGating()
    doAssert active.peers.len == 0 and active.pendingPeers.len == 1
    let next = active.popPendingPeer()
    doAssert next.key == key and next.source == srcTracker and next.swarm == srPrimary
    active.releaseTransfers()
    let expired = hybridMagnet()
    doAssert expired.queuePeerIfNeeded(ip, 6881, source)
    doAssert not expired.queuePeerIfNeeded(ip, 6881, srcTracker)
    expired.updatePeerPolicy(nil, @[ip])
    expired.updatePeerPolicy(nil, @[])
    doAssert expired.queuePeerIfNeeded(ip, 6881, source)
    expired.isPrivate = true
    expired.applyPrivateProtocolGating()
    doAssert expired.pendingPeers.len == 0 and expired.pendingPeerKeys.len == 0
    expired.releaseTransfers()
  echo "PASS: tracker evidence follows the exact endpoint and swarm, ending on eviction"

block manualPriority:
  let tc = hybridMagnet()
  for i in 1..MaxPendingPeers:
    doAssert tc.addManualPeer("198.51.100." & $i & ":6881")
  doAssert not tc.queuePeerIfNeeded("203.0.113.1", 6881, srcTracker, swarm = srAlternate)
  doAssert tc.pendingPeerKeys.len == MaxPendingPeers and tc.otherPeerRoutes.len == MaxPendingPeers
  for i in 1..MaxPendingPeers:
    doAssert tc.popPendingPeer().source == srcManual
  tc.releaseTransfers()
  echo "PASS: alternate-swarm discovery respects queued manual requests"

block magnetPolicy:
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('a', 40) &
    "&x.pe=[::ffff:192.0.2.1]:6881&x.pe=[2001:db8::1]:6881&x.pe=203.0.113.2:6881" &
    "&x.pe=198.51.100.1:6881")
  var config = ClientConfig(maxPeers: 4, peerFilter: parsePeerIpFilter("192.0.2.0/24"))
  config.setPeerBans(["2001:db8:0::1"])
  let tc = newMagnetClient(link, config)
  tc.state = csDownloading
  tc.disconnectedUntil["203.0.113.2"] = epochTime() + 30
  doAssert tc.startMagnetPeers().len == 0 and tc.pendingPeers.len == 1
  let allowed = tc.popPendingPeer()
  doAssert allowed.source == srcMagnet and allowed.ip == "198.51.100.1"
  tc.releaseTransfers()
  echo "PASS: numeric magnet hints respect the filter, per-transfer bans and disconnect cooldowns"

block staleHandshake:
  let tc = fixture()
  let relay = tc.attach("::1", 8)
  let dial = newPeerConn("127.0.0.1", 6882, tc.metainfo.info.infoHash, tc.peerId,
                         tc.peerEvents, tc.localExtensions)
  dial.source = srcHolepunch
  dial.transport = ptUtp
  dial.connGeneration = 9
  tc.setPeer(dial.cachedAddr, dial)
  inc tc.halfOpenCount
  tc.beginHolepunch(dial.cachedAddr, relay)
  for pending in [psHandshaking, psDisconnected]:
    dial.state = pending
    runCps(tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: dial.cachedAddr,
      connGeneration: dial.connGeneration)))
    doAssert not dial.wasConnected and relay.relayedConnections == 0
    doAssert tc.hp.successes == 0 and tc.recentPeerEvents().len == 0 and tc.halfOpenCount == 1
  tc.terminal(dial)
  doAssert tc.recentPeerEvents()[0].detail == "Disconnected before handshake"
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0
  tc.releaseTransfers()
  echo "PASS: premature or late connected events cannot convert a failed handshake to credit"

block relayFeedback:
  let tc = fixture()
  let relay = tc.attach("::1", 9)
  relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  let key = peerKey("127.0.0.1", 6882)
  var reply = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr, connGeneration: 9,
    extName: UtHolepunchName,
    extPayload: encodeHolepunchMsg(errorMsg("127.0.0.1", 6882, HpErrNotConnected)))
  tc.hp.recordAttempt(key, relay.cachedAddr, generation = 9, swarm = relay.infoHash)
  reply.hpReceivedAt = epochTime()
  runCps(tc.handlePeerEvent(reply))
  doAssert tc.hp.isExpected(key) and tc.hp.exchange.declines == 0
  relay.peerSupportsExtensions = true
  tc.hp.recordAttempt(key, relay.cachedAddr, generation = 8, swarm = relay.infoHash)
  reply.hpReceivedAt = epochTime()
  runCps(tc.handlePeerEvent(reply))
  doAssert tc.hp.isExpected(key) and tc.recentPeerEvents().len == 0
  tc.hp.recordAttempt(key, relay.cachedAddr, generation = 9, swarm = relay.infoHash)
  reply.hpReceivedAt -= 1
  runCps(tc.handlePeerEvent(reply))
  doAssert tc.hp.isExpected(key) and tc.hp.exchange.declines == 0
  reply.hpReceivedAt = epochTime()
  runCps(tc.handlePeerEvent(reply))
  runCps(tc.handlePeerEvent(reply))
  doAssert not tc.hp.isExpected(key) and tc.recentPeerEvents().len == 1
  doAssert tc.hp.exchange.declines == 1
  doAssert tc.recentPeerEvents()[0].via == relay.cachedAddr
  tc.releaseTransfers()
  echo "PASS: only a live reply from the original relay generation records a decline"

block failedUpgrade:
  let tc = fixture()
  let dial = newPeerConn("203.0.113.1", 6881, tc.metainfo.info.infoHash, tc.peerId,
                         tc.peerEvents, tc.localExtensions)
  dial.connGeneration = 5
  let key = dial.cachedAddr
  tc.setPeer(key, dial)
  inc tc.halfOpenCount
  tc.utpReconnectInProgress.incl(key)
  tc.utpReconnectState[key] = UtpReconnectSnapshot(source: srcManual, swarm: srPrimary)
  runCps(tc.handlePeerEvent(PeerEvent(kind: pekError, peerAddr: key, connGeneration: 4,
    errMsg: "Old socket closed")))
  tc.terminal(dial, "uTP unavailable")
  doAssert key notin tc.utpReconnectInProgress and key notin tc.utpReconnectState
  doAssert tc.recentPeerEvents().len == 1 and tc.recentPeerEvents()[0].detail == "uTP unavailable"
  doAssert tc.recentPeerEvents()[0].generation == 5 and tc.halfOpenCount == 0
  doAssert tc.popPendingPeer().source == srcManual
  tc.releaseTransfers()
  echo "PASS: failed uTP replacement reports its own error and retains the outbound fallback"
