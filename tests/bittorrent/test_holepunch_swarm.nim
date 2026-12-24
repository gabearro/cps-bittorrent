## Real loopback handshakes. The two routes belong to the same hybrid
## torrent, but an introduction or an upgrade must follow one exact route.
include cps/bittorrent/client
include holepunch_fixture

proc hybrid(): TorrentClient =
  var info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 16384, metaVersion: 2,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  info.infoHash[0] = 1
  info.infoHashV1 = info.infoHash
  info.infoHashV2[0] = 2
  localClient(TorrentMetainfo(info: info))

proc control(tc: TorrentClient, port: uint16, swarm = srPrimary, ip = "::1"): PeerConn =
  result = newPeerConn(ip, port, tc.swarmHash(swarm), tc.peerId,
    tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  inc tc.nextConnGeneration
  result.connGeneration = tc.nextConnGeneration
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc invitation(tc: TorrentClient, relay: PeerConn, port: uint16): CpsVoidFuture =
  tc.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
    connGeneration: relay.connGeneration, extName: UtHolepunchName, hpReceivedAt: epochTime(),
    extPayload: encodeHolepunchMsg(connectMsg("127.0.0.1", port))))

proc request(tc: TorrentClient, relay: PeerConn, key: string) =
  tc.hp.recordRelay(key, relay.cachedAddr)
  tc.scheduleHolepunches(epochTime())
  doAssert tc.hp.expectedFrom(key, (relay.cachedAddr, relay.connGeneration))
  doAssert relay.commands.recv().read().extId == 17

type Arrival = enum beforeHandshake, afterHandshake, beforeConnect, replacedDial

proc incoming(order: Arrival, swarm: SwarmRoute): CpsFuture[bool] {.cps.} =
  let tc = hybrid()
  let relay = tc.control(5060)
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  if order == beforeConnect: tc.request(relay, key)
  tc.utpMgr.start()
  remote.start()
  let dial = await remote.utpConnect("127.0.0.1", tc.utpMgr.port, 1000)
  let stream = await tc.utpMgr.utpAccept()
  tc.handleIncomingPeer(stream.AsyncStream, stream.remoteIp, port, ptUtp)
  let peer = tc.peers[key]
  if order == beforeHandshake: await tc.invitation(relay, port)
  let identity = generatePeerId()
  let originalStart = epochTime() - 300
  if order == replacedDial:
    # Model a replacement winning the slot while a TCP-to-uTP snapshot
    # is outstanding. The same peer ID can participate in both swarms.
    tc.utpReconnectState[key] = UtpReconnectSnapshot(remotePeerId: identity,
      source: srcTracker, connectedAt: originalStart, bytesDownloaded: 100, swarm: srPrimary)
    tc.utpReconnectInProgress.incl(key)
  # V1 can negotiate up to V2 in its response. A peer requesting V2 at
  # the outset did not arrive on the swarm named by the V1 relay.
  await dial.write(encodeHandshake(tc.swarmHash(swarm), identity, upgradeV2 = swarm == srPrimary))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert peer.remotePeerId == identity and peer.usingV2 and peer.wasConnected
  if order == replacedDial:
    doAssert peer.source == srcIncoming and peer.transportStartedAt > originalStart
    doAssert (peer.connectedAt == originalStart) == (swarm == srPrimary)
    doAssert peer.bytesDownloaded == (if swarm == srPrimary: 100 else: 0)
  if order != beforeHandshake: await tc.invitation(relay, port)
  await tc.invitation(relay, port)
  let expected = int(swarm == srPrimary)
  doAssert tc.hp.successes == expected, $order & " " & $swarm & " successes=" & $tc.hp.successes
  doAssert relay.relayedConnections == expected
  doAssert peer.source == (if expected > 0: srcHolepunch else: srcIncoming)
  doAssert peer.introducedBy == (if expected > 0: relay.cachedAddr else: "")
  var reports = 0
  for record in tc.recentPeerEvents():
    if record.detail == "Holepunch connected": inc reports
  doAssert reports == expected
  doAssert not tc.hp.isExpected(key) and not tc.hp.isInFlight(key)
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 2
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkRelay() =
  let tc = hybrid()
  let requester = tc.control(5040)
  let wrong = tc.control(5041, srAlternate)
  tc.relayRendezvous(requester, rendezvousMsg(wrong.ip, wrong.port))
  doAssert wrong.commands.len == 0 and requester.commands.len == 1
  let rejection = decodeHolepunchMsg(requester.commands.recv().read().extPayload)
  doAssert rejection == errorMsg(wrong.ip, wrong.port, HpErrNotConnected)
  let target = tc.control(5042)
  tc.relayRendezvous(requester, rendezvousMsg(target.ip, target.port))
  doAssert target.commands.len == 1 and requester.commands.len == 1
  tc.releaseTransfers()

proc competingIntroductions(swarm, first: SwarmRoute, beforeRouting: bool): CpsFuture[bool] {.cps.} =
  # A shared UDP endpoint can announce both hashes of a hybrid. Never
  # choose its introduction solely by which relay the inbox drains first.
  let tc = hybrid()
  let primary = tc.control(5070)
  let alternate = tc.control(5071, srAlternate)
  let firstRelay = if first == srPrimary: primary else: alternate
  let otherRelay = if first == srPrimary: alternate else: primary
  let right = if swarm == srPrimary: primary else: alternate
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  tc.config.maxPeers = 2
  tc.utpMgr.start()
  remote.start()
  let dial = await remote.utpConnect("127.0.0.1", tc.utpMgr.port, 1000)
  let stream = await tc.utpMgr.utpAccept()
  if beforeRouting:
    await tc.invitation(firstRelay, port)
    await tc.invitation(otherRelay, port)
    doAssert key notin tc.peers
  tc.config.maxPeers = 3
  tc.handleIncomingPeer(stream.AsyncStream, stream.remoteIp, port, ptUtp)
  if not beforeRouting:
    await tc.invitation(firstRelay, port)
    await tc.invitation(otherRelay, port)
  let peer = tc.peers[key]
  doAssert peer.pendingIntroductions.len == 2 and tc.hp.successes == 0
  # Expiring the scheduler's endpoint record must not erase the route
  # already pinned to this socket. Nor should a duplicate count twice.
  tc.hp.removeTarget(key)
  await dial.write(encodeHandshake(tc.swarmHash(swarm), generatePeerId(), upgradeV2 = true))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  await tc.invitation(otherRelay, port)
  await tc.invitation(firstRelay, port)
  doAssert peer.introducedBy == right.cachedAddr and peer.source == srcHolepunch
  doAssert peer.pendingIntroductions.len == 0 and tc.hp.successes == 1 and tc.hp.attempts == 1
  doAssert primary.relayedConnections == int(swarm == srPrimary)
  doAssert alternate.relayedConnections == int(swarm == srAlternate)
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 3
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc reconnect(selfReply: bool): CpsFuture[bool] {.cps.} =
  let tc = hybrid()
  let relay = tc.control(5051)
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let port = remote.port.uint16
  let previous = tc.control(port, ip = "127.0.0.1")
  previous.source = srcManual
  previous.remotePeerId = generatePeerId()
  previous.connectedAt = epochTime() - 300
  previous.bytesDownloaded = 5000
  let key = previous.cachedAddr
  await tc.tryUtpReconnect(key)
  let accepted = await remote.utpAccept()
  let peer = tc.peers[key]
  doAssert not peer.inbound and peer.source == srcManual
  # A separate tracker confirmation wins over the older manual hint.
  # A relay we never asked cannot claim the independent upgrade.
  peer.source = srcTracker
  await tc.invitation(relay, port)
  doAssert not peer.matchedConnect and not tc.hp.isInFlight(key)
  let id = if selfReply: tc.peerId else: previous.remotePeerId
  await accepted.write(encodeHandshake(tc.swarmHash(srAlternate), id))
  let handshake = await tc.peerEvents.recv()
  doAssert handshake.kind == pekHandshake
  await tc.handlePeerEvent(handshake)
  if selfReply:
    doAssert key notin tc.peers and tc.halfOpenCount == 0
  else:
    let active = await tc.peerEvents.recv()
    doAssert active.kind == pekConnected
    await tc.handlePeerEvent(active)
    await tc.invitation(relay, port)
    doAssert peer.source == srcTracker and peer.transport == ptUtp
    doAssert peer.connectedAt == previous.connectedAt and peer.transportStartedAt > peer.connectedAt
    doAssert peer.bytesDownloaded == previous.bytesDownloaded
  doAssert key notin tc.utpReconnectState and key notin tc.utpReconnectInProgress
  doAssert tc.hp.successes == 0 and tc.hp.attempts == 0 and relay.relayedConnections == 0
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc concurrentDial(requested: SwarmRoute): CpsFuture[bool] {.cps.} =
  let tc = hybrid()
  let relay = tc.control(5052)
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  tc.request(relay, key)
  tc.utpMgr.start()
  remote.start()
  let started = await tc.addPeer("127.0.0.1", port, srcTracker, swarm = requested)
  doAssert started
  let accepted = await remote.utpAccept()
  let peer = tc.peers[key]
  while peer.state == psConnecting: await cpsSleep(1)
  await tc.invitation(relay, port)
  doAssert peer.source == srcTracker and peer.matchedConnect == (requested == srPrimary)
  await accepted.write(encodeHandshake(tc.swarmHash(srAlternate), generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  let success = int(requested == srPrimary)
  doAssert peer.usingV2 and not peer.matchedConnect and not peer.duringRendezvous
  doAssert peer.source == (if success > 0: srcHolepunch else: srcTracker)
  doAssert tc.hp.attempts == 1 and tc.hp.successes == success and relay.relayedConnections == success
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

when defined(testHolepunchMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
else:
  discard getEventLoop()
checkRelay()
echo "PASS: relay keeps rendezvous inside the requester's swarm"
for order in Arrival:
  for swarm in [srAlternate, srPrimary]:
    doAssert runCps(withTimeout(incoming(order, swarm), 3000))
echo "PASS: only the requested hybrid swarm earns credit before, during or after the uTP handshake"
for beforeRouting in [false, true]:
  for first in SwarmRoute:
    for swarm in SwarmRoute:
      doAssert runCps(withTimeout(competingIntroductions(swarm, first, beforeRouting), 3000))
echo "PASS: the wire handshake picks one winning introduction independent of relay or listener order"
for selfReply in [false, true]:
  doAssert runCps(withTimeout(reconnect(selfReply), 3000))
echo "PASS: independent upgrades retain fresh tracker confirmation and retire stale snapshots"
for requested in [srPrimary, srAlternate]:
  doAssert runCps(withTimeout(concurrentDial(requested), 3000))
echo "PASS: concurrent tracker dials require the exact introduced swarm and leave rendezvous state"
when defined(testHolepunchMt):
  shutdownMtRuntime(loop)
