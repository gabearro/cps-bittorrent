## Optional loopback interoperability test. Run through interop_holepunch.py.
include cps/bittorrent/client
include holepunch_fixture
from cps/bittorrent/utp import decodeHeader, StSyn

proc interopClient(meta: TorrentMetainfo, pex = true): TorrentClient =
  # Exercise the normal negotiation policy against the other implementation.
  result = localClient(meta, pex = pex)
  result.config.encryptionMode = defaultConfig().encryptionMode

proc startRendezvous(client: TorrentClient, target: string) =
  # Simulate the direct-dial cooldown. All PEX, BEP 55 and uTP messages
  # themselves must travel over real connections.
  client.removePendingPeer(target)
  client.failedPeers[target] = epochTime()
  client.scheduleHolepunches(epochTime())
  doAssert client.hp.attempts == 1

proc finish(link: ControlPath): CpsVoidFuture {.cps.} =
  await waitAll([link.inbound, link.outbound])
  link.local.close()
  link.upstream.close()

proc targetTest(meta: TorrentMetainfo, target: uint16, receiving: bool = false): CpsFuture[bool] {.cps.} =
  # The relay can exchange metadata and control messages but no pieces.
  let relay = interopClient(meta)
  relay.pieceMgr = nil
  let endpoint = interopClient(meta)
  endpoint.storageMgr = newStorageManager(meta.info, if receiving: "received" else: "source")
  endpoint.storageMgr.openFiles()
  endpoint.restoreVerifiedPieces(endpoint.storageMgr.verifyExistingFiles(meta.info))
  if receiving:
    if endpoint.pieceMgr.verifiedCount != 0: return false
    # Keep the application reader behind libtorrent's sender. The entire
    # receive window can hold only four of the 64 pieces at once.
    endpoint.bandwidthLimiter = newBandwidthLimiter(downloadBps = 512 * 1024, percent = 100)
  else:
    if not endpoint.pieceMgr.isComplete: return false
    endpoint.state = csSeeding

  let entry = tcpListen("::1", 0, domain = AF_INET6)
  let inbox = tcpListen("127.0.0.1", 0)
  relay.config.listenPort = inbox.localPort().uint16
  let manager = endpointManager(entry, inbox, if receiving: 65536 else: DefaultWindowSize)
  let port = manager.port.uint16
  endpoint.config.listenPort = port
  let endpointEvents = endpoint.eventLoop()
  let relayEvents = relay.eventLoop()
  let added = await relay.addPeer("127.0.0.1", target)
  if not added: return false
  while not relay.understandsRelay("127.0.0.1", target): await cpsSleep(2)
  let link = await openControl(endpoint, relay, entry, inbox)
  while not (endpoint.understandsRelay("::1", entry.localPort().uint16) and
             relay.understandsRelay("127.0.0.1", port)): await cpsSleep(2)
  endpoint.utpMgr = manager
  manager.start()
  let accepts = endpoint.utpAcceptLoop()

  # Advertise only to the endpoint. The receiver can learn the endpoint's address
  # only from the relay's CONNECT message. It can vary its ID per connection.
  let requester = relay.findConnectedPeerByEndpoint("127.0.0.1", port)
  let peers: seq[CompactPeer] = @[("127.0.0.1", target)]
  let payload = encodePexMessage(peers, relay.pexBuildFlags(peers), @[])
  if not requester.commands.trySend(extendedMsg(requester.extensions.remoteId(UtPexName), payload)):
    return false
  let key = peerKey("127.0.0.1", target)
  while not endpoint.hp.hasRelay(key): await cpsSleep(2)
  endpoint.startRendezvous(key)
  while endpoint.hp.successes == 0: await cpsSleep(1)
  let direct = endpoint.peers.getOrDefault(key)
  if direct == nil or direct.transport != ptUtp or direct.source != srcHolepunch: return false
  let control = endpoint.peers.getOrDefault(peerKey("::1", entry.localPort().uint16))
  if control == nil or control.transport != ptTcp or control.relayedConnections != 1: return false
  if receiving:
    while not endpoint.pieceMgr.isComplete:
      if endpoint.state != csDownloading or direct.state != psActive: return false
      await cpsSleep(5)
    if direct.bytesDownloaded != meta.info.totalLength: return false
  else:
    while direct.bytesUploaded < meta.info.totalLength: await cpsSleep(5)
    # Wait for the recipient to verify all pieces before closing its stream.
    while not fileExists("verified"): await cpsSleep(5)
  endpoint.stop()
  relay.stop()
  await endpointEvents
  await relayEvents
  endpoint.releaseTransfers()
  relay.releaseTransfers()
  endpoint.releaseNetwork()
  relay.releaseNetwork()
  accepts.cancel()
  entry.close()
  inbox.close()
  await link.finish()
  return manager.connectionCount == 0 and endpoint.hp.successes == 1 and relay.hp.attempts == 0

proc bindPair(): tuple[manager: UtpManager, listener: TcpListener] =
  # libtorrent must see the same port for the TCP peer and the uTP target.
  for attempt in 0 ..< 8:
    let manager = loopbackManager()
    try:
      return (manager, tcpListen("127.0.0.1", manager.port))
    except CatchableError:
      manager.close()
  raise newException(system.IOError, "No shared TCP and UDP port on loopback")

type RelayMode = enum
  viaPex, dhtAssisted, dhtRelayEof, dhtYielded, dhtHandoff, dhtLateInbound,
  dhtShared, dhtRouted, dhtDirect, dhtDeclined

proc discover(client: TorrentClient, port: uint16): CpsVoidFuture {.cps.} =
  # Both routes must be explicitly loopback-only for local DHT answers.
  # The existing IPv6 control path is already established at this point.
  const host = "127.0.0.1"
  client.config.route = NetworkRoute(bindAddress: host).prepareRoute()
  client.dhtEnabled = true
  client.config.enableDht = true
  let service = newDhtService(bindAddress = host, readOnly = true)
  client.dht = service
  let node = loopbackSocket()
  doAssert service.setupDhtSocket()
  service.receiver = service.dhtRecvDrainLoop()
  try:
    let id = generateNodeId()
    doAssert service.dhtAddNode(DhtNode(id: id, ip: host,
      port: node.localPort.uint16, lastSeen: epochTime()))
    let hash = client.metainfo.info.infoHash
    let lookup = client.dhtIterativeGetPeers(hash, allowScrape = false)
    let packet = await node.recvFrom(4096)
    let query = decodeDhtMessage(packet.data)
    doAssert packet.address == host and query.queryType == "get_peers" and query.infoHash == hash
    let reply = encodeGetPeersResponse(query.transactionId, id, "", @[(host, port)])
    doAssert node.trySendToAddr(reply, host, packet.port)
    let count = await lookup
    doAssert count == 1 and client.pendingPeers.len == 1
    doAssert client.pendingPeers[0].source == srcDht and client.pendingPeers[0].port == port
  finally:
    service.dhtCleanup()
    await service.receiver
    service.receiver = nil
    node.close()
  doAssert service.dhtSock.closed and service.dhtPendingQueries.len == 0

proc readReply(relay: PeerConn, target: uint16, declined = false): CpsFuture[PeerEvent] {.cps.} =
  # Hold the real frame at the reader/dispatcher boundary. This preserves
  # the libtorrent wire ID, control generation and original receipt clock.
  let original = relay.events
  let inbox = newAsyncChannel[PeerEvent](32)
  relay.events = inbox
  defer:
    relay.events = original
    while inbox.len > 0:
      doAssert original.trySend(inbox.tryRecv().unsafeGet)
  while true:
    var event = await inbox.recv()
    if event.kind == pekExtMessage and event.extName == UtHolepunchName:
      doAssert event.peerAddr == relay.cachedAddr and event.connGeneration == relay.connGeneration
      let frame = decodeHolepunchMsg(event.extPayload)
      if declined:
        doAssert frame.msgType == HpError and frame.ip == "127.0.0.1" and frame.port == target, $frame
        doAssert frame.errCode in [HpErrNotConnected, HpErrNoSuchPeer], $frame
      else:
        doAssert frame == connectMsg("127.0.0.1", target), $frame
      return event
    await original.send(move(event))

proc dispatch(client: TorrentClient, event: PeerEvent): CpsVoidFuture {.cps.} =
  await lock(client.mtx)
  try:
    await client.handlePeerEvent(event)
  finally:
    unlock(client.mtx)

proc relayPeer(client: TorrentClient): PeerConn =
  if client.peerKeysCached.len != 1: return
  let peer = client.peers[client.peerKeysCached[0]]
  if peer.wasConnected and peer.handledExtHandshake and peer.extensions.supportsExtension(UtHolepunchName):
    doAssert peer.transport == ptTcp and peer.extensions.localId(UtPexName) == 0
    return peer

proc delayedAccept(client: TorrentClient, dial: PeerConn, reply: PeerEvent,
                   mode: RelayMode): CpsVoidFuture {.cps.} =
  # Delay the listener's dispatch until the old dial is completely gone.
  # An unrelated dial must not use that last slot even on another IP.
  let key = dial.cachedAddr
  let stream = await client.utpMgr.utpAccept()
  doAssert peerKey(stream.remoteIp, stream.remotePort.uint16) == key
  while key in client.peers: await cpsSleep(1)
  doAssert dial.yieldedToIncoming and client.halfOpenCount == 0
  if mode == dhtHandoff:
    let other = loopbackSocket()
    let port = other.localPort.uint16
    doAssert client.freePeerSlots == 1 and client.rendezvousSlots.len == 1
    doAssert not client.canAdmitPeer(peerKey("127.0.0.2", port))
    doAssert not client.canAdmitPeer(key) and client.canAdmitPeer(key, incoming = true)
    let started = await client.addPeer("127.0.0.1", port, srcManual)
    other.close()
    doAssert not started
    await client.dispatch(reply)
    doAssert client.hp.exchange.probeConnects == 1
  doAssert key notin client.peers and client.halfOpenCount == 0
  doAssert client.utpMgr.connectionCount == 1
  await lock(client.mtx)
  try:
    client.handleIncomingPeer(stream.AsyncStream, stream.remoteIp, stream.remotePort.uint16, ptUtp)
  finally:
    unlock(client.mtx)

proc finalReply(client: TorrentClient, relay, dial: PeerConn, reply: PeerEvent,
                control: AsyncStream): CpsVoidFuture {.cps.} =
  # Delay the inbox while the reader sees EOF immediately after CONNECT.
  # The target has not received its own invitation yet, so the exact DHT
  # dial is still open when we consume the final frame.
  await lock(client.mtx)
  try:
    control.close()
    while relay.state != psDisconnected: await cpsSleep(1)
    doAssert client.peers[relay.cachedAddr] == relay
    doAssert client.acceptsFinalExtension(relay, UtHolepunchName)
    doAssert dial.dialingUtp and client.hp.needsConfirmation(dial.cachedAddr)
    await client.handlePeerEvent(reply)
  finally:
    unlock(client.mtx)
  while relay.cachedAddr in client.peers: await cpsSleep(1)
  doAssert client.peers[dial.cachedAddr] == dial and dial.dialingUtp
  doAssert client.halfOpenCount == 1 and client.connectedPeerCount == 0

proc routeAfterEof(client: TorrentClient, relay: PeerConn, reply: PeerEvent,
                   control: AsyncStream): CpsVoidFuture {.cps.} =
  # The receiving client reads the routing prefix on a shared listener.
  # A real libtorrent CONNECT and the SYN arrive close together, but EOF
  # and a slow handoff put the listener beyond the future-SYN grace.
  client.utpMgr.start()
  let stream = await client.utpMgr.utpAccept()
  let prefix = await readExactRaw(stream.AsyncStream, 48)
  let key = peerKey(stream.remoteIp, stream.remotePort.uint16)
  doAssert stream.incomingSynAt > 0 and stream.incomingSynAt - reply.hpReceivedAt < IncomingConnectGraceSec
  await lock(client.mtx)
  try:
    control.close()
    while relay.state != psDisconnected: await cpsSleep(1)
    await client.handlePeerEvent(reply)
    doAssert key notin client.peers and client.hp.attempts == 0
  finally:
    unlock(client.mtx)
  while relay.cachedAddr in client.peers: await cpsSleep(1)
  await cpsSleep(int(IncomingConnectGraceSec * 1000) + 100)
  await lock(client.mtx)
  try:
    let restored = newPrefixedStream(stream.AsyncStream, prefix)
    client.handleIncomingPeer(restored.AsyncStream, stream.remoteIp, stream.remotePort.uint16,
                              ptUtp, incomingSynAt = stream.incomingSynAt)
    doAssert client.peers[key].source == srcHolepunch
  finally:
    unlock(client.mtx)

proc dhtRace(a, b: TorrentClient, mode: RelayMode, controlA, controlB: AsyncStream): CpsVoidFuture {.cps.} =
  let aKey = peerKey("127.0.0.1", a.config.listenPort)
  let bKey = peerKey("127.0.0.1", b.config.listenPort)
  let viaA = a.relayPeer()
  let viaB = b.relayPeer()
  let reverse = mode in {dhtAssisted, dhtRelayEof, dhtYielded, dhtHandoff, dhtLateInbound, dhtShared}
  let assisted = reverse or mode == dhtRouted
  let relayGone = mode == dhtRelayEof
  let declined = mode == dhtDeclined
  # The relay saw two empty clients. Only the new uTP connection gets
  # the seed's bitfield and can supply the payload.
  a.storageMgr = newStorageManager(a.metainfo.info, "received")
  b.storageMgr = newStorageManager(b.metainfo.info, "source")
  a.storageMgr.openFiles()
  b.storageMgr.openFiles()
  b.restoreVerifiedPieces(b.storageMgr.verifyExistingFiles(b.metainfo.info))
  doAssert b.pieceMgr.isComplete
  b.state = csSeeding
  await a.discover(b.config.listenPort)
  doAssert not a.hp.hasRelay(bKey) and a.pexPeerFlags.len == 0 and b.pexPeerFlags.len == 0
  if reverse:
    # Give the reverse dial the higher connection ID. The simultaneous
    # open tie break then remains deterministic across timestamp rollover.
    let sink = loopbackSocket()
    let warmup = b.utpMgr.utpConnect("127.0.0.1", sink.localPort())
    warmup.cancel()
    sink.close()
    doAssert b.utpMgr.connectionCount == 0
  let first = viaA.readReply(b.config.listenPort, declined)
  let second = if declined: nil else: viaB.readReply(a.config.listenPort)
  let loop = a.connectLoop()
  defer: loop.cancel()
  if reverse:
    # Discard the direct SYN before allowing the target's uTP receiver
    # to start. Only a genuine reverse dial can then win immediately.
    let syn = await b.utpMgr.udpSock.recvFrom(4096)
    doAssert syn.address == "127.0.0.1" and syn.port == a.utpMgr.port
    doAssert decodeHeader(syn.data).packetType == StSyn
    doAssert a.halfOpenCount == 1 and not a.hasPeerSlot and a.hp.needsConfirmation(bKey)
    b.utpMgr.start()
  let replyA = await first
  let dial = a.peers[bKey]
  doAssert dial.source == srcDht and not dial.inbound and a.hp.attempts == 1
  if mode == dhtDirect:
    while not dial.wasConnected or b.connectedPeerCount < 2: await cpsSleep(1)
    doAssert a.hp.successes == 0 and not a.hp.isExpected(bKey)
  if relayGone:
    await a.finalReply(viaA, dial, replyA, controlA)
  elif mode notin {dhtYielded, dhtHandoff, dhtLateInbound}:
    await a.dispatch(replyA)
  if declined:
    doAssert dial.dialingUtp and not a.hp.isExpected(bKey) and a.hp.lastError.len == 0
    b.utpMgr.start()
  else:
    if mode == dhtAssisted: doAssert dial.matchedConnect and dial.dialingUtp
    let replyB = await second
    if mode == dhtRouted:
      doAssert dial.matchedConnect and dial.dialingUtp
      await b.routeAfterEof(viaB, replyB, controlB)
    elif mode == dhtYielded:
      # The relay is still live. The reverse SYN has won, but the
      # losing dial's pekDisconnected is queued behind our CONNECT.
      await lock(a.mtx)
      try:
        await b.dispatch(replyB)
        while dial.state != psDisconnected: await cpsSleep(1)
        doAssert dial.yieldedToIncoming and a.peers[bKey] == dial
        doAssert viaA.state == psActive and a.hp.needsConfirmation(bKey)
        await a.handlePeerEvent(replyA)
      finally:
        unlock(a.mtx)
    else:
      await b.dispatch(replyB)
    if mode in {dhtRelayEof, dhtYielded, dhtHandoff}:
      await a.delayedAccept(dial, replyA, mode)
  let countA = if relayGone: 1 else: 2
  let countB = if mode == dhtRouted: 1 else: 2
  while a.connectedPeerCount < countA or b.connectedPeerCount < countB: await cpsSleep(1)
  let winner = a.peers[bKey]
  doAssert winner.inbound == reverse and (winner != dial) == reverse
  if mode == dhtLateInbound:
    # A busy dispatcher can process the losing dial's disconnect and
    # its matching inbound handshake before consuming this queued frame.
    doAssert winner.source == srcIncoming and a.hp.needsConfirmation(bKey)
    doAssert viaA.relayedConnections == 0 and a.hp.successes == 0
    await a.dispatch(replyA)
  doAssert winner.source == (if assisted: srcHolepunch else: srcDht), $winner.source
  doAssert winner.introducedBy == (if assisted: viaA.cachedAddr else: "")
  doAssert viaA.relayedConnections == int(assisted and not relayGone)
  doAssert a.hp.successes == int(assisted)
  doAssert a.hp.exchange == HolepunchExchange(requests: 1, probes: 1,
    connects: int(assisted), probeConnects: int(assisted), probeSuccesses: int(assisted),
    declines: int(declined), probeDeclines: int(declined),
    directWins: int(not assisted)), $a.hp.exchange
  doAssert a.dhtDials == DhtPeerDials(attempts: 1, handshakes: 1), $a.dhtDials
  doAssert b.hp.exchange.invitations == int(not declined) and b.hp.successes == int(not declined)
  doAssert viaB.relayedConnections == int(not declined and mode != dhtRouted)
  if not declined:
    doAssert b.peers[aKey].source == srcHolepunch and b.peers[aKey].introducedBy == viaB.cachedAddr
  while not a.pieceMgr.isComplete:
    doAssert winner.state == psActive and a.state == csDownloading
    await cpsSleep(2)
  doAssert a.peers[bKey] == winner and winner.bytesDownloaded == a.metainfo.info.totalLength
  for client in [a, b]:
    doAssert client.pexPeersReceived == 0
    doAssert client.halfOpenCount == 0 and client.rendezvousSlots.len == 0
    doAssert client.peers.len == (if client == a: countA else: countB)
    doAssert client.utpMgr.connectionCount == 1
  doAssert not a.hp.hasRelay(bKey) and not a.hp.isExpected(bKey) and not a.hp.isInFlight(bKey)
  doAssert not b.hp.hasRelay(aKey) and not b.hp.isExpected(aKey) and not b.hp.isInFlight(aKey)

proc relayTest(meta: TorrentMetainfo, mode = viaPex): CpsFuture[bool] {.cps.} =
  # libtorrent dials both TCP ports and introduces two CPS peers. The
  # IPv6 loopback hops keep the ordinary per-IP connection limit in force.
  let a = interopClient(meta, mode == viaPex)
  let b = interopClient(meta, mode == viaPex)
  a.config.maxPeers = 2
  b.config.maxPeers = 2
  let inboxA = tcpListen("::1", 0, domain = AF_INET6)
  let inboxB = tcpListen("::1", 0, domain = AF_INET6)
  let first = bindPair()
  let second = bindPair()
  a.config.listenPort = first.manager.port.uint16
  b.config.listenPort = second.manager.port.uint16
  let aKey = peerKey("127.0.0.1", a.config.listenPort)
  let eventsA = a.eventLoop()
  let eventsB = b.eventLoop()
  let acceptingA = bridgeControl(a, first.listener.accept(), inboxA, "::1")
  let acceptingB = bridgeControl(b, second.listener.accept(), inboxB, "::1")
  writeFile("ports.tmp", $a.config.listenPort & " " & $b.config.listenPort)
  moveFile("ports.tmp", "ports")
  let linkA = await acceptingA
  let linkB = await acceptingB
  if mode != viaPex:
    while not fileExists("negotiated") or a.relayPeer() == nil or b.relayPeer() == nil: await cpsSleep(2)
  a.utpMgr = first.manager
  # For the decline case only, the DHT knows a new UDP port that the
  # libtorrent relay has never seen in either TCP handshake.
  let target = if mode == dhtDeclined: loopbackManager() else: second.manager
  if mode == dhtDeclined: second.manager.close()
  b.utpMgr = target
  a.utpMgr.sharedListener = mode == dhtShared
  b.utpMgr.sharedListener = mode == dhtRouted
  b.config.listenPort = target.port.uint16
  let bKey = peerKey("127.0.0.1", b.config.listenPort)
  a.utpMgr.start()
  if mode in {viaPex, dhtDirect}: b.utpMgr.start()
  let acceptA = if mode in {dhtRelayEof, dhtYielded, dhtHandoff}: nil else: a.utpAcceptLoop()
  let acceptB = if mode == dhtRouted: nil else: b.utpAcceptLoop()
  if mode == viaPex:
    while not a.hp.hasRelay(bKey): await cpsSleep(10)
    a.startRendezvous(bKey)
    while a.hp.successes == 0 or b.hp.successes == 0: await cpsSleep(2)
  else:
    await dhtRace(a, b, mode, linkA.upstream, linkB.upstream)
  let ok = a.peers[bKey].remotePeerId == b.peerId and b.peers[aKey].remotePeerId == a.peerId and
    a.peers[bKey].transport == ptUtp and b.peers[aKey].transport == ptUtp and
    a.hp.attempts == 1 and b.hp.attempts == int(mode != dhtDeclined)
  writeFile("finished", "") # Release the libtorrent side of both TCP forwarders.
  a.stop()
  b.stop()
  await eventsA
  await eventsB
  a.releaseTransfers()
  b.releaseTransfers()
  a.releaseNetwork()
  b.releaseNetwork()
  if acceptA != nil: acceptA.cancel()
  if acceptB != nil: acceptB.cancel()
  first.listener.close()
  second.listener.close()
  inboxA.close()
  inboxB.close()
  await linkA.finish()
  await linkB.finish()
  return ok and first.manager.connectionCount == 0 and target.connectionCount == 0

discard getEventLoop()
let meta = parseTorrentFile("local.torrent")
case paramStr(1)
of "target": doAssert runCps(withTimeout(targetTest(meta, parseInt(paramStr(2)).uint16), 20_000))
of "sender": doAssert runCps(withTimeout(targetTest(meta, parseInt(paramStr(2)).uint16, receiving = true), 20_000))
of "relay": doAssert runCps(withTimeout(relayTest(meta), 20_000))
of "dht-assisted": doAssert runCps(withTimeout(relayTest(meta, dhtAssisted), 20_000))
of "dht-relay-eof": doAssert runCps(withTimeout(relayTest(meta, dhtRelayEof), 20_000))
of "dht-yielded": doAssert runCps(withTimeout(relayTest(meta, dhtYielded), 20_000))
of "dht-handoff": doAssert runCps(withTimeout(relayTest(meta, dhtHandoff), 20_000))
of "dht-late-inbound": doAssert runCps(withTimeout(relayTest(meta, dhtLateInbound), 20_000))
of "dht-shared": doAssert runCps(withTimeout(relayTest(meta, dhtShared), 20_000))
of "dht-routed": doAssert runCps(withTimeout(relayTest(meta, dhtRouted), 20_000))
of "dht-direct": doAssert runCps(withTimeout(relayTest(meta, dhtDirect), 20_000))
of "dht-declined": doAssert runCps(withTimeout(relayTest(meta, dhtDeclined), 20_000))
else: quit("Run interop_holepunch.py to create the test fixtures", 1)
