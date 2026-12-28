## Exercise BEP 55 through the real client scheduler and event handlers.
## Cover both queued and on-wire relay control. All sockets stay on loopback.
include cps/bittorrent/client
include holepunch_fixture
from cps/bittorrent/utp import UtpHeaderSize, decodeHeader, StSyn, StData,
  newUtpSocket, processIncoming, makeResetPacket, makeDataPacket

proc fixture(private = false, holepunch = true, utp = true, pex = true): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20), isPrivate: private)
  localClient(TorrentMetainfo(info: info), holepunch, utp, pex)

proc addControl(client: TorrentClient, ip: string, port: uint16,
                id: int = 17): PeerConn =
  result = newPeerConn(ip, port, client.metainfo.info.infoHash, client.peerId,
    client.peerEvents, client.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.transport = ptUtp
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi" & $id & "eee")
  client.setPeer(peerKey(ip, port), result)
  inc client.connectedPeerCount

proc deliver(client: TorrentClient, peer: PeerConn, msg: HolepunchMsg): CpsVoidFuture =
  client.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: peer.cachedAddr,
    connGeneration: peer.connGeneration, hpLocalId: peer.extensions.localId(UtHolepunchName),
    extName: UtHolepunchName, hpReceivedAt: epochTime(), extPayload: encodeHolepunchMsg(msg)))

proc take(peer: PeerConn): HolepunchMsg =
  doAssert peer.commands.len > 0
  let wire = encodeMessage(peer.commands.recv().read())
  let msg = decodeMessage(wire[4 .. ^1])
  doAssert msg.id == msgExtended and msg.extId == peer.extensions.remoteId(UtHolepunchName)
  decodeHolepunchMsg(msg.extPayload)

proc checkExtensionRegistration() =
  # Keep the synchronous loop separate. CPS 1.1.1 can bind its iterator
  # to the next suspending loop's (still empty) continuation field.
  let noPex = fixture(pex = false)
  let magnet = newMagnetClient(default(array[20, byte]), @[], config = noPex.config)
  for client in [noPex, magnet]:
    doAssert client.localExtensions.localId(UtPexName) == 0
    for extension in [UtHolepunchName, UtMetadataName, ExtUploadOnly, ExtLtDontHave]:
      doAssert client.localExtensions.localId(extension) != 0
      doAssert client.localExtensions.localId(extension) == noPex.localExtensions.localId(extension)

proc protocol(): CpsFuture[bool] {.cps.} =
  for client in [fixture(private = true), fixture(holepunch = false), fixture(utp = false)]:
    doAssert client.localExtensions.localId(UtHolepunchName) == 0
    doAssert (client.localExtensions.localId(UtPexName) == 0) == client.isPrivate
    let requester = client.addControl("127.0.0.1", 4401)
    let target = client.addControl("127.0.0.1", 4402)
    await client.deliver(requester, rendezvousMsg(target.ip, target.port))
    doAssert target.commands.len == 0 and requester.commands.len == 0
    client.releaseTransfers()

  let tc = fixture()
  let sender = tc.addControl("127.0.0.1", 4501, 21)
  let unsupported = tc.addControl("127.0.0.1", 4502, 0)
  let target = tc.addControl("127.0.0.1", 4503, 52)
  await tc.deliver(unsupported, rendezvousMsg(target.ip, target.port))
  doAssert target.commands.len == 0
  await tc.deliver(sender, rendezvousMsg(sender.ip, sender.port))
  doAssert sender.take() == errorMsg(sender.ip, sender.port, HpErrNoSelf)
  await tc.deliver(sender, rendezvousMsg(unsupported.ip, unsupported.port))
  doAssert sender.take() == errorMsg(unsupported.ip, unsupported.port, HpErrNoSupport)
  await tc.deliver(sender, rendezvousMsg("127.0.0.1", 4599))
  doAssert sender.take() == errorMsg("127.0.0.1", 4599, HpErrNotConnected)
  await tc.deliver(sender, rendezvousMsg("::", 0))
  doAssert sender.take() == errorMsg("::", 0, HpErrNoSuchPeer)
  let unknown = tc.addControl("incoming", 0)
  await tc.deliver(unknown, rendezvousMsg(target.ip, target.port))
  doAssert unknown.take() == errorMsg(target.ip, target.port, HpErrNoSuchPeer)
  doAssert target.commands.len == 0

  sender.transport = ptTcp
  sender.remoteListenPort = 4555
  target.remoteListenPort = 4556
  await tc.deliver(sender, rendezvousMsg(target.ip, target.port))
  doAssert target.take() == connectMsg(sender.ip, sender.remoteListenPort)
  doAssert sender.take() == connectMsg(target.ip, target.port)
  let flags = tc.pexBuildFlags(@[(sender.ip, sender.remoteListenPort)])
  doAssert (flags[0] and uint8(pexHolepunch)) != 0
  await tc.deliver(sender, connectMsg(target.ip, target.port))
  doAssert target.source != srcHolepunch and tc.hp.successes == 0
  await tc.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: sender.cachedAddr,
    extName: UtHolepunchName, extPayload: "bad"))
  doAssert tc.hp.lastError.len > 0
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  doAssert tc.localExtensions.localId(UtHolepunchName) == 0
  doAssert target.extensions.localId(UtHolepunchName) == 0
  tc.releaseTransfers()
  return true

proc update(tc: TorrentClient, peer: PeerConn, payload: string): CpsVoidFuture =
  peer.extensions.decodeExtHandshake(payload)
  tc.handlePeerEvent(PeerEvent(kind: pekExtHandshake, peerAddr: peer.cachedAddr,
    extRegistry: peer.extensions))

proc openInbound(tc: TorrentClient, remote: UtpManager): CpsFuture[AsyncStream] {.cps.} =
  let dial = await utpConnect(remote, "127.0.0.1", tc.utpMgr.port, 1000)
  let stream = await tc.utpMgr.utpAccept()
  tc.handleIncomingPeer(stream.AsyncStream, "::ffff:" & stream.remoteIp,
                        stream.remotePort.uint16, ptUtp)
  return dial.AsyncStream

proc fallbackEndpoint(): tuple[silent: UdpSocket, listener: TcpListener] =
  # Reserve both protocols at one loopback endpoint. Only TCP answers.
  for attempt in 0 ..< 8:
    let silent = loopbackSocket()
    try: return (silent, tcpListen("127.0.0.1", silent.localPort()))
    except AsyncIoError: silent.close()
  raise newException(system.IOError, "No loopback port available for both protocols")

proc checkStartupTransport(tcpAnswers: bool): CpsFuture[bool] {.cps.} =
  # Match one swarm slot to two staggered transport attempts. A TCP
  # refusal must not forfeit a still viable uTP response.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  tc.utpMgr.start()
  tc.config.maxPeers = 1
  let endpoint = fallbackEndpoint()
  let port = endpoint.silent.localPort()
  if not tcpAnswers: endpoint.listener.close()
  let started = await tc.addPeer("127.0.0.1", port.uint16, srcTracker)
  let p = tc.peers[peerKey("127.0.0.1", port.uint16)]
  doAssert started and p.startupRace and tc.halfOpenCount == 1 and not tc.hasPeerSlot
  let syn = await endpoint.silent.recvFrom(1500)
  doAssert decodeHeader(syn.data).packetType == StSyn
  var stream: AsyncStream
  if tcpAnswers:
    let accepted = await withTimeout(endpoint.listener.accept(), 1500)
    stream = accepted.AsyncStream
    await stream.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  else:
    await cpsSleep(StartupUtpLeadMs + 100)
    doAssert p.dialingUtp and tc.halfOpenCount == 1
    let remote = newUtpSocket(0)
    let state = remote.processIncoming(syn.data).response
    await endpoint.silent.sendToAddr(state, "127.0.0.1", tc.utpMgr.port)
    let greeting = await endpoint.silent.recvFrom(1500)
    doAssert decodeHeader(greeting.data).packetType == StData
    discard remote.processIncoming(greeting.data)
    let response = remote.makeDataPacket(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
    await endpoint.silent.sendToAddr(response, "127.0.0.1", tc.utpMgr.port)
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert not p.dialingUtp and tc.nextConnGeneration == 1 and tc.connectedPeerCount == 1
  doAssert tc.halfOpenCount == 0 and p.transport == (if tcpAnswers: ptTcp else: ptUtp)
  doAssert p.source == srcTracker and tc.hp.successes == 0
  if tcpAnswers:
    while tc.utpMgr.connectionCount > 0: await cpsSleep(1)
    stream.close()
    endpoint.listener.close()
  endpoint.silent.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  return true

proc checkUpgradeFallback(): CpsFuture[bool] {.cps.} =
  # A working TCP endpoint may accept a uTP SYN but fail the BitTorrent
  # handshake. Retrying the same UDP route cannot restore this connection.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let endpoint = fallbackEndpoint()
  let remote = loopbackManager()
  remote.udpSock.close()
  remote.udpSock = endpoint.silent
  remote.port = endpoint.silent.localPort()
  tc.utpMgr.start()
  remote.start()
  let old = tc.addControl("127.0.0.1", remote.port.uint16, 0)
  old.transport = ptTcp
  old.source = srcManual
  old.pexFlags = uint8(pexUtp)
  let key = old.cachedAddr
  await tc.tryUtpReconnect(key)
  let udp = await remote.utpAccept()
  var different = tc.metainfo.info.infoHash
  different[0] = different[0] xor 1
  await udp.AsyncStream.write(encodeHandshake(different, generatePeerId()))
  let failure = await tc.peerEvents.recv()
  let departed = await tc.peerEvents.recv()
  doAssert failure.kind == pekError and departed.kind == pekDisconnected
  await tc.handlePeerEvent(failure)
  await tc.handlePeerEvent(departed)
  doAssert tc.pendingPeers.len == 1 and tc.halfOpenCount == 0
  doAssert "info hash mismatch" in tc.recentPeerEvents(1)[0].detail
  let connector = tc.connectLoop()
  let accepted = await endpoint.listener.accept()
  await accepted.AsyncStream.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  let restored = tc.peers[key]
  doAssert restored.wasConnected and restored.transport == ptTcp and restored.source == srcManual
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 1
  doAssert tc.hp.successes == 0 and tc.recentPeerEvents().len == 1
  tc.stop()
  await connector
  accepted.AsyncStream.close()
  endpoint.listener.close()
  udp.AsyncStream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkJoinedFallback(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let relay = tc.addControl("::1", 4701)
  let other = tc.addControl("::1", 4702)
  let remote = fallbackEndpoint()
  let endpoint = connectMsg("127.0.0.1", remote.silent.localPort().uint16)
  let key = peerKey(endpoint.ip, endpoint.port)
  tc.utpMgr.start()
  tc.hp.recordAttempt(key, relay.cachedAddr)
  let started = await tc.addPeer(endpoint.ip, endpoint.port, srcTracker, utpConnectTimeoutMs = 300)
  doAssert started
  let peer = tc.peers[key]
  while not peer.dialingUtp: await cpsSleep(1)
  await tc.deliver(other, endpoint)
  doAssert peer.duringRendezvous and not peer.matchedConnect and not tc.hp.isInFlight(key)
  doAssert not peer.startupRace
  await tc.deliver(relay, endpoint)
  doAssert peer.matchedConnect and tc.hp.isInFlight(key)
  let accepted = await remote.listener.accept()
  let identity = generatePeerId()
  await accepted.AsyncStream.write(encodeHandshake(tc.metainfo.info.infoHash, identity))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert peer.wasConnected and peer.remotePeerId == identity and peer.transport == ptTcp
  doAssert relay.relayedConnections == 0
  doAssert peer.source == srcTracker and not peer.matchedConnect
  doAssert not tc.hp.isInFlight(key) and not tc.hp.isExpected(key)
  # Neither a delayed CONNECT nor a duplicate inbound may relabel the TCP winner.
  await tc.deliver(relay, endpoint)
  let duplicate = newBufferStream()
  tc.handleIncomingPeer(duplicate, endpoint.ip, endpoint.port, ptUtp)
  doAssert duplicate.closed and tc.peers[key] == peer and peer.source == srcTracker
  doAssert tc.hp.attempts == 1 and tc.hp.successes == 0
  accepted.AsyncStream.close()
  remote.listener.close()
  remote.silent.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  return true

proc checkDhtRace(assisted: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture(pex = false)
  tc.dhtEnabled = true
  tc.config.maxPeers = 2
  tc.utpMgr = loopbackManager()
  let relay = tc.addControl("::1", 4704)
  let remote = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  let started = await tc.addPeer("127.0.0.1", port, srcDht)
  doAssert started and tc.halfOpenCount == 1 and not tc.hasPeerSlot
  doAssert tc.rendezvousSlots.len == 0 and not tc.hp.hasRelay(key)
  doAssert relay.take() == rendezvousMsg("127.0.0.1", port)
  doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: 1)
  let peer = tc.peers[key]
  let accepted = await remote.utpAccept()
  # A late refusal from a previous request to the same relay can be
  # sitting in the inbox when the next race begins.
  await tc.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
    extName: UtHolepunchName, hpReceivedAt: epochTime() - 10,
    extPayload: encodeHolepunchMsg(errorMsg(peer.ip, port, HpErrNotConnected))))
  doAssert tc.hp.isExpected(key) and tc.hp.exchange.declines == 0
  if assisted:
    await tc.deliver(relay, connectMsg("127.0.0.1", port))
    doAssert peer.matchedConnect
  else:
    await tc.deliver(relay, errorMsg("127.0.0.1", port, HpErrNotConnected))
    doAssert not tc.hp.isExpected(key)
  await accepted.AsyncStream.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert tc.peers[key] == peer and tc.connectedPeerCount == 2 and tc.halfOpenCount == 0
  doAssert peer.source == (if assisted: srcHolepunch else: srcDht)
  doAssert tc.dhtDials.attempts == 1 and tc.dhtDials.handshakes == 1
  doAssert tc.hp.attempts == 1 and tc.hp.successes == int(assisted)
  doAssert relay.relayedConnections == int(assisted)
  doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: 1,
    connects: int(assisted), probeConnects: int(assisted), probeSuccesses: int(assisted),
    declines: int(not assisted), probeDeclines: int(not assisted), directWins: int(not assisted))
  doAssert tc.hp.lastError.len == 0
  accepted.AsyncStream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkOrdinaryOutbound(selfReply: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let relay = tc.addControl("::1", 4703)
  let remote = loopbackManager()
  let endpoint = connectMsg("127.0.0.1", remote.port.uint16)
  let key = peerKey(endpoint.ip, endpoint.port)
  tc.hp.recordAttempt(key, relay.cachedAddr)
  tc.utpMgr.start()
  remote.start()
  let started = await tc.addPeer(endpoint.ip, endpoint.port, srcPex)
  doAssert started
  let peer = tc.peers[key]
  let accepted = await remote.utpAccept()
  if selfReply:
    # CONNECT reached a genuine uTP dial. The handshake must still reject self.
    await tc.deliver(relay, endpoint)
    doAssert peer.matchedConnect
  let identity = if selfReply: tc.peerId else: generatePeerId()
  await accepted.AsyncStream.write(encodeHandshake(tc.metainfo.info.infoHash, identity))
  let handshake = await tc.peerEvents.recv()
  doAssert handshake.kind == pekHandshake
  await tc.handlePeerEvent(handshake)
  if selfReply:
    doAssert key notin tc.peers and tc.halfOpenCount == 0
  else:
    let active = await tc.peerEvents.recv()
    doAssert active.kind == pekConnected
    await tc.handlePeerEvent(active)
    # A direct connection beat CONNECT. A late invitation cannot take credit.
    await tc.deliver(relay, endpoint)
    doAssert peer.wasConnected and peer.transport == ptUtp and peer.source == srcPex
  doAssert tc.hp.attempts == 1 and tc.hp.successes == 0
  doAssert not tc.hp.isExpected(key) and not tc.hp.isInFlight(key)
  accepted.AsyncStream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkLateConnect(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let relay = tc.addControl("::1", 4601)
  let target = tc.addControl("127.0.0.1", 4602)
  let invitation = connectMsg(target.ip, target.port)
  tc.config.maxPeers = 2
  # A reconnect can inherit the original discovery source after dialing out.
  target.source = srcIncoming
  await tc.deliver(relay, invitation)
  target.inbound = true
  target.transport = ptTcp
  await tc.deliver(relay, invitation)
  target.transport = ptUtp
  target.remoteListenPort = 4603
  await tc.deliver(relay, connectMsg(target.ip, target.remoteListenPort))
  await tc.deliver(target, invitation)
  tc.config.enableHolepunch = false
  await tc.deliver(relay, invitation)
  tc.config.enableHolepunch = true
  tc.isPrivate = true
  await tc.deliver(relay, invitation)
  tc.isPrivate = false
  target.connectedAt -= DefaultExpectedSec + 1
  await tc.deliver(relay, invitation)
  doAssert target.source == srcIncoming and tc.hp.attempts == 0 and tc.hp.successes == 0

  tc.config.maxPeers = 3
  tc.utpMgr.start()
  remote.start()
  let endpoint = connectMsg("127.0.0.1", remote.port.uint16)
  let key = peerKey(endpoint.ip, endpoint.port)
  doAssert tc.queuePeerIfNeeded(endpoint.ip, endpoint.port, srcLsd)
  tc.failedPeers[key] = epochTime()
  let stream = await tc.openInbound(remote)
  await stream.write("\x13")
  let peer = tc.peers[key]
  doAssert peer.inbound and peer.source == srcIncoming and not peer.wasConnected
  for i in 0 ..< 2:
    await tc.deliver(relay, endpoint)
  doAssert tc.peers[key] == peer and peer.source == srcHolepunch
  doAssert key notin tc.pendingPeerKeys and key notin tc.failedPeers
  doAssert tc.hp.attempts == 1 and tc.hp.successes == 0
  doAssert tc.halfOpenCount == 1 and tc.connectedPeerCount == 2
  doAssert tc.hp.isInFlight(key) and not tc.hp.isExpected(key)
  # A failed handshake must never count as a successful connection or
  # cause the next inbound connection at this endpoint to inherit its label.
  stream.close()
  let failed = await tc.peerEvents.recv()
  doAssert failed.kind == pekError
  let disconnect = await tc.peerEvents.recv()
  doAssert disconnect.kind == pekDisconnected
  # A second SYN may arrive while the disconnect event is still queued.
  # Only an outbound dial can lose a simultaneous open to an incoming peer.
  let duplicate = newBufferStream()
  tc.handleIncomingPeer(duplicate, peer.ip, peer.port, ptUtp)
  doAssert duplicate.closed and tc.peers[key] == peer
  await tc.handlePeerEvent(disconnect)
  doAssert tc.hp.successes == 0 and not tc.hp.isInFlight(key)
  doAssert relay.relayedConnections == 0
  let retry = await tc.openInbound(remote)
  doAssert tc.peers[key].source == srcIncoming
  await tc.deliver(relay, endpoint)
  doAssert tc.hp.attempts == 2 and tc.hp.successes == 0
  await retry.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert tc.peers[key].source == srcHolepunch
  doAssert tc.hp.successes == 1 and not tc.hp.isInFlight(key)
  doAssert relay.relayedConnections == 1
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 3
  retry.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkInboundRequest(hinted, declined: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let relay = tc.addControl("::1", 4705)
  let key = peerKey("127.0.0.1", remote.port.uint16)
  let probes = int(not hinted)
  if hinted: tc.hp.recordRelay(key, relay.cachedAddr)
  tc.hp.recordAttempt(key, relay.cachedAddr, swarm = relay.infoHash, unconfirmed = not hinted)
  tc.utpMgr.start()
  remote.start()
  let stream = await tc.openInbound(remote)
  let winner = tc.peers[key]
  await stream.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  if declined:
    await tc.deliver(relay, errorMsg(winner.ip, winner.port, HpErrNotConnected))
    doAssert tc.peers[key] == winner and winner.source == srcIncoming and winner.introducedBy.len == 0
    doAssert tc.hp.successes == 0 and relay.relayedConnections == 0 and not tc.hp.isExpected(key)
    doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: probes,
      declines: 1, probeDeclines: probes)
  else:
    doAssert winner.source == srcIncoming and tc.hp.successes == 0 and winner.introducedBy.len == 0
    await tc.deliver(relay, connectMsg(winner.ip, winner.port))
    doAssert tc.peers[key] == winner and winner.source == srcHolepunch
    doAssert tc.hp.attempts == 1 and tc.hp.successes == 1
    doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: probes,
      connects: 1, probeConnects: probes, probeSuccesses: probes)
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc bufferedHandshake(): CpsFuture[bool] {.cps.} =
  # Delay the event consumer (as during a disk transaction) until a real
  # successful handshake, payload and close are all waiting in the inbox.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let relay = tc.addControl("::1", 4602)
  relay.transport = ptTcp
  relay.connGeneration = 11
  let key = peerKey("127.0.0.1", remote.port.uint16)
  tc.hp.recordAttempt(key, relay.cachedAddr, generation = relay.connGeneration)
  tc.utpMgr.start()
  remote.start()
  let stream = await tc.openInbound(remote)
  let direct = tc.peers[key]
  await tc.deliver(relay, connectMsg(direct.ip, direct.port))
  await stream.write(encodeHandshake(tc.metainfo.info.infoHash, generatePeerId()))
  let handshake = await tc.peerEvents.recv()
  let connected = await tc.peerEvents.recv()
  doAssert handshake.kind == pekHandshake and connected.kind == pekConnected
  # A bad frame length after the block makes the wire reader close now.
  await stream.write(encodeMessage(pieceMsg(0, 0, "data")) & "\xff\xff\xff\xff")
  let payload = await tc.peerEvents.recv()
  doAssert payload.kind == pekBlock and direct.bytesDownloaded == 4
  let failure = await tc.peerEvents.recv()
  let departed = await tc.peerEvents.recv()
  stream.close()
  doAssert failure.kind == pekError and departed.kind == pekDisconnected
  doAssert direct.state == psDisconnected and tc.hp.successes == 0
  await tc.handlePeerEvent(handshake)
  await tc.handlePeerEvent(connected)
  await tc.handlePeerEvent(connected)
  doAssert direct.commands.len == 0 and direct.source == srcHolepunch
  doAssert relay.relayedConnections == 1 and tc.hp.successes == 1
  doAssert tc.recentPeerEvents(1)[0].detail == "Holepunch connected"
  await tc.handlePeerEvent(payload)
  await tc.handlePeerEvent(failure)
  await tc.handlePeerEvent(departed)
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0 and key notin tc.peers
  doAssert tc.recentPeerEvents(1)[0].detail == peerDiagnostic(failure.errMsg)
  doAssert tc.recentPeerEvents(1)[0].via == relay.cachedAddr
  await tc.handlePeerEvent(connected)
  doAssert relay.relayedConnections == 1 and tc.hp.successes == 1
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc checkSelfInvitation(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  let relay = tc.addControl("::1", 4601)
  let endpoint = connectMsg("127.0.0.1", remote.port.uint16)
  let key = peerKey(endpoint.ip, endpoint.port)
  tc.hp.recordRelay(key, relay.cachedAddr)
  tc.pexPeerFlags[key] = uint8(pexHolepunch)
  tc.utpMgr.start()
  remote.start()
  let stream = await tc.openInbound(remote)
  await tc.deliver(relay, endpoint)
  doAssert tc.hp.isInFlight(key)
  await stream.write(encodeHandshake(tc.metainfo.info.infoHash, tc.peerId))
  let handshake = await tc.peerEvents.recv()
  doAssert handshake.kind == pekHandshake
  await tc.handlePeerEvent(handshake)
  doAssert key notin tc.peers and tc.halfOpenCount == 0 and key in tc.failedPeers
  doAssert tc.hp.attempts == 1 and tc.hp.successes == 0
  doAssert not tc.hp.isInFlight(key) and not tc.hp.isExpected(key)
  doAssert not tc.hp.hasRelay(key) and key notin tc.pexPeerFlags
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc pexUpdate(tc: TorrentClient, recipient: PeerConn): PexMessage =
  tc.nextPexRound()
  doAssert recipient.commands.len == 1
  let msg = recipient.commands.recv().read()
  doAssert msg.extId == recipient.extensions.remoteId(UtPexName)
  decodePexMessage(msg.extPayload)

proc relayPorts(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  let inbound = tc.addControl("127.0.0.1", 52001)
  inbound.inbound = true
  inbound.source = srcIncoming
  inbound.transport = ptTcp
  let outgoing = tc.addControl("127.0.0.1", 52002)
  outgoing.source = srcTracker
  outgoing.transport = ptTcp
  let udp = tc.addControl("127.0.0.1", 52003)
  udp.inbound = true
  udp.source = srcIncoming
  await tc.update(udp, "d1:md6:ut_pexi9ee1:pi7000ee")
  let first = tc.pexUpdate(udp)
  doAssert first.added.len == 1
  doAssert (outgoing.ip, outgoing.port) in first.added
  doAssert (udp.ip, udp.port) notin first.added
  await tc.deliver(inbound, rendezvousMsg(udp.ip, udp.port))
  doAssert inbound.take() == errorMsg(udp.ip, udp.port, HpErrNoSuchPeer)
  await tc.deliver(udp, rendezvousMsg(inbound.ip, inbound.port))
  doAssert udp.take() == errorMsg(inbound.ip, inbound.port, HpErrNotConnected)
  doAssert inbound.commands.len == 0

  await tc.update(inbound, "d1:pi6503ee")
  await tc.update(inbound, "d4:reqqi128ee")
  let advertised = tc.pexUpdate(udp)
  doAssert advertised.added == @[(inbound.ip, 6503'u16)] and advertised.dropped.len == 0
  await tc.deliver(udp, rendezvousMsg(inbound.ip, 6503))
  doAssert inbound.take() == connectMsg(udp.ip, udp.port)
  doAssert udp.take() == connectMsg(inbound.ip, 6503)
  doAssert tc.findConnectedPeerByEndpoint("::ffff:127.0.0.1", 6503) == inbound
  await tc.update(inbound, "d1:pi0ee")
  let withdrawn = tc.pexUpdate(udp)
  doAssert withdrawn.added.len == 0 and withdrawn.dropped == advertised.added
  for port in [6503'u16, inbound.port]:
    await tc.deliver(udp, rendezvousMsg(inbound.ip, port))
    doAssert udp.take() == errorMsg(inbound.ip, port, HpErrNotConnected)
  doAssert inbound.commands.len == 0
  tc.releaseTransfers()
  return true

proc ownUdpEndpoint(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = newUtpManager(0)
  tc.natMgr = NatManager(externalIp: "127.0.0.1", mappings: @[
    NatMapping(proto: mpUdp, internalPort: tc.utpMgr.port.uint16,
      externalPort: 27881, natProto: npNatPmp, createdAt: epochTime(), lifetime: 7200)])
  let relay = tc.addControl("::1", 52004)
  let ip = tc.natMgr.externalIp
  let key = peerKey(ip, 27881)
  tc.processPexPeers(@[(ip, 27881'u16)], @[uint8(pexHolepunch)], relay.cachedAddr)
  doAssert not tc.hp.hasRelay(key) and key notin tc.pexPeerFlags
  await tc.deliver(relay, connectMsg(ip, 27881))
  doAssert tc.halfOpenCount == 0 and key notin tc.peers
  await tc.deliver(relay, rendezvousMsg(ip, 27881))
  doAssert relay.take() == errorMsg(ip, 27881, HpErrNoSelf)
  # A tracker may identify a different TCP peer behind the same gateway.
  # An old PEX hint must neither suppress the dial nor loop it back via uTP.
  let tcp = tcpListen(ip, 0)
  let port = tcp.localPort.uint16
  let tcpKey = peerKey(ip, port)
  tc.updatePexTransport(tcpKey, relay.cachedAddr, uint8(pexUtp))
  tc.natMgr.mappings[0].externalPort = port
  # The PEX queue reads live transport hints when it actually dials.
  # A lease acquired since admission must suppress that path alone.
  let blocked = await tc.addPeer(ip, port, srcPex)
  doAssert not blocked and tcpKey notin tc.peers and tc.halfOpenCount == 0
  doAssert not tc.queuedSelfDial({ptUtp}, tcpKey, srcPex, 0, tcpOnly = true)
  let started = await tc.addPeer(ip, port, srcTracker)
  doAssert started and tc.peers[tcpKey].utpManager == nil
  let incoming = await tcp.accept()
  incoming.AsyncStream.close()
  tcp.close()
  tc.releaseTransfers()
  tc.utpMgr.close()
  return true

proc incremental(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.state = csSeeding
  tc.utpMgr = newUtpManager(0)
  let relay = tc.addControl("::1", 5500)
  let other = tc.addControl("::1", 5501)
  let key = peerKey("127.0.0.1", 5510)
  relay.transport = ptTcp
  relay.pexHasUtp = true
  relay.pexFlags = uint8(pexUtp)
  tc.pexPeerFlags[relay.cachedAddr] = relay.pexFlags
  await tc.update(relay, "d1:pi5500e11:upload_onlyi1ee")
  doAssert relay.pexHasHolepunch and relay.peerUploadOnly and relay.markedSeedAt > 0
  tc.processPexPeers(@[("127.0.0.1", 5510'u16)], @[0x08'u8], relay.cachedAddr)
  await tc.update(relay, "d1:md6:ut_pexi9eee")
  doAssert relay.pexHasHolepunch and relay.peerUploadOnly and relay.remoteListenPort == 5500
  tc.scheduleHolepunches(epochTime())
  doAssert relay.take() == rendezvousMsg("127.0.0.1", 5510)
  doAssert tc.hp.isExpected(key)
  tc.hp.recordRelay(key, other.cachedAddr)
  await tc.update(relay, "d1:md12:ut_holepunchi0ee11:upload_onlyi0ee")
  doAssert not relay.pexHasHolepunch and not relay.peerUploadOnly and relay.markedSeedAt == 0
  doAssert relay.pexFlags == uint8(pexUtp) and tc.pexPeerFlags[relay.cachedAddr] == uint8(pexUtp)
  doAssert not tc.hp.isExpected(key) and not tc.hp.isBackedOff(key)
  doAssert relay.state == psActive and tc.peers[relay.cachedAddr] == relay
  tc.scheduleHolepunches(epochTime())
  doAssert other.take() == rendezvousMsg("127.0.0.1", 5510)
  relay.peerBitfield = @[0x80'u8]
  await tc.update(relay, "d11:upload_onlyi1ee")
  await tc.update(relay, "d11:upload_onlyi0ee")
  doAssert not relay.peerUploadOnly and relay.markedSeedAt > 0
  tc.releaseTransfers()
  tc.utpMgr.close()
  return true

proc nextEvent(tc: TorrentClient, kind: PeerEventKind): CpsVoidFuture {.cps.} =
  let evt = await tc.peerEvents.recv()
  doAssert evt.kind == kind
  await tc.handlePeerEvent(evt)

proc failedInvitation(reset: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  tc.config.maxPeers = 2
  tc.utpMgr.start()
  let receiver = loopbackSocket()
  let port = receiver.localPort().uint16
  let relay = tc.addControl("::1", 4705)
  let key = peerKey("127.0.0.1", port)
  if reset:
    await tc.deliver(relay, connectMsg("127.0.0.1", port))
  else:
    # Shorten just the silent target's timeout for this test.
    let started = await tc.addPeer("127.0.0.1", port, srcHolepunch, utpConnectTimeoutMs = 120)
    doAssert started
    tc.beginHolepunch(key, relay)
  let syn = await receiver.recvFrom(1500)
  doAssert decodeHeader(syn.data).packetType == StSyn and not tc.hasPeerSlot
  if reset:
    let target = newUtpSocket(0)
    discard target.processIncoming(syn.data)
    await receiver.sendToAddr(target.makeResetPacket(), "127.0.0.1", tc.utpMgr.port)
  await tc.nextEvent(pekError)
  await tc.nextEvent(pekDisconnected)
  doAssert tc.hasPeerSlot and tc.halfOpenCount == 0 and tc.utpMgr.connectionCount == 0
  doAssert key notin tc.peers and tc.hp.successes == 0 and relay.relayedConnections == 0
  let history = tc.recentPeerEvents()
  doAssert history.len == 1
  doAssert history[0].source == "Holepunch" and history[0].transport == "uTP"
  doAssert history[0].phase == "Connecting"
  if reset: doAssert "reset" in history[0].detail.toLowerAscii, history[0].detail
  else: doAssert "timed out" in history[0].detail, history[0].detail
  receiver.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  return true

proc throttledGreeting(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  let remote = loopbackManager()
  tc.utpMgr = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let relay = tc.addControl("::1", 4709)
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  tc.hp.recordAttempt(key, relay.cachedAddr, unconfirmed = true)
  # Exhaust the local budget before the response arrives. The actual
  # greeting must win even while its 68-byte charge is still waiting.
  tc.bandwidthLimiter = newBandwidthLimiter(downloadBps = 1, percent = 100)
  await tc.bandwidthLimiter.consume(MinBurstBytes, Download)
  let started = await tc.addPeer("127.0.0.1", port, srcTracker)
  doAssert started
  let peer = tc.peers[key]
  let stream = await remote.utpAccept()
  await stream.write(encodeHandshake(relay.infoHash, generatePeerId(), supportExtensions = false))
  while peer.handshakeAt == 0: await cpsSleep(1)
  doAssert not peer.handshakeComplete and peer.state == psHandshaking
  await tc.deliver(relay, connectMsg(peer.ip, port))
  doAssert not peer.matchedConnect and not tc.hp.isInFlight(key)
  tc.bandwidthLimiter.updateLimits(downloadBps = -1)
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  doAssert peer.source == srcTracker and peer.transport == ptUtp
  doAssert tc.hp.successes == 0 and tc.hp.exchange.directWins == 1
  doAssert tc.hp.exchange.probeConnects == 0 and relay.relayedConnections == 0
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc ignoredConnect(afterEof: bool) =
  type Reason = enum staleRelay, replacedTarget, staleFrame, oldTarget, preexisting, unconfirmed,
    unnegotiated, withdrawn, disabled, privateNow, policyClosed, rotated, blockedSender,
    blockedTarget, otherSwarm, otherRelay, tcpOnly, outbound, portHint, missing,
    rendezvous, relayError, malformed, lateSyn, staleRequest, priorOwner,
    staleLocalId, withdrawnStaleId, withdrawnPrivate, withdrawnBan, withdrawnNoHandshake
  for reason in Reason:
    if not afterEof and reason notin {staleRelay, replacedTarget, staleFrame, oldTarget,
        preexisting, otherSwarm, otherRelay, tcpOnly, outbound, portHint, lateSyn,
        staleRequest, priorOwner, unnegotiated, withdrawn, disabled, privateNow, policyClosed,
        rotated, blockedSender, blockedTarget, staleLocalId, withdrawnStaleId,
        withdrawnPrivate, withdrawnBan, withdrawnNoHandshake}: continue
    let tc = fixture()
    tc.utpMgr = loopbackManager()
    let relay = tc.addControl("::1", 4901)
    let target = tc.addControl("127.0.0.1", 4902)
    relay.connGeneration = 11
    target.connGeneration = 12
    target.source = srcIncoming
    target.inbound = true
    let key = target.cachedAddr
    var message = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
      connGeneration: relay.connGeneration, extName: UtHolepunchName,
      hpLocalId: tc.localExtensions.localId(UtHolepunchName),
      hpReceivedAt: epochTime(), extPayload: encodeHolepunchMsg(connectMsg(target.ip, target.port)))
    if reason in {withdrawnStaleId, withdrawnPrivate, withdrawnBan, withdrawnNoHandshake}:
      relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi0eee")
    if afterEof: relay.closeStream()
    case reason
    of staleRelay: inc relay.connGeneration
    of replacedTarget:
      relay.connectedAt = target.connectedAt - 2
      message.hpReceivedAt = target.connectedAt - 1
      tc.hp.retireTransport(key, target.connGeneration - 1)
    of priorOwner:
      relay.connectedAt = target.connectedAt - 2
      message.hpReceivedAt = target.connectedAt - 1
      tc.releasePeerSlot(key)
      tc.config.maxPeers = 1
    of lateSyn:
      # The same timing as earlyInboundInvite(expired=true), but the
      # listener accepted the unrelated peer before the inbox drained.
      relay.connectedAt = target.connectedAt - 10
      message.hpReceivedAt = target.connectedAt - 6
    of staleRequest:
      relay.connectedAt = target.connectedAt - 3
      message.hpReceivedAt = target.connectedAt - 1
      tc.hp.recordAttempt(key, relay.cachedAddr, target.connectedAt - 0.5, relay.connGeneration)
    of staleFrame: message.hpReceivedAt -= DefaultExpectedSec + 1
    of oldTarget:
      target.connectedAt -= DefaultExpectedSec + 1
      relay.connectedAt = target.connectedAt - 1
    of preexisting: target.connectedAt = relay.connectedAt - 1
    of unconfirmed: target.wasConnected = false
    of unnegotiated: relay.peerSupportsExtensions = false
    of withdrawn:
      message.hpLocalId = 0  # No negotiated frame in the reader
      relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi0eee")
    of staleLocalId, withdrawnStaleId: inc message.hpLocalId
    of withdrawnNoHandshake: relay.wasConnected = false
    of disabled: tc.config.enableHolepunch = false
    of privateNow, withdrawnPrivate: tc.isPrivate = true
    of policyClosed: relay.closedByPolicy = true
    of rotated: relay.slotRotated = true
    of blockedSender, withdrawnBan: tc.config.setPeerBans([relay.ip])
    of blockedTarget: tc.config.setPeerBans([target.ip])
    of otherSwarm:
      tc.metainfo.info.infoHashV2[0] = 9
      relay.infoHash = tc.metainfo.info.alternateInfoHash
    of otherRelay: tc.hp.recordAttempt(key, "different")
    of tcpOnly: target.transport = ptTcp
    of outbound: target.inbound = false
    of portHint:
      target.remoteListenPort = 4903
      message.extPayload = encodeHolepunchMsg(connectMsg(target.ip, target.remoteListenPort))
    of missing: tc.releasePeerSlot(key)
    of rendezvous: message.extPayload = encodeHolepunchMsg(rendezvousMsg(target.ip, target.port))
    of relayError:
      # This refusal predates the current request. Consecutive epochTime()
      # calls can return the same timestamp on a fast reader.
      let sent = message.hpReceivedAt - 1
      relay.connectedAt = sent - 2
      message.hpReceivedAt = sent - 1
      tc.hp.recordAttempt(key, relay.cachedAddr, sent, relay.connGeneration, relay.infoHash)
      message.extPayload = encodeHolepunchMsg(errorMsg(target.ip, target.port, HpErrNotConnected))
    of malformed: message.extPayload = "invalid"
    let attempts = tc.hp.attempts
    let active = tc.peers.len
    let delivered = tc.handlePeerEvent(move(message))
    runCps(delivered)
    delivered.read()
    doAssert target.source == srcIncoming and target.introducedBy.len == 0, $reason
    doAssert tc.hp.attempts == attempts and tc.hp.successes == 0 and tc.hp.lastError.len == 0, $reason
    doAssert tc.peers.len == active and tc.pendingPeers.len == 0 and tc.halfOpenCount == 0, $reason
    doAssert relay.commands.len == 0 and target.commands.len == 0, $reason
    if reason == relayError:
      doAssert tc.hp.isExpected(key) and tc.hp.exchange.declines == 0
    if reason == portHint:
      doAssert not tc.hp.claimDeferredConnect(peerKey(target.ip, target.remoteListenPort))
    if reason == priorOwner: doAssert not tc.hp.claimDeferredConnect(key)
    tc.releaseTransfers()
    tc.releaseNetwork()

proc answeredRequest(afterEof: bool): CpsFuture[bool] {.cps.} =
  # A genuine request keeps its original simultaneous-open deadline even
  # if this unsolicited-invitation grace would have elapsed in the inbox.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let key = peerKey("127.0.0.1", remote.port.uint16)
  let sent = epochTime() - 8
  let first = tc.addControl("::1", 4910)
  let other = tc.addControl("::1", 4911)
  first.connGeneration = 11
  first.connectedAt = sent - 1
  other.connectedAt = sent - 1
  tc.hp.recordRelay(key, first.cachedAddr, sent)
  tc.hp.recordRelay(key, other.cachedAddr, sent)
  tc.scheduleHolepunches(sent)
  doAssert first.take() == rendezvousMsg("127.0.0.1", remote.port.uint16)
  tc.config.maxPeers = 2  # both slots occupied when the reply is processed
  if afterEof: first.closeStream()
  let reply = PeerEvent(kind: pekExtMessage, peerAddr: first.cachedAddr,
    connGeneration: first.connGeneration, extName: UtHolepunchName, hpReceivedAt: sent + 1,
    extPayload: encodeHolepunchMsg(connectMsg("127.0.0.1", remote.port.uint16)))
  await tc.handlePeerEvent(reply)
  await tc.handlePeerEvent(reply)
  if afterEof:
    await tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: first.cachedAddr,
      connGeneration: first.connGeneration))
  tc.config.maxPeers = 3
  tc.scheduleHolepunches(epochTime())
  doAssert other.commands.len == 0 and tc.hp.attempts == 1 and tc.hp.isExpected(key)
  doAssert tc.hp.isBackedOff(key) and not tc.hp.isBackedOff(key, sent + DefaultExpectedSec)
  let stream = await tc.openInbound(remote)
  await stream.write(encodeHandshake(first.infoHash, generatePeerId()))
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  let peer = tc.peers[key]
  doAssert peer.source == srcHolepunch and peer.introducedBy == first.cachedAddr
  doAssert tc.hp.successes == 1 and tc.hp.attempts == 1
  doAssert other.relayedConnections == 0 and first.relayedConnections == int(not afterEof)
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc earlyInboundInvite(afterEof, atLimit, expired: bool): CpsFuture[bool] {.cps.} =
  # A separate TCP introducer and the uTP target can share one public IP.
  # An outbound IP cap or a full queue then prevents a simultaneous dial.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let port = if remote.port == 4721: 4722'u16 else: 4721'u16
  let relay = tc.addControl(if atLimit: "::1" else: "127.0.0.1", port)
  relay.transport = ptTcp
  relay.connGeneration = 11
  tc.config.maxPeers = if atLimit: 1 else: 2
  let key = peerKey("127.0.0.1", remote.port.uint16)
  if afterEof: relay.closeStream()
  relay.connectedAt = epochTime() - 10
  let received = epochTime() - (if expired: 6.0 else: 0.0)
  let msg = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
    connGeneration: relay.connGeneration, extName: UtHolepunchName,
    hpReceivedAt: received, extPayload: encodeHolepunchMsg(connectMsg("127.0.0.1", remote.port.uint16)))
  await tc.handlePeerEvent(msg)
  doAssert tc.peers.len == 1 and tc.halfOpenCount == 0 and not tc.hp.isExpected(key)
  doAssert tc.hp.successes == 0 and tc.hp.attempts == 0 and tc.pendingPeers.len == 0
  tc.config.maxPeers = 2
  let stream = await tc.openInbound(remote)
  let peer = tc.peers[key]
  doAssert tc.hp.successes == 0
  await stream.write(encodeHandshake(relay.infoHash, generatePeerId()))
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  if expired:
    doAssert peer.source == srcIncoming and peer.introducedBy.len == 0 and tc.hp.successes == 0
  else:
    doAssert peer.source == srcHolepunch and peer.introducedBy == relay.cachedAddr
    doAssert tc.hp.successes == 1 and tc.hp.attempts == 1
    doAssert relay.relayedConnections == (if afterEof: 0 else: 1)
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc delayedRouting(afterEof, beforeHandoff: bool, skew: float): CpsFuture[bool] {.cps.} =
  # A separate TCP listener can legitimately share a number with a
  # remote UDP endpoint. Delay both consumers relative to the wire.
  let tc = fixture()
  tc.utpMgr = loopbackManager()
  let remote = loopbackManager()
  tc.utpMgr.start()
  remote.start()
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  tc.config.listenPort = port
  tc.config.maxPeers = 1
  let relay = tc.addControl("::1", 4751)
  let received = epochTime() - 6
  relay.connectedAt = received - 2
  let frame = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
    extName: UtHolepunchName, hpReceivedAt: received,
    extPayload: encodeHolepunchMsg(connectMsg("127.0.0.1", port)))
  let dial = await remote.utpConnect("127.0.0.1", tc.utpMgr.port, 1000)
  let incoming = await tc.utpMgr.utpAccept()
  if afterEof: relay.closeStream()
  if beforeHandoff: await tc.handlePeerEvent(frame)
  tc.config.maxPeers = 2
  let routed = newPrefixedStream(incoming.AsyncStream, "")
  tc.handleIncomingPeer(routed.AsyncStream, incoming.remoteIp, port, ptUtp,
                        incomingSynAt = received + skew)
  let peer = tc.peers[key]
  doAssert peer.incomingSynAt == received + skew and peer.transport == ptUtp
  await dial.write(encodeHandshake(relay.infoHash, generatePeerId()))
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  if not beforeHandoff: await tc.handlePeerEvent(frame)
  let success = skew >= -2.0 and skew < IncomingConnectGraceSec
  doAssert peer.source == (if success: srcHolepunch else: srcIncoming), $skew
  doAssert peer.introducedBy == (if success: relay.cachedAddr else: "")
  doAssert tc.hp.successes == int(success) and relay.relayedConnections == int(success and not afterEof)
  doAssert tc.halfOpenCount == 0 and not tc.hp.isInFlight(key) and not tc.hp.isExpected(key)
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

type RelayEnd = enum relayEof, withdrawThenEof, withdrawOnly

proc bufferedRelayConnect(beforeSyn: bool, ending: RelayEnd): CpsFuture[bool] {.cps.} =
  # Hold the client's event consumer while the TCP relay finishes and a
  # real uTP target establishes. The reader and the target remain live.
  let tc = fixture()
  let listener = tcpListen("127.0.0.1", 0)
  let control = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  listener.close()
  let ep = incoming.peerEndpoint()
  tc.handleIncomingPeer(incoming.AsyncStream, ep.ip, ep.port)
  let relay = tc.peers[peerKey(ep.ip, ep.port)]
  await control.write(encodeHandshake(relay.infoHash, generatePeerId()))
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  tc.utpMgr = loopbackManager()
  var remote = loopbackManager()
  if remote.port == ep.port.int:
    let other = loopbackManager()
    remote.close()
    remote = other
  tc.utpMgr.start()
  remote.start()
  let key = peerKey("127.0.0.1", remote.port.uint16)
  let id = tc.localExtensions.localId(UtHolepunchName)
  let invite = encodeMessage(extendedMsg(id,
    encodeHolepunchMsg(connectMsg("127.0.0.1", remote.port.uint16))))
  let negotiate = encodeMessage(extendedMsg(0, "d1:md12:ut_holepunchi38eee"))
  # A later handshake cannot authorize an earlier unnegotiated CONNECT.
  if beforeSyn: await control.write(invite)
  await control.write(negotiate)
  await tc.nextEvent(pekExtHandshake)
  doAssert relay.extensions.supportsExtension(UtHolepunchName)
  var stream: AsyncStream
  if not beforeSyn:
    stream = await tc.openInbound(remote)
    await stream.write(encodeHandshake(relay.infoHash, generatePeerId()))
    await tc.nextEvent(pekHandshake)
    await tc.nextEvent(pekConnected)
  await control.write(invite)
  let message = await tc.peerEvents.recv()
  doAssert message.kind == pekExtMessage and message.extName == UtHolepunchName
  var departure, withdrawal: PeerEvent
  if ending != relayEof:
    # Read a withdrawal and another CONNECT before the listener or the
    # consumer can run. Only the original frame was negotiated.
    let disable = encodeMessage(extendedMsg(0, "d1:md12:ut_holepunchi0eee"))
    await control.write(disable & invite & disable)
    withdrawal = await tc.peerEvents.recv()
    doAssert withdrawal.kind == pekExtHandshake
    let barrier = await tc.peerEvents.recv()
    doAssert barrier.kind == pekExtHandshake
    doAssert not relay.extensions.supportsExtension(UtHolepunchName)
  if ending != withdrawOnly:
    control.close()
    departure = await tc.peerEvents.recv()
    if departure.kind == pekError: departure = await tc.peerEvents.recv()
    doAssert departure.kind == pekDisconnected and relay.state == psDisconnected
  var greeting, established: PeerEvent
  if beforeSyn:
    stream = await tc.openInbound(remote)
    await stream.write(encodeHandshake(relay.infoHash, generatePeerId()))
    greeting = await tc.peerEvents.recv()
    established = await tc.peerEvents.recv()
    doAssert greeting.kind == pekHandshake and established.kind == pekConnected
  let direct = tc.peers[key]
  doAssert direct.source == srcIncoming and direct.handshakeComplete
  await tc.handlePeerEvent(message)
  await tc.handlePeerEvent(message)
  if ending != relayEof: await tc.handlePeerEvent(withdrawal)
  if ending != withdrawOnly: await tc.handlePeerEvent(departure)
  if beforeSyn:
    await tc.handlePeerEvent(greeting)
    await tc.handlePeerEvent(established)
  doAssert direct.source == srcHolepunch and direct.introducedBy == relay.cachedAddr
  doAssert tc.hp.attempts == 1 and tc.hp.successes == 1
  let live = int(ending == withdrawOnly)
  doAssert relay.relayedConnections == live and relay.commands.len == 0
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 1 + live and tc.peers.len == 1 + live
  doAssert tc.pendingPeers.len == 0 and not tc.hp.isInFlight(key)
  if ending == withdrawOnly: control.close()
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  remote.close()
  return true

proc uploadOnlyUpdates(): CpsFuture[bool] {.cps.} =
  # Drive the actual peer reader. Frames may be decoded before the client
  # consumes earlier events, including a partial handshake after a toggle.
  let tc = fixture()
  tc.state = csSeeding
  let listener = tcpListen("127.0.0.1", 0)
  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  listener.close()
  tc.handleIncomingPeer(incoming.AsyncStream, "127.0.0.1", 5520)
  let peer = tc.peers[peerKey("127.0.0.1", 5520)]
  let stream = outgoing.AsyncStream
  await stream.write(encodeHandshake(peer.infoHash, default(array[20, byte])))
  await tc.nextEvent(pekHandshake)
  await tc.nextEvent(pekConnected)
  let id = tc.localExtensions.localId(ExtUploadOnly)
  doAssert id != 0 and id != 77
  await stream.write(encodeMessage(extendedMsg(0, "d1:md11:upload_onlyi77ee11:upload_onlyi1ee")))
  await tc.nextEvent(pekExtHandshake)
  doAssert peer.peerUploadOnly and peer.markedSeedAt > 0
  # Disabling the remote receive ID alone does not change remote state.
  await stream.write(encodeMessage(extendedMsg(0, "d1:md11:upload_onlyi0eee")))
  await tc.nextEvent(pekExtHandshake)
  doAssert peer.peerUploadOnly and peer.extensions.remoteId(ExtUploadOnly) == 0
  await stream.write(encodeMessage(extendedMsg(id, "\x00")) &
    encodeMessage(extendedMsg(0, "d1:pi5520ee")))
  await tc.nextEvent(pekExtMessage)
  doAssert not peer.peerUploadOnly and peer.markedSeedAt == 0
  await tc.nextEvent(pekExtHandshake)
  doAssert not peer.peerUploadOnly and not peer.extensions.uploadOnly
  await stream.write(encodeMessage(extendedMsg(id, "\x01")) &
    encodeMessage(extendedMsg(id, "\x00\x00")))
  await tc.nextEvent(pekExtMessage)
  await tc.nextEvent(pekExtMessage)
  doAssert peer.peerUploadOnly and peer.extensions.uploadOnly and peer.markedSeedAt > 0
  await stream.write(encodeMessage(extendedMsg(0, "d11:upload_onlyi0ee")))
  await tc.nextEvent(pekExtHandshake)
  doAssert not peer.peerUploadOnly and peer.markedSeedAt == 0
  stream.close()
  tc.releaseTransfers()
  return true

proc scheduling(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.utpMgr = newUtpManager(0)
  let relay = tc.addControl("::1", 6001)
  let other = tc.addControl("::1", 6002)
  let remote = newUtpManager(0)
  let port = remote.port.uint16
  let key = peerKey("127.0.0.1", port)
  tc.processPexPeers(@[("127.0.0.1", port)], @[0x08'u8], relay.cachedAddr)
  tc.hp.recordRelay(key, other.cachedAddr)
  let drop = encodePexMessage(@[], @[], @[("127.0.0.1", port)])
  await tc.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
    extName: UtPexName, extPayload: drop))
  tc.hp.cleanupExpired()
  tc.config.maxPeers = 2
  tc.scheduleHolepunches(epochTime())
  await tc.deliver(other, connectMsg("127.0.0.1", port))
  doAssert tc.hp.attempts == 0 and tc.halfOpenCount == 0 and key notin tc.peers
  tc.config.maxPeers = 3
  tc.scheduleHolepunches(epochTime())
  tc.scheduleHolepunches(epochTime())
  doAssert relay.commands.len == 0 and other.commands.len == 1
  doAssert other.take() == rendezvousMsg("127.0.0.1", port)
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5100, srcManual)
  doAssert tc.nextDial() < 0
  await tc.deliver(relay, errorMsg("127.0.0.1", port, HpErrNotConnected))
  doAssert tc.hp.isExpected(key) # An unrelated error cannot cancel the request.
  doAssert tc.nextDial() < 0
  await tc.deliver(other, errorMsg("127.0.0.1", port, HpErrNotConnected))
  doAssert tc.hp.isBackedOff(key) and not tc.hp.isExpected(key)
  doAssert tc.nextDial() == 0 and tc.rendezvousSlots.len == 0
  tc.scheduleHolepunches(epochTime())
  doAssert other.commands.len == 0 and tc.hp.attempts == 1
  doAssert not tc.hp.hasRelay(key)
  tc.releaseTransfers()
  tc.utpMgr.close()
  remote.close()
  return true

proc checkRendezvousSlots() =
  const target = "127.0.0.1:6531"
  for reason in ["timeout", "relay", "withdrawn", "privacy", "stop"]:
    let tc = fixture()
    tc.utpMgr = UtpManager()
    let relay = tc.addControl("::1", 6530)
    tc.config.maxPeers = 2
    let now = epochTime()
    tc.hp.recordRelay(target, relay.cachedAddr, now)
    tc.scheduleHolepunches(now)
    doAssert relay.take() == rendezvousMsg("127.0.0.1", 6531)
    doAssert tc.queuePeerIfNeeded("127.0.0.2", 6532, srcManual)
    doAssert tc.nextDial() < 0 and tc.pendingPeers.len == 1
    tc.config.maxPeers = 100
    tc.halfOpenCount = MaxHalfOpen - 1
    doAssert tc.nextDial() < 0
    tc.halfOpenCount = 0
    doAssert tc.nextDial() == 0
    # Spare global slots do not remove the reserved IP limit.
    doAssert not tc.canAdmitPeer("127.0.0.1:6533", "127.0.0.1")
    doAssert not tc.canAdmitPeer(target, "127.0.0.1", tcpOnly = true)
    doAssert tc.canAdmitPeer(target, "127.0.0.1")
    tc.config.maxPeers = 2
    case reason
    of "timeout":
      tc.refreshRendezvous(now + RendezvousSlotSec)
      doAssert tc.hp.isExpected(target, now + RendezvousSlotSec)
    of "relay":
      tc.hp.recordDisconnect(relay.cachedAddr)
    of "withdrawn":
      tc.hp.removeRelay(target, relay.cachedAddr)
    of "privacy":
      tc.isPrivate = true
      tc.applyPrivateProtocolGating()
      doAssert tc.rendezvousSlots.len == 0
    of "stop":
      tc.releaseTransfers()
      doAssert tc.rendezvousSlots.len == 0
      continue
    else: doAssert false
    if not tc.isPrivate:
      doAssert tc.nextDial() == 0 and tc.rendezvousSlots.len == 0
    tc.releaseTransfers()

  # A hint for the exact target can join even behind an earlier candidate.
  let tc = fixture()
  tc.utpMgr = UtpManager()
  let relay = tc.addControl("::1", 6530)
  tc.config.maxPeers = 2
  tc.hp.recordRelay(target, relay.cachedAddr)
  tc.scheduleHolepunches(epochTime())
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 6532, srcManual)
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 6531, srcManual)
  let index = tc.nextDial()
  doAssert index >= 0 and tc.nextPeer(index).key == target
  doAssert tc.pendingPeers.len == 1 and tc.nextDial() < 0
  tc.releaseTransfers()

type
  Side = enum sideA, sideB
  Path = enum direct, delayA, delayB, lateInvitation, earlyInbound, joinOutbound, incomingWins, delayedAccept
  LoopbackPair = ref object
    internal: array[Side, int]
    mapped: array[Side, UdpSocket]
    opened, lostSyn: array[Side, Atomic[bool]]
    filtered, sentSyn, sentData: array[Side, Atomic[int]]

proc privateWhileDialing(): CpsFuture[bool] {.cps.} =
  # Two transfers may share both the listener and a remote peer. A private
  # metadata transition must retire only the affected transfer's pending SYN.
  let shared = loopbackManager()
  let silent = loopbackSocket()
  let endpoint = silent.localPort().uint16
  let key = peerKey("127.0.0.1", endpoint)
  let a = fixture()
  let b = fixture()
  shared.start()
  for tc in [a, b]:
    tc.utpMgr = shared
    tc.config.sharedUtpMgr = shared
    let started = await tc.addPeer("127.0.0.1", endpoint, srcHolepunch,
      utpConnectTimeoutMs = HolepunchDirectUtpTimeoutMs)
    doAssert started
  while shared.connectionCount != 2: await cpsSleep(1)
  let retired = a.peers[key]
  let retained = b.peers[key]
  a.isPrivate = true
  a.applyPrivateProtocolGating()
  while shared.connectionCount != 1: await cpsSleep(1)
  doAssert not shared.closed and not shared.udpSock.closed
  doAssert retired.commands.isClosed and not retained.commands.isClosed
  doAssert a.peers.len == 0 and a.halfOpenCount == 0
  doAssert b.peers[key] == retained and b.halfOpenCount == 1
  a.releaseTransfers()
  a.releaseNetwork()
  doAssert not shared.closed and shared.connectionCount == 1
  b.releaseTransfers()
  b.releaseNetwork()
  while shared.connectionCount != 0: await cpsSleep(1)
  doAssert not shared.closed
  silent.close()
  shared.close()
  return true

proc watchMapping(pair: LoopbackPair, dst: Side) =
  # Only A's uTP port may send to B's mapping, and vice versa. A packet
  # reaching B appears to originate from A's translated port.
  let src = if dst == sideA: sideB else: sideA
  pair.mapped[dst].onRecv(1500, proc(data: string, sa: Sockaddr_storage, length: SockLen) =
    let (ip, port) = parseSenderAddress(RawDatagram(srcAddr: sa, addrLen: length))
    if ip != "127.0.0.1" or port != pair.internal[src] or data.len < UtpHeaderSize: return
    let kind = decodeHeader(data).packetType
    if kind == StSyn:
      pair.opened[src].store(true)
    if not pair.opened[src].load(): return
    if not pair.opened[dst].load():
      if kind == StSyn: discard pair.filtered[src].fetchAdd(1)
      return
    # Lose the first otherwise deliverable SYN in each direction too.
    if kind == StSyn and not pair.lostSyn[src].exchange(true): return
    if pair.mapped[src].trySendToAddr(data, "127.0.0.1", pair.internal[dst]):
      if kind == StData: discard pair.sentData[src].fetchAdd(1)
      if kind == StSyn: discard pair.sentSyn[src].fetchAdd(1)
  )

proc translatedPair(a, b: UtpManager): LoopbackPair =
  result = LoopbackPair(internal: [a.port, b.port],
    mapped: [loopbackSocket(), loopbackSocket()])
  for side in Side:
    doAssert result.mapped[side].localPort() notin result.internal
    result.watchMapping(side)

proc waitForHandshake(tc: TorrentClient, key: string): CpsVoidFuture {.cps.} =
  while true:
    await lock(tc.mtx)
    let ready = key in tc.peers and tc.peers[key].wasConnected
    unlock(tc.mtx)
    if ready: return
    await cpsSleep(1)

proc sharedListenerRoute(sameTorrent: bool): CpsFuture[bool] {.cps.} =
  # A shared listener accepts uTP before it knows the torrent. Deliver
  # CONNECT in that gap, with no free peer slot after the reservation.
  let tc = fixture()
  let other = fixture()
  other.metainfo.info.infoHash[0] = 1
  let shared = loopbackManager()
  shared.sharedListener = true
  let remote = loopbackManager()
  tc.utpMgr = shared
  other.utpMgr = shared
  tc.config.sharedUtpMgr = shared
  other.config.sharedUtpMgr = shared
  tc.config.maxPeers = 2
  let relay = tc.addControl("::1", 4704)
  let invitation = connectMsg("127.0.0.1", remote.port.uint16)
  let key = peerKey(invitation.ip, invitation.port)
  let events = tc.eventLoop()
  let others = other.eventLoop()
  shared.start()
  remote.start()
  let sender = await remote.utpConnect("127.0.0.1", shared.port)
  let incoming = await shared.utpAccept()
  let header = readExactRaw(incoming.AsyncStream, 48)
  await tc.deliver(relay, invitation)
  while shared.connectionCount < 2: await cpsSleep(1)
  await cpsSleep(40)
  doAssert remote.connectionCount == 1 and tc.hp.successes == 0 and not tc.hasPeerSlot
  let owner = if sameTorrent: tc else: other
  let identity = generatePeerId()
  await sender.write(encodeHandshake(owner.metainfo.info.infoHash, identity))
  let prefix = await header
  let routed = newPrefixedStream(incoming.AsyncStream, prefix)
  owner.handleIncomingPeer(routed.AsyncStream, incoming.remoteIp, incoming.remotePort.uint16, ptUtp)
  await owner.waitForHandshake(key)
  doAssert owner.peers[key].inbound and owner.peers[key].remotePeerId == identity
  if sameTorrent:
    await cpsSleep(60)
    doAssert shared.connectionCount == 1 and remote.connectionCount == 1
  else:
    doAssert other.hp.successes == 0 and other.peers[key].source == srcIncoming
    let separate = await withTimeout(remote.utpAccept(), 400)
    await separate.write(encodeHandshake(tc.metainfo.info.infoHash, identity))
    await tc.waitForHandshake(key)
    doAssert not tc.peers[key].inbound and remote.connectionCount == 2
  doAssert tc.peers[key].source == srcHolepunch and tc.halfOpenCount == 0
  doAssert tc.hp.successes == 1 and relay.relayedConnections == 1
  tc.stop()
  other.stop()
  await events
  await others
  tc.releaseTransfers()
  other.releaseTransfers()
  shared.close()
  remote.close()
  return true

proc simultaneous(unequal: bool, path: Path = direct): CpsFuture[bool] {.cps.} =
  let a = fixture()
  let b = fixture()
  let relay = fixture()
  a.peerId[19] = 1
  b.peerId[19] = 2
  a.utpMgr = loopbackManager()
  b.utpMgr = loopbackManager()
  if unequal:
    # Advance one connection ID to choose which crossed SYN wins.
    let silent = loopbackSocket()
    let advance = if path in {incomingWins, delayedAccept}: b.utpMgr else: a.utpMgr
    try:
      let unused = await utpConnect(advance, "127.0.0.1", silent.localPort(), 20)
      unused.AsyncStream.close()
    except CatchableError: discard
    silent.close()
  let aRelay = a.addControl("::1", 7001)
  let bRelay = b.addControl("::1", 7001)
  var aPort = a.utpMgr.port
  var bPort = b.utpMgr.port
  var pair: LoopbackPair
  if path in {delayA, delayB}:
    pair = translatedPair(a.utpMgr, b.utpMgr)
    aPort = pair.mapped[sideA].localPort()
    bPort = pair.mapped[sideB].localPort()
  let toA = relay.addControl("127.0.0.1", aPort.uint16, 23)
  let toB = relay.addControl("127.0.0.1", bPort.uint16, 41)
  let aKey = toA.cachedAddr
  let bKey = toB.cachedAddr
  # The observed UDP ports must win over different TCP listen ports.
  toA.remoteListenPort = 7010
  toB.remoteListenPort = 7020
  let endpoints = @[(ip: toB.ip, port: toB.port)]
  let pex = encodePexMessage(endpoints, relay.pexBuildFlags(endpoints), @[])
  await a.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: aRelay.cachedAddr,
    extName: UtPexName, extPayload: pex))
  let failed = newPeerConn(toB.ip, toB.port, a.metainfo.info.infoHash, a.peerId, a.peerEvents)
  failed.source = srcPex
  failed.state = psDisconnected
  a.setPeer(bKey, failed)
  a.halfOpenCount = 1
  await a.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: bKey))
  doAssert bKey in a.failedPeers and a.halfOpenCount == 0
  if path in {direct, earlyInbound, delayedAccept}: a.config.maxPeers = 2
  a.scheduleHolepunches(epochTime())
  doAssert a.hp.attempts == 1
  if path in {direct, earlyInbound, delayedAccept}:
    # Another source arrives while the relay is preparing CONNECT. Leave
    # that candidate queued and admit the actual target into the last slot.
    doAssert a.queuePeerIfNeeded("127.0.0.2", 7011, srcManual)
    doAssert a.nextDial() < 0
    let stolen = await a.addPeer("127.0.0.2", 7011, srcManual)
    doAssert not stolen and a.halfOpenCount == 0 and a.pendingPeers.len == 1
    let tcp = newBufferStream()
    a.handleIncomingPeer(tcp, toB.ip, toB.port, ptTcp)
    doAssert tcp.closed and bKey notin a.peers
  await relay.deliver(toA, aRelay.take())
  let requestA = toA.take()
  let requestB = toB.take()
  doAssert requestA == connectMsg(toB.ip, toB.port)
  doAssert requestB == connectMsg(toA.ip, toA.port)
  let acceptA = if path == delayedAccept: nil else: a.utpAcceptLoop()
  let acceptB = b.utpAcceptLoop()
  let eventsA = a.eventLoop()
  let eventsB = b.eventLoop()
  if path == lateInvitation:
    # A forwarded port can admit the actual uTP connection before the
    # relay's TCP stream delivers CONNECT to the responding peer.
    b.config.maxPeers = 2
    a.utpMgr.start()
    b.utpMgr.start()
    await a.deliver(aRelay, requestA)
    await b.waitForHandshake(aKey)
    await lock(b.mtx)
    try:
      let accepted = b.peers[aKey]
      doAssert accepted.source == srcIncoming and not b.hasPeerSlot
      doAssert b.hp.attempts == 0 and b.hp.successes == 0
      await b.deliver(bRelay, requestB)
      doAssert b.peers[aKey] == accepted
      doAssert accepted.source == srcHolepunch and accepted.inbound
      await b.deliver(bRelay, requestB)
    finally:
      unlock(b.mtx)
  elif path == earlyInbound:
    # The target gets CONNECT first. Its uTP SYN can claim the held slot
    # without waiting for a matching invitation on our control connection.
    a.utpMgr.start()
    b.utpMgr.start()
    await b.deliver(bRelay, requestB)
    await a.waitForHandshake(bKey)
    await lock(a.mtx)
    try:
      let accepted = a.peers[bKey]
      doAssert accepted.source == srcIncoming and accepted.inbound and a.hp.successes == 0
      doAssert a.rendezvousSlots.len == 0 and not a.hasPeerSlot
      await a.deliver(aRelay, requestA)
      doAssert a.peers[bKey] == accepted and accepted.source == srcHolepunch
    finally:
      unlock(a.mtx)
  elif path in {joinOutbound, incomingWins}:
    # Between RENDEZVOUS and CONNECT an independent route starts dialing
    # the exact endpoint. No free slot remains for a second connection.
    a.config.maxPeers = 2
    let started = await a.addPeer(toB.ip, toB.port, srcTracker, bypassBackoff = true)
    doAssert started and not a.hasPeerSlot
    let dial = a.peers[bKey]
    while not dial.dialingUtp: await cpsSleep(1)
    doAssert not dial.inbound and dial.source == srcTracker
    if path == joinOutbound:
      await a.deliver(aRelay, requestA)
      await a.deliver(aRelay, requestA)
      doAssert dial.matchedConnect and dial.source == srcTracker
      doAssert a.hp.isInFlight(bKey) and a.hp.attempts == 1 and a.hp.successes == 0
    await b.deliver(bRelay, requestB)
    a.utpMgr.start()
    b.utpMgr.start()
  elif path in {direct, delayedAccept}:
    # Queue both real uTP dials before giving the reactor a chance to read.
    let startA = a.deliver(aRelay, requestA)
    let startB = b.deliver(bRelay, requestB)
    await startA
    await startB
    doAssert bKey in a.peers and a.rendezvousSlots.len == 0
    doAssert not a.hasPeerSlot and a.pendingPeers.len == 1
    let dial = a.peers[bKey]
    a.utpMgr.start()
    b.utpMgr.start()
    if path == delayedAccept:
      # The explicit BEP 55 attempt can also lose the SYN election.
      # Let its disconnect drain before handing off the accepted stream.
      let accepted = await a.utpMgr.utpAccept()
      while bKey in a.peers: await cpsSleep(1)
      await lock(a.mtx)
      try:
        doAssert dial.source == srcHolepunch and dial.yieldedToIncoming
        doAssert a.rendezvousSlots.len == 1 and a.nextDial() < 0
        doAssert a.halfOpenCount == 0 and a.canAdmitPeer(bKey, incoming = true)
        for event in a.recentPeerEvents():
          doAssert event.generation != dial.connGeneration
        a.handleIncomingPeer(accepted.AsyncStream, accepted.remoteIp, accepted.remotePort.uint16, ptUtp)
        doAssert a.peers[bKey].inbound and a.rendezvousSlots.len == 0
      finally:
        unlock(a.mtx)
  else:
    a.utpMgr.start()
    b.utpMgr.start()
    let early = if path == delayB: sideA else: sideB
    if early == sideA: await a.deliver(aRelay, requestA)
    else: await b.deliver(bRelay, requestB)
    # Wait until the first SYN hit the closed mapping.
    while pair.filtered[early].load() == 0: await cpsSleep(1)
    await cpsSleep(25)
    doAssert a.hp.successes == 0 and b.hp.successes == 0
    if early == sideA: await b.deliver(bRelay, requestB)
    else: await a.deliver(aRelay, requestA)
  await a.waitForHandshake(bKey)
  await b.waitForHandshake(aKey)
  if path == incomingWins:
    let incomingWinner = a.peers[bKey]
    doAssert incomingWinner.source == srcIncoming and incomingWinner.introducedBy.len == 0
    await a.deliver(aRelay, requestA)
    doAssert a.peers[bKey] == incomingWinner and incomingWinner.source == srcHolepunch
  if path in {joinOutbound, incomingWins}:
    doAssert a.peers[bKey].inbound == (path == incomingWins)
    doAssert not a.peers[bKey].matchedConnect
    doAssert bKey notin a.failedPeers and a.failedIps[toB.ip].count == 1
  if path == lateInvitation:
    doAssert (b.pexBuildFlags(@[(toA.ip, toA.port)])[0] and uint8(pexOutgoing)) == 0
    doAssert (a.pexBuildFlags(endpoints)[0] and uint8(pexOutgoing)) != 0
  doAssert a.hp.successes == 1 and b.hp.successes == 1
  doAssert aRelay.relayedConnections == 1 and bRelay.relayedConnections == 1
  doAssert a.hp.attempts == 1 and b.hp.attempts == 1
  doAssert a.peers[bKey].remotePeerId == b.peerId and b.peers[aKey].remotePeerId == a.peerId
  doAssert a.peers[bKey].source == srcHolepunch and b.peers[aKey].source == srcHolepunch
  doAssert a.halfOpenCount == 0 and b.halfOpenCount == 0
  doAssert a.connectedPeerCount == 2 and b.connectedPeerCount == 2
  doAssert a.utpMgr.connectionCount == 1 and b.utpMgr.connectionCount == 1
  doAssert not a.hp.isExpected(bKey) and not b.hp.isExpected(aKey)
  doAssert not a.hp.isInFlight(bKey) and not b.hp.isInFlight(aKey)
  doAssert not a.hp.isBackedOff(bKey) and not b.hp.isBackedOff(aKey)
  if path in {delayA, delayB}:
    doAssert a.peers[bKey].transport == ptUtp and a.peers[bKey].port.int == bPort
    doAssert b.peers[aKey].transport == ptUtp and b.peers[aKey].port.int == aPort
    doAssert pair.lostSyn[sideA].load() and pair.sentSyn[sideA].load() > 0
    if path == delayB:
      # B's initial SYN was lost. A's winning retry can arrive before
      # B's retransmission timer, retiring B's outbound reservation.
      doAssert pair.lostSyn[sideB].load()
    for side in Side: doAssert pair.sentData[side].load() > 0
  await a.deliver(aRelay, requestA)
  doAssert a.hp.successes == 1 and a.halfOpenCount == 0
  doAssert aRelay.relayedConnections == 1
  a.stop()
  b.stop()
  await eventsA
  await eventsB
  a.releaseTransfers()
  b.releaseTransfers()
  relay.releaseTransfers()
  a.releaseNetwork()
  b.releaseNetwork()
  if path in {delayA, delayB}:
    for side in Side:
      pair.mapped[side].close()
      doAssert pair.mapped[side].closed
  for client in [a, b]:
    doAssert client.utpMgr.udpSock.closed and client.utpMgr.connectionCount == 0
    doAssert client.peers.len == 0 and client.halfOpenCount == 0 and client.connectedPeerCount == 0
  if acceptA != nil: acceptA.cancel()
  acceptB.cancel()
  return true

proc wireRelay(): CpsFuture[bool] {.cps.} =
  var entry: TcpListener
  try:
    entry = tcpListen("::1", 0, domain = AF_INET6)
  except CatchableError:
    return false
  let inbox = tcpListen("127.0.0.1", 0)
  let relay = fixture()
  let a = fixture()
  let b = fixture()
  a.peerId[19] = 1
  b.peerId[19] = 2
  relay.peerId[19] = 3
  let port = entry.localPort().uint16
  relay.config.listenPort = inbox.localPort().uint16
  # The relay chooses different wire IDs from both endpoints.
  for name in [UtHolepunchName, UtPexName]:
    relay.localExtensions.unregisterExtension(name)
    let id = relay.localExtensions.registerExtension(name)
    doAssert id != a.localExtensions.localId(name)
  let ma = endpointManager(entry, inbox)
  let mb = endpointManager(entry, inbox)
  let ap = ma.port.uint16
  let bp = mb.port.uint16
  a.config.listenPort = ap
  b.config.listenPort = bp
  let aKey = peerKey("127.0.0.1", ap)
  let bKey = peerKey("127.0.0.1", bp)
  let eventsA = a.eventLoop()
  let eventsB = b.eventLoop()
  let eventsR = relay.eventLoop()
  let linkA = await openControl(a, relay, entry, inbox)
  let linkB = await openControl(b, relay, entry, inbox)
  while not (a.understandsRelay("::1", port) and b.understandsRelay("::1", port) and
             relay.understandsRelay("127.0.0.1", ap) and relay.understandsRelay("127.0.0.1", bp)):
    await cpsSleep(1)
  a.utpMgr = ma
  b.utpMgr = mb
  ma.start()
  mb.start()
  let acceptA = a.utpAcceptLoop()
  let acceptB = b.utpAcceptLoop()
  relay.runPexUpdate()
  while not a.hp.hasRelay(bKey) or not b.hp.hasRelay(aKey): await cpsSleep(1)
  # A direct attempt cooled down. Only scheduler timing is advanced by
  # the fixture. The three peers exchange every control frame over TCP.
  a.failedPeers[bKey] = epochTime()
  a.scheduleHolepunches(epochTime())
  doAssert a.hp.attempts == 1
  while a.hp.successes == 0 or b.hp.successes == 0: await cpsSleep(1)
  doAssert a.hp.attempts == 1 and b.hp.attempts == 1
  doAssert relay.hp.attempts == 0 and relay.hp.successes == 0
  for endpoint in [a, b]:
    let control = endpoint.peers[peerKey("::1", port)]
    doAssert control.transport == ptTcp and control.relayedConnections == 1
    doAssert control.source != srcHolepunch
  doAssert a.peers[bKey].remotePeerId == b.peerId and b.peers[aKey].remotePeerId == a.peerId
  doAssert a.peers[bKey].transport == ptUtp and b.peers[aKey].transport == ptUtp
  doAssert relay.connectedPeerCount == 2 and a.connectedPeerCount == 2 and b.connectedPeerCount == 2
  # A seeder can receive a stale PEX listing through the still-open TCP
  # introducer just after the remote uTP endpoint hangs up. Exercise the
  # real close notification and decoding path before the next scheduler tick.
  a.state = csSeeding
  b.peers[aKey].closeStream()
  while bKey in a.peers: await cpsSleep(1)
  let relayKey = peerKey("::1", port)
  doAssert relayKey in a.peers and not a.hp.hasRelay(bKey)
  let toA = relay.findConnectedPeerByEndpoint("127.0.0.1", ap)
  let again = encodePexMessage(@[(ip: "127.0.0.1", port: bp)], @[uint8(pexHolepunch)], @[])
  await toA.sendExtended(UtPexName, again)
  while not a.hp.hasRelay(bKey): await cpsSleep(1)
  let closed = epochTime()
  a.scheduleHolepunches(closed)
  doAssert a.hp.exchange.requests == 1 and not a.hp.isExpected(bKey, closed)
  doAssert not a.hp.mayRequest(bKey, relayKey, closed)
  doAssert a.hp.mayRequest(bKey, relayKey, closed + DefaultRetrySec)
  a.stop()
  b.stop()
  relay.stop()
  await eventsA
  await eventsB
  await eventsR
  a.releaseTransfers()
  b.releaseTransfers()
  relay.releaseTransfers()
  a.releaseNetwork()
  b.releaseNetwork()
  relay.releaseNetwork()
  acceptA.cancel()
  acceptB.cancel()
  entry.close()
  inbox.close()
  # Peer shutdown closes both ends of each path. Let pending forwarders
  # observe EOF before closing their local readers on older runtimes.
  let forwarding = [linkA.outbound, linkA.inbound, linkB.outbound, linkB.inbound]
  await waitAll(forwarding)
  linkA.local.close()
  linkA.upstream.close()
  linkB.local.close()
  linkB.upstream.close()
  for task in forwarding: doAssert task.finished and not task.hasError
  doAssert ma.connectionCount == 0 and mb.connectionCount == 0
  return true

when defined(testHolepunchMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
else:
  discard getEventLoop()
block relayIdentity:
  let tc = fixture()
  let relay = tc.addControl("::1", 5091)
  let direct = tc.addControl("127.0.0.1", 5092)
  relay.transport = ptTcp
  relay.connGeneration = 11
  let key = direct.cachedAddr
  tc.hp.recordAttempt(key, relay.cachedAddr, generation = relay.connGeneration)
  tc.beginHolepunch(key, relay)
  tc.hp.recordDisconnect(key, preserveAttempt = true)
  tc.beginHolepunch(key)
  tc.hp.clearExpected(key)
  doAssert tc.hp.introducer(key) == (relay.cachedAddr, 11'u32)
  inc relay.connGeneration # a replacement at this endpoint did not introduce anyone
  tc.confirmHolepunch(direct)
  doAssert tc.hp.successes == 1 and relay.relayedConnections == 0
  doAssert tc.hp.introducer(key).key.len == 0
  tc.releaseTransfers()
  tc.releaseNetwork()
  echo "PASS: crossed SYN preserves relay identity and a reconnect cannot inherit it"
block retries:
  var hp = initHolepunchState()
  hp.recordRelay("peer", "first")
  hp.recordRelay("peer", "second")
  hp.recordAttempt("peer", "first")
  hp.relayError("peer", "first", HpErrNotConnected)
  doAssert hp.hasRelay("peer") and not hp.isBackedOff("peer")
  hp.recordAttempt("peer", "second")
  hp.recordDisconnect("second")
  doAssert not hp.hasRelay("peer") and not hp.isExpected("peer")
  doAssert not hp.isBackedOff("peer")
  hp.recordAttempt("peer", "third")
  hp.markInFlight("peer")
  hp.recordDisconnect("peer", preserveAttempt = true)
  doAssert hp.isExpected("peer") and hp.isBackedOff("peer") and not hp.isInFlight("peer")
  hp.recordSuccess("peer")
  doAssert not hp.isExpected("peer") and not hp.isBackedOff("peer")
  doAssert hp.attempts == 3 and hp.successes == 1
  hp.markInFlight("invited")
  hp.markInFlight("invited")
  doAssert hp.attempts == 4
  hp.recordSuccess("invited")
  doAssert hp.attempts == 4 and hp.successes == 2
checkExtensionRegistration()
for reset in [true, false]:
  doAssert runCps(withTimeout(failedInvitation(reset), 1500))
echo "PASS: reset and timeout release the holepunch dial slot and retain distinct close reasons"
doAssert runCps(withTimeout(checkLateConnect(), 3000))
echo "PASS: late CONNECT matches only fresh inbound uTP endpoints and waits for handshake success"
doAssert runCps(withTimeout(bufferedHandshake(), 3000))
echo "PASS: delayed event delivery preserves a completed handshake, relay credit and close reason"
for beforeSyn in [false, true]:
  for ending in RelayEnd:
    doAssert runCps(withTimeout(bufferedRelayConnect(beforeSyn, ending), 4000))
echo "PASS: a negotiated CONNECT survives relay withdrawal and EOF in either uTP handshake order"
for afterEof in [false, true]:
  ignoredConnect(afterEof)
  doAssert runCps(withTimeout(answeredRequest(afterEof), 3000))
echo "PASS: an answered rendezvous keeps its exact introducer through a busy inbox and relay rotation"
echo "PASS: stale, unauthorized and unmatched relay frames do not dial, forward or claim peers"
for afterEof in [false, true]:
  for atLimit in [false, true]:
    for expired in [false, true]:
      doAssert runCps(withTimeout(earlyInboundInvite(afterEof, atLimit, expired), 3000))
echo "PASS: a fresh CONNECT survives a blocked dial or relay EOF until the matching inbound SYN"
doAssert runCps(withTimeout(throttledGreeting(), 4000))
echo "PASS: a local download grant cannot let CONNECT overtake an accepted direct greeting"
for afterEof in [false, true]:
  for beforeHandoff in [false, true]:
    for skew in [-3.0, -0.5, 0.1, 2.0]:
      doAssert runCps(withTimeout(delayedRouting(afterEof, beforeHandoff, skew), 3000))
echo "PASS: delayed routing matches only a timely SYN, including on a split TCP and UDP port"
for sameTorrent in [true, false]:
  doAssert runCps(withTimeout(sharedListenerRoute(sameTorrent), 3000))
echo "PASS: shared listener coalesces pending inbound handshakes only for the matching torrent"
for tcpAnswers in [true, false]:
  doAssert runCps(withTimeout(checkStartupTransport(tcpAnswers), 4000))
echo "PASS: staggered startup keeps one generation and a late uTP win after TCP refusal"
doAssert runCps(withTimeout(checkJoinedFallback(), 3000))
echo "PASS: wrong relay, ordinary TCP fallback and duplicates do not earn a uTP success"
doAssert runCps(withTimeout(checkUpgradeFallback(), 3000))
echo "PASS: failed uTP handshake restores the previous TCP route instead of retrying the bad transport"
for selfReply in [false, true]:
  doAssert runCps(withTimeout(checkOrdinaryOutbound(selfReply), 3000))
echo "PASS: direct uTP and a rejected self-handshake do not count as hole punches"
for assisted in [false, true]:
  doAssert runCps(withTimeout(checkDhtRace(assisted), 4000))
echo "PASS: DHT races one direct slot without PEX and credits only confirmed introductions"
for hinted in [true, false]:
  for declined in [true, false]:
    doAssert runCps(withTimeout(checkInboundRequest(hinted, declined), 4000))
echo "PASS: PEX and DHT rendezvous keep independent arrivals Incoming until CONNECT, including relay declines"
doAssert runCps(withTimeout(checkSelfInvitation(), 3000))
echo "PASS: self-handshake rejection clears the invitation and relay hints"
doAssert runCps(withTimeout(protocol(), 2000))
echo "PASS: negotiated IDs, privacy, relay endpoint and error handling"
doAssert runCps(withTimeout(relayPorts(), 2000))
echo "PASS: BEP 10 port advertisement and withdrawal drive PEX and rendezvous"
doAssert runCps(withTimeout(ownUdpEndpoint(), 2000))
echo "PASS: own UDP mapping excluded from PEX relays and both holepunch roles"
doAssert runCps(withTimeout(incremental(), 2000))
echo "PASS: partial updates preserve relays, explicit disable releases pending attempts"
doAssert runCps(withTimeout(uploadOnlyUpdates(), 2000))
echo "PASS: partial seed status follows extension messages and handshake updates in order"
doAssert runCps(withTimeout(scheduling(), 2000))
echo "PASS: fresh scheduler rounds, PEX drops, cooldown and peer caps"
checkRendezvousSlots()
echo "PASS: relay replies keep a bounded slot, allow target joins and release unrelated dials"
doAssert runCps(withTimeout(privateWhileDialing(), 2000))
echo "PASS: private metadata retires only its own dial on a shared uTP listener"
for unequal in [true, false]:
  doAssert runCps(withTimeout(simultaneous(unequal), 3000))
  echo "PASS: relay through crossed uTP SYNs and peer handshakes, unequal IDs=", unequal
for path in [delayA, delayB]:
  doAssert runCps(withTimeout(simultaneous(true, path), 5000))
  echo "PASS: translated and filtered loopback uTP with SYN loss, ", path
doAssert runCps(withTimeout(simultaneous(false, lateInvitation), 3000))
echo "PASS: a late CONNECT identifies the existing incoming uTP peer at capacity"
doAssert runCps(withTimeout(simultaneous(false, earlyInbound), 3000))
echo "PASS: an expected inbound uTP peer wins the last slot before CONNECT"
doAssert runCps(withTimeout(simultaneous(true, delayedAccept), 3000))
echo "PASS: an explicit holepunch dial preserves its slot for the winning SYN without a failure record"
for path in [joinOutbound, incomingWins]:
  doAssert runCps(withTimeout(simultaneous(true, path), 3000))
  echo "PASS: rendezvous coalesces with one real peer handshake at capacity, ", path
if runCps(withTimeout(wireRelay(), 5000)):
  echo "PASS: three clients negotiate distinct IDs and exchange PEX and BEP 55 over TCP before uTP"
  echo "PASS: seeding after uTP hangup, repeated wire PEX does not immediately reuse the introducing relay"
else:
  echo "SKIP: TCP relay fixture requires IPv6 loopback"
when defined(testHolepunchMt):
  shutdownMtRuntime(loop)
