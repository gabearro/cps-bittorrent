## Real uTP and peer handshakes over ::1. Only the relay control channels
## are in memory. No public swarm, trackers, DHT or NAT configuration.
include cps/bittorrent/client
include holepunch_fixture

const Expanded = "0:0:0:0:0:0:0:1"
type Order = enum direct, lateConnect, earlyInbound, beforeHandshake

proc fixture(id: byte): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  result = localClient(TorrentMetainfo(info: info))
  result.peerId[19] = id
  result.config.maxPeers = 2
  if id != 0:
    result.utpMgr = newUtpManager(route = NetworkRoute(bindAddress: "::1"))
    result.utpMgr.start()

proc control(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.transport = ptTcp
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17e6:ut_pexi9eee")
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc deliver(tc: TorrentClient, peer: PeerConn, msg: HolepunchMsg): CpsVoidFuture =
  tc.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: peer.cachedAddr,
    extName: UtHolepunchName, hpReceivedAt: epochTime(), extPayload: encodeHolepunchMsg(msg)))

proc take(peer: PeerConn): HolepunchMsg =
  doAssert peer.commands.len == 1
  let msg = peer.commands.recv().read()
  doAssert msg.id == msgExtended and msg.extId == 17 and msg.extPayload.len == 24
  result = decodeHolepunchMsg(msg.extPayload)
  doAssert result.addrType == AddrIPv6 and result.ip == "::1"

proc finish(tc: TorrentClient, key: string): CpsVoidFuture {.cps.} =
  for kind in [pekHandshake, pekConnected, pekExtHandshake]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind and event.peerAddr == key
    await tc.handlePeerEvent(event)
  let peer = tc.peers[key]
  doAssert peer.ip == "::1" and peer.transport == ptUtp and peer.wasConnected
  doAssert peer.extensions.supportsExtension(UtHolepunchName)
  doAssert not tc.hasPeerSlot and tc.halfOpenCount == 0 and tc.connectedPeerCount == 2

proc exchange(order: Order): CpsFuture[bool] {.cps.} =
  let a = fixture(1)
  let b = fixture(2)
  let relay = fixture(0)
  # In-memory control labels must differ from the target IP because the
  # scheduler allows only one dial per IP. No IPv4 socket is opened.
  let ar = a.control("127.0.0.1", 7001)
  let br = b.control("127.0.0.1", 7001)
  let ra = relay.control(Expanded, a.utpMgr.port.uint16)
  let rb = relay.control("::1", b.utpMgr.port.uint16)
  let keyA = ra.cachedAddr
  let keyB = rb.cachedAddr
  doAssert keyA == "[::1]:" & $ra.port and keyB == "[::1]:" & $rb.port
  let endpoints = @[(ip: Expanded, port: rb.port)]
  let flags = relay.pexBuildFlags(endpoints)
  doAssert (flags[0] and uint8(pexHolepunch)) != 0
  let pex = encodePexMessage([], [], [], endpoints, flags)
  await a.handlePeerEvent(PeerEvent(kind: pekExtMessage, peerAddr: ar.cachedAddr,
    extName: UtPexName, extPayload: pex))
  doAssert a.hp.hasRelay(keyB) and a.hp.attempts == 0
  var toA, toB: HolepunchMsg
  if order == direct:
    # A PEX hint, handshake support or a successful uTP connection alone
    # must leave the ordinary discovery source intact.
    let started = await a.addPeer(Expanded, rb.port, srcPex, flags[0])
    doAssert started
    # The direct SYN races an introduction. Withhold the relay reply
    # until after both handshakes so the direct connection wins.
    doAssert ar.take() == rendezvousMsg(rb.ip, rb.port)
    doAssert a.hp.attempts == 1 and a.rendezvousSlots.len == 0
  else:
    a.scheduleHolepunches(epochTime())
    doAssert a.hp.attempts == 1 and a.rendezvousSlots.len == 1
    doAssert not a.canAdmitPeer(peerKey("::1", 7002))
    let request = ar.take()
    doAssert request == rendezvousMsg(rb.ip, rb.port)
    await relay.deliver(ra, request)
    toA = ra.take()
    toB = rb.take()
    doAssert toA == connectMsg(rb.ip, rb.port) and toB == connectMsg(ra.ip, ra.port)
    if order == earlyInbound: await b.deliver(br, toB)
    else: await a.deliver(ar, toA)
  let receiver = if order == earlyInbound: a else: b
  let incoming = await receiver.utpMgr.utpAccept()
  doAssert incoming.remoteIp == "::1"
  let host = if order == earlyInbound: Expanded
             elif order == beforeHandshake: "[" & Expanded & "]"
             else: incoming.remoteIp
  receiver.handleIncomingPeer(incoming.AsyncStream, host, incoming.remotePort.uint16, ptUtp)
  let accepted = receiver.peers[peerKey("::1", incoming.remotePort.uint16)]
  doAssert accepted.inbound and not receiver.hasPeerSlot
  doAssert receiver.hp.successes == 0 and receiver.rendezvousSlots.len == 0
  if order == beforeHandshake:
    doAssert accepted.source == srcIncoming
    await b.deliver(br, toB)
    doAssert b.hp.successes == 0 and br.relayedConnections == 0
  await a.finish(keyB)
  await b.finish(keyA)
  doAssert a.peers[keyB].remotePeerId == b.peerId and b.peers[keyA].remotePeerId == a.peerId
  if order == direct:
    doAssert accepted.source == srcIncoming and a.peers[keyB].source == srcPex
    # Wrong UDP port, expired arrival and an unrelated outbound dial.
    await b.deliver(br, connectMsg(Expanded, 7002))
    doAssert accepted.incomingSynAt == incoming.incomingSynAt and accepted.incomingSynAt > 0
    # Routing completed recently but this SYN is already outside the
    # introduction window. The relay predates both and is still active.
    accepted.incomingSynAt -= DefaultExpectedSec + 1
    br.connectedAt = accepted.incomingSynAt - 1
    await b.deliver(br, connectMsg(Expanded, ra.port))
    await a.deliver(ar, connectMsg(Expanded, rb.port))
    doAssert accepted.source == srcIncoming and a.peers[keyB].source == srcPex
    doAssert a.hp.attempts == 1 and b.hp.attempts == 0
    doAssert not a.hp.isExpected(keyB) and not a.hp.isInFlight(keyB)
    doAssert a.hp.successes == 0 and b.hp.successes == 0
    doAssert ar.relayedConnections == 0 and br.relayedConnections == 0
  else:
    if order == lateConnect:
      doAssert accepted.source == srcIncoming and b.hp.successes == 0
    if order == earlyInbound:
      doAssert accepted.source == srcIncoming and a.hp.successes == 0 and a.hp.needsConfirmation(keyB)
    # Delivery after the handshake (or a duplicate) needs no extra slot.
    await a.deliver(ar, toA)
    await b.deliver(br, toB)
    await b.deliver(br, toB)
    doAssert accepted.inbound and accepted.source == srcHolepunch
    doAssert a.peers[keyB].source == srcHolepunch and b.peers[keyA].source == srcHolepunch
    doAssert a.peers[keyB].introducedBy == ar.cachedAddr and b.peers[keyA].introducedBy == br.cachedAddr
    doAssert a.hp.attempts == 1 and b.hp.attempts == 1 and a.hp.successes == 1 and b.hp.successes == 1
    doAssert ar.relayedConnections == 1 and br.relayedConnections == 1
    doAssert not a.hp.isExpected(keyB) and not b.hp.isExpected(keyA)
    doAssert not a.hp.isInFlight(keyB) and not b.hp.isInFlight(keyA)
  a.releaseTransfers()
  b.releaseTransfers()
  relay.releaseTransfers()
  a.releaseNetwork()
  b.releaseNetwork()
  return true

proc expandedDial(): CpsFuture[bool] {.cps.} =
  # A directly used uTP manager must match a compressed STATE reply to
  # an expanded IPv6 destination even without the peer client's formatting.
  let a = newUtpManager(route = NetworkRoute(bindAddress: "::1"))
  let b = newUtpManager(route = NetworkRoute(bindAddress: "::1"))
  try:
    a.start()
    b.start()
    let outgoing = await a.utpConnect(Expanded, b.port, 1000)
    let incoming = await b.utpAccept()
    doAssert outgoing.remoteIp == "::1" and incoming.remoteIp == "::1"
    await outgoing.AsyncStream.write("ok")
    let payload = await readExactRaw(incoming.AsyncStream, 2)
    doAssert payload == "ok"
    outgoing.AsyncStream.close()
    incoming.AsyncStream.close()
  finally:
    a.close()
    b.close()
  return true

proc ipv6Available(): bool =
  var sock: UdpSocket
  try:
    sock = newUdpSocket(AF_INET6)
    sock.bindAddr("::1", 0)
    result = true
  except CatchableError: discard
  finally:
    if sock != nil: sock.close()

when defined(testHolepunchMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
if ipv6Available():
  for order in Order:
    doAssert runCps(withTimeout(exchange(order), 4000))
    echo "PASS: IPv6 uTP and BEP 55 source attribution, ", order
  doAssert runCps(withTimeout(expandedDial(), 3000))
  echo "PASS: expanded IPv6 uTP dial matches compressed return traffic"
else:
  echo "SKIP: IPv6 loopback unavailable"
when defined(testHolepunchMt):
  shutdownMtRuntime(loop)
