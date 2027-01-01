## Service-level BEP 32, 33, 43, 44 and 51 coverage. Only loopback sockets,
## no public routing, bootstrap names, trackers or persistent files.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import cps/io/buffered

const loopback = "127.0.0.1"

proc knownId(n: int): NodeId =
  result[0] = 127
  result[^1] = n.byte

proc intakeMagnet(): TorrentClient =
  let config = ClientConfig(enableDht: true, maxPeers: 1)
  result = newMagnetClient(knownId(3), @[], config = config)
  result.state = csDownloading
  doAssert result.dhtActive

proc checkDhtIntake() =
  let v4 = (ip: "198.51.100.15", port: 0x1234'u16)
  let v6 = (ip: "2001:db8::1", port: 0xdead'u16)
  let packed6 = encodeCompactPeers6(@[v6, (ip: "2001:db8::2", port: 65535'u16)])
  let packet = decode(encodeGetPeersResponse("tx", knownId(1), "", @[v4, v6]))
  packet["r"]["values"].listVal.add(bStr(packed6))
  packet["r"]["values"].listVal.add(bStr(encodeCompactPeers(@[v4, v4])))
  doAssert decodeDhtMessage(encode(packet)).values == @[v4, v6]
  packet["r"]["values6"] = bList(bStr(packed6))
  doAssert decodeDhtMessage(encode(packet)).values == @[v4, v6] & decodeCompactPeers6(packed6)

  # Four repeated answers can fill the raw 200-entry cap before the
  # first fresh contact. Only actual admissions count against a limit.
  let tc = intakeMagnet()
  let lookup = DhtLookup()
  var answers: seq[DhtAnswer]
  var stale: seq[CompactPeer]
  for i in 1..50:
    let address = "192.0.2." & $i
    stale.add((address, 6881'u16))
    tc.failedPeers[peerKey(address, 6881)] = epochTime()
  for i in 1..4:
    answers.add(DhtAnswer(message: decodeDhtMessage(
      encodeGetPeersResponse("tx", knownId(i), "", stale))))
  let blocked = (ip: "192.0.2.200", port: 6881'u16)
  tc.failedIps[blocked.ip] = (count: IpFailThreshold, lastFail: epochTime())
  let node = CompactNodeInfo(id: knownId(42), ip: "192.0.2.201", port: 6882)
  answers.add(DhtAnswer(message: decodeDhtMessage(
    encodeGetPeersResponse("tx", knownId(5), "", @[blocked, v4, v4]))))
  answers.add(DhtAnswer(message: decodeDhtMessage(
    encodeGetPeersResponse("tx", knownId(6), "", @[v6, v4], @[node]))))
  doAssert tc.consumeAnswers(lookup, answers, srPrimary, 1) == 1
  doAssert tc.pendingPeers.len == 1 and peerKey(v4.ip, v4.port) in tc.pendingPeerKeys
  doAssert lookup.candidates.len == 1 and lookup.candidates[0].ip == node.ip
  doAssert tc.consumeAnswers(lookup, answers, srPrimary, MaxPendingPeers) == 1
  doAssert tc.pendingPeers.len == 2 and peerKey(v6.ip, v6.port) in tc.pendingPeerKeys
  doAssert peerKey(node.ip, node.port) notin tc.pendingPeerKeys
  doAssert tc.consumeAnswers(lookup, answers, srPrimary, MaxPendingPeers) == 0
  tc.failedIps[blocked.ip].lastFail -= IpFailBackoffSec
  doAssert tc.consumeAnswers(lookup, answers, srPrimary, MaxPendingPeers) == 1
  doAssert peerKey(blocked.ip, blocked.port) in tc.pendingPeerKeys
  tc.stop()
  tc.releaseTransfers()
  echo "PASS: DHT mixed-family endpoints, bounded intake, retry cooldown and referrals"

proc checkV1MetadataSlot() =
  for advertised in [false, true]:
    let tc = intakeMagnet()
    let p = newPeerConn("192.0.2.1", 6881, tc.metainfo.info.infoHash,
      tc.peerId, tc.peerEvents, tc.localExtensions)
    p.state = psActive
    p.wasConnected = true
    tc.setPeer(p.cachedAddr, p)
    tc.connectedPeerCount = 1
    doAssert not tc.hasAlternate and not tc.hasPeerSlot
    doAssert tc.queuePeerIfNeeded("192.0.2.2", 6882, srcDht)
    doAssert tc.nextDial() < 0 and not p.commands.isClosed
    p.connectedAt -= MetadataTimeoutSec
    tc.config.maxPeers = 2
    doAssert tc.nextDial() == 0 and not p.commands.isClosed
    tc.halfOpenCount = 1
    doAssert tc.nextDial() < 0 and not p.commands.isClosed
    tc.halfOpenCount = 0
    tc.config.maxPeers = 1
    tc.metadataProbe = true
    doAssert tc.nextDial() < 0 and not p.commands.isClosed
    tc.metadataProbe = false
    if advertised:
      tc.metadataWindow.updateMetadataSource(p.cachedAddr, 1, 2000)
      doAssert tc.nextDial() < 0 and not p.commands.isClosed
      let start = epochTime()
      tc.requestMetadata(start)
      doAssert tc.metadataWindow.pending.len == 1
      doAssert tc.nextDial() < 0 and not p.commands.isClosed
      tc.refreshRequests(start + MetadataTimeoutSec)
      doAssert tc.metadataWindow.pending.len == 0
    doAssert tc.nextDial() < 0 and p.commands.isClosed and not tc.hasPeerSlot
    tc.releasePeerSlot(p.cachedAddr)
    doAssert tc.nextPeer(tc.nextDial()).port == 6882
    tc.stop()
    tc.releaseTransfers()
  echo "PASS: v1 magnet rotates missing or timed-out BEP 9 sources under slot pressure"

proc rootNode(service: DhtService): DhtNode =
  DhtNode(id: service.dhtIdentity(), ip: service.bindAddress,
          port: service.dhtSock.localPort.uint16)

proc subscriber(): CpsVoidFuture =
  result = newCpsVoidFuture()
  result.ensureShared()

proc closeSubscription(service: DhtService, stop: CpsVoidFuture): CpsVoidFuture {.cps.} =
  if not stop.finished: stop.complete()
  await service.leaveDht(stop)
  await service.shutdown()
  let health = service.dhtHealth()
  doAssert not health.ready and health.pending == 0
  doAssert health.storedSwarms == 0 and health.storedItems == 0
  doAssert service.slots.availablePermits == DhtConcurrentRounds
  doAssert service.portWorker == nil and service.portHints == nil and service.boundPort == 0

proc routingChecks() =
  let service = newDhtService()
  let now = epochTime()
  let own = knownId(1)
  let allBits = decodeHandshake(encodeHandshake(own, own, upgradeV2 = true, supportDht = true))
  doAssert allBits.supportsDht and allBits.supportsUpgrade and allBits.supportsExtensions
  doAssert (allBits.reserved[7] and 0x04) != 0
  for badPort in ["\x09\x12", "\x09\x12\x34\x56"]:
    var refused = false
    try:
      discard decodeMessage(badPort)
    except ValueError:
      refused = true
    doAssert refused
  let dormant = DhtNode(id: knownId(2), ip: "192.0.2.2", port: 6881, lastSeen: now)
  discard service.dhtRoutingTable.addNode(dormant)
  service.ready.complete()
  service.recordBootstrap(true)
  doAssert service.needsBootstrap(now)
  for n in 3..10:
    discard service.dhtAddNode(DhtNode(id: knownId(n), ip: "192.0.2." & $n, port: 6881, lastSeen: now))
  discard service.dhtAddNode(DhtNode(id: knownId(251), ip: "2001:db8::1", port: 6881, lastSeen: now))
  doAssert not service.needsBootstrap(now) and service.needsBootstrap(now + 301)
  service.recordBootstrap(false)
  doAssert service.needsBootstrap(now) and not service.dhtHealth().ready
  service.recordBootstrap(true)
  doAssert service.requestBothFamilies(dqFindNode, now)
  doAssert not service.requestBothFamilies(dqGetPeers, now + 1)
  doAssert service.requestBothFamilies(dqGetPeers, now + 301)
  doAssert not service.requestBothFamilies(dqGetPeers, now + 302)
  let health = service.dhtHealth()
  doAssert health.nodes4 > 0 and health.nodes6 == 1
  let shortlist = service.dhtFindClosest(own, DhtIterativeWidth)
  var found6 = false
  for contact in shortlist:
    if isIpv6(contact.ip): found6 = true
  doAssert found6
  # Consume mixed-family prefixes, then take the remaining contacts outright.
  let lookup = DhtLookup()
  for n in 1..5:
    let ip = if n == 5: "2001:db8::5" else: "192.0.2." & $n
    lookup.candidates.add(DhtNode(id: knownId(n), ip: ip, port: 6881))
  let first = lookup.nextCandidates(knownId(0), 2)
  let rest = lookup.nextCandidates(knownId(0), 3)
  doAssert lookup.candidates.len == 0 and lookup.nextCandidates(knownId(0)).len == 0
  doAssert first.len == 2 and first[0].ip == "192.0.2.1" and first[1].ip == "2001:db8::5"
  doAssert rest.len == 3
  for i, node in rest: doAssert node.ip == "192.0.2." & $(i + 2)
  let query = decodeDhtMessage(encodeFindNodeQuery("a", own, own))
  let legacy = decode(service.queryReply(query, "192.0.2.1", 6881))["r"]
  doAssert "nodes" in legacy and "nodes6" notin legacy
  let ipv6 = decode(service.queryReply(query, "2001:db8::2", 6881))["r"]
  doAssert "nodes6" in ipv6 and "nodes" notin ipv6
  let dual = decodeDhtMessage(encodeFindNodeQuery("b", own, own, dualStack = true))
  let wanted = decode(service.queryReply(dual, "192.0.2.1", 6881))["r"]
  doAssert "nodes" in wanted and "nodes6" in wanted
  for i in 1..100: service.dhtPeerStore.addPeer(own, "2001:db8::" & i.toHex(4), 7681)
  let scrape = decodeDhtMessage(encodeGetPeersQuery("c", own, own, scrape = true, dualStack = true))
  let response = service.queryReply(scrape, "2001:db8::2", 6881)
  doAssert response.len <= DhtPacketLimit
  let fields = decode(response)["r"]
  doAssert "values" in fields and "values6" notin fields
  for value in fields["values"].listVal: doAssert value.strVal.len == 18
  doAssert fields["BFsd"].strVal.len == 256 and fields["BFpe"].strVal.len == 256
  let v4 = decodeDhtMessage(service.queryReply(scrape, "192.0.2.1", 6881))
  doAssert v4.values.len == 0
  for packet in [encodePingQuery("t", own, true), encodeFindNodeQuery("t", own, own, true),
                 encodeGetPeersQuery("t", own, own, readOnly = true),
                 encodeGetItemQuery("t", own, own, readOnly = true),
                 encodeSampleQuery("t", own, own, readOnly = true)]:
    let decoded = decode(packet)
    doAssert decoded["ro"].intVal == 1 and "ro" notin decoded["a"]
  service.sampleCooldown["old pending"] = Inf
  service.sampleCooldown["cooldown"] = now + 600
  service.dhtCleanup()
  doAssert "old pending" notin service.sampleCooldown
  doAssert not service.claimSample("cooldown")
  for i in 0 ..< DhtHintHistory: doAssert service.claimPortHint($i, now)
  doAssert not service.claimPortHint("overflow", now)
  doAssert service.claimPortHint("next", now + DhtHintLifetime)
  echo "PASS: stale routing recovery, dual-stack shortlists, want families and scrape packet bounds"

proc sampleInterval(service: DhtService): CpsVoidFuture {.cps.} =
  let socket = newUdpSocket()
  socket.bindAddr(loopback, 0)
  try:
    let node = DhtNode(id: knownId(5), ip: loopback, port: socket.localPort.uint16)
    let target = knownId(7)
    let operation = service.sampleDhtInfohashes(node, target)
    let packet = await socket.recvFrom(4096)
    let query = decodeDhtMessage(packet.data)
    doAssert query.queryType == "sample_infohashes" and query.targetId == target
    let response = encodeSampleResponse(query.transactionId, node.id,
      DhtSamples(supported: true, interval: 600, total: 3, hashes: @[knownId(8)]))
    doAssert socket.trySendToAddr(response, packet.address, packet.port)
    let first = await operation
    doAssert first.supported and first.total == 3 and first.hashes == @[knownId(8)]
    let again = await service.sampleDhtInfohashes(node, knownId(9))
    doAssert not again.supported and service.dhtHealth().pending == 0
  finally:
    socket.close()
  echo "PASS: explicit one-node samples honor the response interval across targets"

proc checkPublications(consumer, server: DhtService): CpsVoidFuture {.cps.} =
  let item = immutableDhtItem(bStr(repeat('x', 996)))
  let immutable = await consumer.putDhtItem(item)
  doAssert immutable.stored == 1
  let fetched = await consumer.getDhtItem(item.dhtItemTarget)
  doAssert fetched.item == item
  let seed = repeat('b', 32)
  let first = signedDhtItem(bDict({"name": bStr("demo")}.toTable), seed, 10, "channel")
  let second = signedDhtItem(bList(bInt(17)), seed, 11, first.salt)
  let added = await consumer.putDhtItem(first)
  doAssert added.stored == 1
  let target = first.dhtItemTarget
  let wrongSalt = await consumer.getDhtItem(target)
  doAssert wrongSalt.item.encoded.len == 0 and wrongSalt.errorCode == 206
  let current = await consumer.getDhtItem(target, first.salt)
  doAssert current.item == first
  let stale = await consumer.getDhtItem(target, first.salt, 10)
  doAssert stale.item.encoded.len == 0 and stale.responses == 1
  let mismatch = await consumer.putDhtItem(second, cas = 9)
  doAssert mismatch.stored == 0 and mismatch.errorCode == 301
  let update = await consumer.putDhtItem(second, cas = 10)
  doAssert update.stored == 1
  let downgrade = await consumer.putDhtItem(first)
  doAssert downgrade.stored == 0 and downgrade.errorCode == 302
  let latest = await consumer.getDhtItem(target, first.salt)
  doAssert latest.item == second
  doAssert server.dhtHealth().storedItems == 2
  let badToken = decodeDhtMessage(encodePutItemQuery("bad", knownId(25), second, "invalid"))
  doAssert decodeDhtMessage(server.queryReply(badToken, loopback, 6881)).errorCode == 203
  echo "PASS: real KRPC token exchange, 1000-byte value, Ed25519 verification, CAS and sequence checks"

proc checkReadOnly(server: DhtService): CpsVoidFuture {.cps.} =
  let reader = newDhtService(bootstrapNodes = @[server.rootNode()], bindAddress = loopback,
                             readOnly = true)
  let stopped = subscriber()
  let ok = await reader.joinDht(stopped)
  doAssert ok
  try:
    await reader.ready
    let health = reader.dhtHealth()
    doAssert health.readOnly and health.bootstrapAttempts == 1 and health.lastResponse > 0
    let item = immutableDhtItem(bStr(repeat('x', 996)))
    let rejected = await reader.putDhtItem(item)
    doAssert rejected.stored == 0
    let live = await reader.getDhtItem(item.dhtItemTarget)
    doAssert live.item == item
    for node in server.dhtFindClosest(reader.dhtIdentity(), K):
      doAssert node.id != reader.dhtIdentity()
    let ignored = await server.dhtRound(@[reader.rootNode()], dqPing, knownId(4), server.stopSignal)
    doAssert ignored.len == 0
  finally:
    await reader.closeSubscription(stopped)
  echo "PASS: read-only node still fetches items, publishes nothing, ignores queries and stays out of routes"

proc testSwarm(consumer, server: DhtService): CpsVoidFuture {.cps.} =
  let swarm = knownId(51)
  var config = defaultConfig()
  config.sharedDht = consumer
  config.listenPort = 6901
  let client = newMagnetClient(swarm, @[], config = config)
  client.state = csSeeding
  withSpinLock(server.dhtSpinLock):
    server.dhtPeerStore.addPeer(swarm, loopback, 6900)
    server.dhtPeerStore.addPeer(swarm, "::1", 6900, seed = true)
  let found = await client.dhtIterativeGetPeers(swarm)
  let estimate = client.dhtScrape()
  doAssert found == 0 and estimate.responses == 1 and estimate.peers == 1 and estimate.seeds == 1
  let now = epochTime()
  doAssert not client.needsDhtScrape(swarm, now)
  doAssert client.needsDhtScrape(swarm, now + 121)
  client.noteScrape("offline", ScrapeInfo(complete: 2), "", now, now, delay = 300)
  doAssert not client.needsDhtScrape(swarm, now + 121)
  doAssert client.needsDhtScrape(swarm, now + 301)
  client.dhtFilterTimes[srPrimary] = now - 601
  doAssert client.dhtScrape().responses == 0
  var announced = false
  for tick in 0..50:
    withSpinLock(server.dhtSpinLock):
      announced = server.dhtPeerStore.getPeers(swarm, true).len == 0
    if announced: break
    await cpsSleep(10)
  doAssert announced
  let sample = await consumer.sampleDhtInfohashes(server.rootNode(), knownId(84))
  doAssert sample.supported and sample.total == 1 and sample.hashes == @[swarm]
  client.isPrivate = true
  client.applyPrivateProtocolGating()
  doAssert client.dhtScrape().responses == 0 and client.dhtHealth().nodes4 == 0
  doAssert consumer.dhtHealth().nodes4 == 1
  client.stop()
  echo "PASS: piggybacked scrape, seed announcement, bounded sampling and private gating"

proc exercise(family: string): CpsVoidFuture {.cps.} =
  let server = newDhtService(bindAddress = family)
  let serving = subscriber()
  let active = await server.joinDht(serving)
  if family == "::1" and not active:
    echo "SKIP: IPv6 loopback unavailable"
    return
  doAssert active
  let consumer = newDhtService(bootstrapNodes = @[server.rootNode()], bindAddress = family)
  var dormant: UdpSocket
  if family == loopback:
    # A cached endpoint which has already failed once never replies.
    # The same bootstrap pass must fall through to the configured root.
    dormant = newUdpSocket()
    dormant.bindAddr(loopback, 0)
    discard consumer.dhtAddNode(DhtNode(id: knownId(11), ip: loopback,
      port: dormant.localPort.uint16, lastSeen: epochTime() - 90, failCount: 1))
  let stop = subscriber()
  let ok = await consumer.joinDht(stop)
  doAssert ok
  try:
    await consumer.ready
    let health = consumer.dhtHealth()
    doAssert health.ready and health.bootstrapAttempts == 1 and health.bootstrapFailures == 0
    if family == "::1":
      doAssert health.nodes6 == 1 and health.nodes4 == 0
      let sample = await consumer.sampleDhtInfohashes(server.rootNode(), knownId(72))
      doAssert sample.supported and sample.hashes.len == 0
      echo "PASS: IPv6-only service bootstrap and empty sample over loopback"
    else:
      await testSwarm(consumer, server)
      await checkPublications(consumer, server)
      await sampleInterval(consumer)
      await checkReadOnly(server)
  finally:
    if dormant != nil: dormant.close()
    await consumer.closeSubscription(stop)
    await server.closeSubscription(serving)

proc portClient(service: DhtService): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    infoHash: knownId(47), files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  var config = defaultConfig()
  config.enableUtp = false
  config.listenPort = 0
  config.encryptionMode = emPreferPlaintext
  config.sharedDht = service
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.state = csDownloading

proc receivePortEvent(client: TorrentClient, expected: PeerEventKind): CpsVoidFuture {.cps.} =
  let event = await client.peerEvents.recv()
  doAssert event.kind == expected
  await client.handlePeerEvent(event)

proc exchangePorts(service: DhtService, router: UdpSocket, inbound: bool): CpsVoidFuture {.cps.} =
  let client = service.portClient()
  let listener = tcpListen(loopback, 0)
  let endpoint = listener.localPort.uint16
  var remote: AsyncStream
  try:
    if inbound:
      let outgoing = await tcpConnect(loopback, endpoint.int)
      remote = outgoing.AsyncStream
      let incoming = await listener.accept()
      client.handleIncomingPeer(incoming.AsyncStream, loopback, endpoint)
    else:
      let acceptedDial = await client.addPeer(loopback, endpoint)
      doAssert acceptedDial
      let accepted = await listener.accept()
      remote = accepted.AsyncStream
    let peer = client.peers[peerKey(loopback, endpoint)]
    let reader = newBufferedReader(remote, 4096)
    await remote.write(encodeHandshake(peer.infoHash, knownId(70),
                                       supportExtensions = false, supportDht = true))
    await client.receivePortEvent(pekHandshake)
    await client.receivePortEvent(pekConnected)
    let handshake = await reader.readExact(HandshakeLength)
    doAssert decodeHandshake(handshake).supportsDht and peer.peerSupportsDht
    let expected = encodeMessage(haveNoneMsg()) & encodeMessage(portMsg(service.boundPort))
    let messages = await reader.readExact(expected.len)
    doAssert messages == expected and peer.localDhtPort == service.dhtSock.localPort.uint16
    await remote.write(encodeMessage(portMsg(0)) & encodeMessage(portMsg(router.localPort.uint16)) &
                       encodeMessage(portMsg(service.boundPort)))
    await client.receivePortEvent(pekPort)
    doAssert not peer.receivedDhtPort
    await client.receivePortEvent(pekPort)
    await client.receivePortEvent(pekPort)
    doAssert peer.receivedDhtPort
    if inbound:
      let packet = await router.recvFrom(4096)
      doAssert packet.port == service.boundPort.int and service.dhtNodeCount == 0
      let request = decodeDhtMessage(packet.data)
      doAssert request.isQuery and request.queryType == "ping"
      let reply = encodePingResponse(request.transactionId, knownId(8))
      doAssert router.trySendToAddr(reply, loopback, packet.port)
      await service.ready
      doAssert service.dhtNodeCount == 1 and service.dhtHealth().ready
    doAssert not service.claimPortHint(peerKey(loopback, router.localPort.uint16), epochTime())
    let hint = DhtPortHint(peer: peer, stopped: client.dhtStop)
    doAssert hint.hintActive()
    client.isPrivate = true
    client.applyPrivateProtocolGating()
    doAssert not hint.hintActive() and client.currentDhtPort(loopback) == 0
  finally:
    if remote != nil: remote.close()
    listener.close()
    client.stop()
    client.releaseTransfers()

proc cancelPortHint(service: DhtService): CpsVoidFuture {.cps.} =
  # Exhaust the shared permits, then revoke discovery on a queued hint.
  # No UDP transaction should start after the permit becomes available.
  let client = service.portClient()
  let sink = newUdpSocket()
  sink.bindAddr(loopback, 0)
  let peer = newPeerConn(loopback, 7554, knownId(47), client.peerId, client.peerEvents)
  peer.state = psActive
  peer.wasConnected = true
  peer.localDhtPort = client.currentDhtPort(loopback)
  let before = service.dhtTransIdCounter
  for i in 0 ..< DhtConcurrentRounds:
    await service.slots.acquire()
  try:
    client.offerDhtPort(peer, sink.localPort.uint16)
    doAssert not peer.receivedDhtPort
    peer.peerSupportsDht = true
    client.offerDhtPort(peer, sink.localPort.uint16)
    doAssert peer.receivedDhtPort
    await cpsSleep(20)
    client.isPrivate = true
    client.applyPrivateProtocolGating()
  finally:
    for i in 0 ..< DhtConcurrentRounds: service.slots.release()
    client.stop()
    sink.close()
  for tick in 0..50:
    if service.portHints.isEmpty and service.slots.availablePermits == DhtConcurrentRounds: break
    await cpsSleep(10)
  doAssert service.portHints.isEmpty and service.dhtTransIdCounter == before
  doAssert service.slots.availablePermits == DhtConcurrentRounds

proc portChecks(): CpsVoidFuture {.cps.} =
  let service = newDhtService(bindAddress = loopback)
  let router = newUdpSocket()
  router.bindAddr(loopback, 0)
  let stopped = subscriber()
  let joined = await service.joinDht(stopped)
  doAssert joined
  try:
    var config = defaultConfig()
    config.sharedDht = service
    let magnet = newMagnetClient(knownId(3), @[], config = config)
    magnet.state = csDownloading
    doAssert magnet.currentDhtPort(loopback) == 0
    doAssert not decodeHandshake(encodeHandshake(knownId(1), knownId(2))).supportsDht
    magnet.stop()
    await exchangePorts(service, router, true)
    await exchangePorts(service, router, false)
    await cancelPortHint(service)
  finally:
    router.close()
    await service.closeSubscription(stopped)
  echo "PASS: BEP 5 inbound/outbound handshakes, ordered PORT, shared ping, bootstrap and privacy"

const restricted = DhtFeatures(disableScrape: true, disableItems: true, disableSampleReplies: true)

proc featureReplies() =
  let sender = knownId(40)
  let target = knownId(41)
  let item = immutableDhtItem(bStr("sample"))
  for features in [DhtFeatures(), DhtFeatures(disableScrape: true), DhtFeatures(disableItems: true),
                   DhtFeatures(disableSampleReplies: true), restricted]:
    let service = newDhtService(bindAddress = loopback, features = features)
    service.generateDhtSecret()
    template reply(packet: string): DhtMessage =
      decodeDhtMessage(service.queryReply(decodeDhtMessage(packet), loopback, 6123))
    # A legacy get_peers reply still includes the token and available seeds.
    service.dhtPeerStore.addPeer(target, loopback, 6124, seed = true)
    let peers = reply(encodeGetPeersQuery("p", sender, target, scrape = true, noSeed = true))
    doAssert peers.respToken.len > 0
    doAssert peers.values.len == int(features.disableScrape)
    doAssert (peers.filters.seeds.len == 0) == features.disableScrape
    doAssert (peers.filters.peers.len == 0) == features.disableScrape
    let ack = reply(encodeAnnouncePeerQuery("a", sender, target, 6125, peers.respToken, seed = true))
    doAssert ack.errorCode == 0 and service.dhtPeerStore.getPeers(target)[0].port == 6125
    doAssert service.dhtPeerStore.getPeers(target, noSeed = true).len == int(features.disableScrape)
    let sample = reply(encodeSampleQuery("s", sender, target))
    doAssert (sample.errorCode == 204) == features.disableSampleReplies
    doAssert sample.samples.supported == not features.disableSampleReplies
    let put = reply(encodePutItemQuery("w", sender, item, peers.respToken))
    let get = reply(encodeGetItemQuery("r", sender, item.dhtItemTarget()))
    if features.disableItems:
      doAssert put.errorCode == 204 and get.errorCode == 204 and get.respToken.len == 0
      doAssert service.dhtHealth().storedItems == 0
    else:
      doAssert put.errorCode == 0 and get.item == item
    service.dhtCleanup()
  echo "PASS: independent BEP 33, 44 and 51 reply preferences and ordinary peer fallback"

proc featureRequests(): CpsVoidFuture {.cps.} =
  let target = knownId(42)
  var config = defaultConfig()
  config.dhtFeatures = restricted
  let standalone = newMagnetClient(target, @[], config = config)
  doAssert standalone.dht.features == restricted
  standalone.stop()

  let router = newUdpSocket()
  router.bindAddr(loopback, 0)
  let root = DhtNode(id: knownId(48), ip: loopback, port: router.localPort.uint16)
  let service = newDhtService(bindAddress = loopback, bootstrapNodes = @[root], features = restricted)
  let disabled = await service.scrapeDhtSwarm(target)
  doAssert disabled == DhtScrape() and service.subscribers.len == 0 and service.dhtSock == nil
  let lease = service.openDhtSampleLease()
  config.sharedDht = service
  config.dhtFeatures = DhtFeatures() # Shared service owns its policy.
  config.listenPort = 6901
  let client = newMagnetClient(target, @[], config = config)
  client.state = csSeeding
  try:
    let ping = await router.recvFrom(4096)
    let probe = decodeDhtMessage(ping.data)
    doAssert probe.queryType == "ping"
    doAssert router.trySendToAddr(encodePingResponse(probe.transactionId, root.id), loopback, ping.port)
    let find = await router.recvFrom(4096)
    let lookup = decodeDhtMessage(find.data)
    doAssert lookup.queryType == "find_node"
    doAssert router.trySendToAddr(encodeFindNodeResponse(lookup.transactionId, root.id, @[]),
                                   loopback, find.port)
    let item = immutableDhtItem(bStr("local"))
    let before = service.dhtTransIdCounter
    let put = await service.putDhtItem(item)
    let get = await service.getDhtItem(item.dhtItemTarget())
    doAssert put.errorCode == 204 and get.errorCode == 204 and service.dhtTransIdCounter == before

    doAssert not client.needsDhtScrape(target, epochTime())
    let pending = client.dhtIterativeGetPeers(target)
    let request = await router.recvFrom(4096)
    let query = decodeDhtMessage(request.data)
    let args = decode(request.data)["a"]
    doAssert query.queryType == "get_peers" and "scrape" notin args and "noseed" notin args
    let filters = DhtFilters(peers: repeat('x', 256), seeds: repeat('y', 256))
    let response = encodeGetPeersResponse(query.transactionId, root.id, "token", filters = filters)
    doAssert router.trySendToAddr(response, loopback, request.port)
    discard await pending
    let announcement = await router.recvFrom(4096)
    doAssert decodeDhtMessage(announcement.data).queryType == "announce_peer"
    doAssert "seed" notin decode(announcement.data)["a"]
    doAssert client.dhtScrape().responses == 0 and client.dhtFilterReplies[srPrimary] == 0

    let outbound = lease.sampleInfohashBatch()
    let packet = await router.recvFrom(4096)
    let sample = decodeDhtMessage(packet.data)
    doAssert sample.queryType == "sample_infohashes"
    let answer = encodeSampleResponse(sample.transactionId, root.id,
      DhtSamples(interval: 120, total: 1, hashes: @[target]))
    doAssert router.trySendToAddr(answer, loopback, packet.port)
    let hashes = await outbound
    doAssert hashes == @[target]
  finally:
    client.stop()
    await lease.close()
    await service.shutdown()
    router.close()
  echo "PASS: standalone and shared DHT settings, seeder wire flags and explicit outbound sampling"

proc collectPreview(log: ref seq[DhtScrape]): DhtScrapeUpdate =
  result = proc(estimate: DhtScrape) = log[].add(estimate)

proc checkSwarmPreview(): CpsVoidFuture {.cps.} =
  let router = newUdpSocket()
  router.bindAddr(loopback, 0)
  let root = DhtNode(id: knownId(63), ip: loopback, port: router.localPort.uint16)
  let service = newDhtService(bindAddress = loopback, bootstrapNodes = @[root])
  let first = knownId(70)
  let second = knownId(71)
  try:
    let updates = new(seq[DhtScrape])
    let check = service.scrapeDhtSwarm(first, second, onUpdate = collectPreview(updates))
    let ping = await router.recvFrom(4096)
    let probe = decodeDhtMessage(ping.data)
    doAssert probe.queryType == "ping"
    doAssert router.trySendToAddr(encodePingResponse(probe.transactionId, root.id), loopback, ping.port)
    var counts: DhtFilters
    counts.peers.addScrapeIp("192.0.2.1")
    counts.seeds.addScrapeIp("192.0.2.2")
    var seen = 0
    while seen < 2:
      let packet = await router.recvFrom(4096)
      let query = decodeDhtMessage(packet.data)
      if query.queryType == "find_node":
        doAssert router.trySendToAddr(encodeFindNodeResponse(query.transactionId, root.id, @[]),
                                      loopback, packet.port)
        continue
      doAssert query.queryType == "get_peers" and query.scrape and not query.noSeed
      doAssert query.infoHash == (if seen == 0: first else: second)
      if seen == 1:
        doAssert not check.finished and updates[].len == 1 and updates[][0].seeds == 1
        counts.seeds.addScrapeIp("192.0.2.3")
      let answer = encodeGetPeersResponse(query.transactionId, root.id, "token", filters = counts)
      doAssert router.trySendToAddr(answer, loopback, packet.port)
      inc seen
    let lease = service.openDhtSampleLease()
    let result1 = await check
    doAssert result1.responses == 2 and result1.peers == 1 and result1.seeds == 2
    doAssert updates[].len == 2 and updates[][^1] == result1
    doAssert lease.active and service.subscribers.len == 1 and service.dhtHealth.ready
    let plain = service.scrapeDhtSwarm(first)
    let packet = await router.recvFrom(4096)
    let query = decodeDhtMessage(packet.data)
    doAssert query.queryType == "get_peers" and query.scrape # never announce_peer
    let reply = encodeGetPeersResponse(query.transactionId, root.id, "token",
      @[(ip: loopback, port: 6151'u16), (ip: loopback, port: 6152'u16)])
    doAssert router.trySendToAddr(reply, loopback, packet.port)
    let observed = await plain
    doAssert observed.responses == 0 and observed.observed == 1
    let interrupted = service.scrapeDhtSwarm(first)
    let unanswered = await router.recvFrom(4096)
    doAssert decodeDhtMessage(unanswered.data).queryType == "get_peers"
    interrupted.cancel()
    for i in 0 .. 99:
      if service.subscribers.len == 1 and service.dhtHealth.pending == 0: break
      await cpsSleep(5)
    doAssert lease.active and service.subscribers.len == 1 and service.dhtHealth.pending == 0
    let silent = newUdpSocket()
    silent.bindAddr(loopback, 0)
    doAssert service.dhtAddNode(DhtNode(id: knownId(65), ip: loopback,
      port: silent.localPort.uint16, lastSeen: epochTime()))
    let limited = service.scrapeDhtSwarm(first, timeoutMs = 400)
    let fast = await router.recvFrom(4096)
    let fastQuery = decodeDhtMessage(fast.data)
    doAssert fastQuery.queryType == "get_peers" and fastQuery.scrape
    doAssert router.trySendToAddr(encodeGetPeersResponse(fastQuery.transactionId, root.id,
      "token", filters = counts), loopback, fast.port)
    let partial = await limited
    doAssert partial.responses == 1 and partial.seeds == 2 and partial.peers == 1
    doAssert service.subscribers.len == 1 and service.dhtHealth.pending == 0
    # Cold bootstrap nodes can give us several hops of referrals before
    # anybody has the requested filters. Keep a silent sibling in the mix.
    var hops = @[router]
    for i in 1 .. 5:
      let node = newUdpSocket()
      node.bindAddr(loopback, 0)
      hops.add(node)
    let cold = service.scrapeDhtSwarm(first, timeoutMs = 3500)
    for i in 0 .. 5:
      let next = await withTimeout(hops[i].recvFrom(4096), 2200)
      let request = decodeDhtMessage(next.data)
      doAssert request.queryType == "get_peers" and request.scrape and request.infoHash == first
      let id = if i == 0: root.id else: knownId(90 + i)
      var referrals: seq[CompactNodeInfo]
      if i < 5:
        referrals.add(CompactNodeInfo(id: knownId(91 + i), ip: loopback,
          port: hops[i + 1].localPort.uint16))
      let response = encodeGetPeersResponse(request.transactionId, id, "token",
        nodes = referrals, filters = (if i == 5: counts else: DhtFilters()))
      doAssert hops[i].trySendToAddr(response, loopback, next.port)
    let deep = await cold
    silent.close()
    for i in 1 .. 5: hops[i].close()
    doAssert deep.responses == 1 and deep.seeds == 2 and deep.peers == 1
    await lease.close()
    let expired = await service.scrapeDhtSwarm(first, timeoutMs = 100)
    doAssert expired == DhtScrape() and service.subscribers.len == 0 and service.dhtHealth.pending == 0
  finally:
    await service.shutdown()
    router.close()
  echo "PASS: one-shot DHT swarm checks, hybrid union, ordinary contacts and cancellation"

proc checkPreviewReferral(): CpsVoidFuture {.cps.} =
  # A cold bootstrap root supports ping and find_node but ignores get_peers.
  # Its targeted referral should still finish a trackerless preview.
  let router = newUdpSocket()
  let second = newUdpSocket()
  router.bindAddr(loopback, 0)
  second.bindAddr(loopback, 0)
  let root = DhtNode(id: knownId(107), ip: loopback, port: router.localPort.uint16)
  let address = CompactNodeInfo(id: knownId(108), ip: loopback, port: second.localPort.uint16)
  let service = newDhtService(bindAddress = loopback, bootstrapNodes = @[root])
  let target = knownId(109)
  try:
    let check = service.scrapeDhtSwarm(target)
    var requests = 0
    var referred = false
    while not referred:
      let packet = await withTimeout(router.recvFrom(4096), 3000)
      let query = decodeDhtMessage(packet.data)
      let id = query.transactionId
      case query.queryType
      of "ping":
        doAssert router.trySendToAddr(encodePingResponse(id, root.id), loopback, packet.port)
      of "get_peers":
        inc requests
        doAssert requests == 1 and query.scrape and query.infoHash == target
      of "find_node":
        referred = query.targetId == target
        let nodes = if referred: @[address] else: @[]
        doAssert router.trySendToAddr(encodeFindNodeResponse(id, root.id, nodes), loopback, packet.port)
      else: doAssert false, "unexpected query " & query.queryType
    doAssert requests == 1
    let packet = await withTimeout(second.recvFrom(4096), 1600)
    let query = decodeDhtMessage(packet.data)
    doAssert query.queryType == "get_peers" and query.scrape and query.infoHash == target
    var counts: DhtFilters
    counts.peers.addScrapeIp("192.0.2.1")
    counts.seeds.addScrapeIp("192.0.2.2")
    let reply = encodeGetPeersResponse(query.transactionId, address.id, "token", filters = counts)
    doAssert second.trySendToAddr(reply, loopback, packet.port)
    let estimate = await check
    doAssert estimate.responses == 1 and estimate.seeds == 1 and estimate.peers == 1
    doAssert service.subscribers.len == 0 and service.dhtHealth.pending == 0
  finally:
    await service.shutdown()
    router.close()
    second.close()
  echo "PASS: a bootstrap node ignoring scrapes supplies a working preview referral"

proc runAll(): CpsVoidFuture {.cps.} =
  featureReplies()
  await featureRequests()
  await checkSwarmPreview()
  await checkPreviewReferral()
  await portChecks()
  await exercise(loopback)
  await exercise("::1")

routingChecks()
checkDhtIntake()
checkV1MetadataSlot()
when defined(testDhtMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  let done = withTimeout(runAll(), 24000)
  runCps(done)
  done.read()
finally:
  when defined(testDhtMt): shutdownMtRuntime(loop)
