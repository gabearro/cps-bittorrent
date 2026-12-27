## A deterministic local DHT. No public bootstrap, torrent payloads, tracker,
## peer connections, NAT discovery or access to a user's routing cache.

# Avoid even a route-selection connect to the external IPv6 test address.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import std/tempfiles

const Loopback = "127.0.0.1"

proc testId(n: int): NodeId =
  result[0] = byte(n mod 256)
  result[1] = byte(n div 256)
  result[19] = 123

type
  Request = object
    msg: DhtMessage
    port: int
  LocalDht = ref object
    socket: UdpSocket
    pings, selfLookups: int
    transactions: HashSet[string]
    identity: NodeId
    source: int

proc newLocalDht(): LocalDht =
  let socket = newUdpSocket()
  socket.bindAddr(Loopback, 0)
  LocalDht(socket: socket)

proc localService(node: LocalDht, path = ""): DhtService =
  newDhtService(statePath = path, bindAddress = Loopback,
    bootstrapNodes = @[DhtNode(ip: Loopback, port: node.socket.localPort.uint16)])

proc torrent(service: DhtService, n: int, enabled = true): TorrentClient =
  var config = defaultConfig()
  config.sharedDht = service
  config.enableDht = enabled
  config.listenPort = uint16(6100 + n)
  # Only run the DHT worker. Peers discovered below remain queued.
  result = newMagnetClient(testId(n), @[], config = config)
  result.state = csDownloading

proc reply(node: LocalDht, request: Request, data: string) =
  doAssert node.socket.trySendToAddr(data, Loopback, request.port)

proc answerLookup(node: LocalDht, request: Request) =
  let n = request.msg.infoHash[0].int
  node.reply(request, encodeGetPeersResponse(request.msg.transactionId, testId(99),
    "token-" & $n, peers = @[("203.0.113." & $n, (7100 + n).uint16)]))

proc nextRequest(node: LocalDht): CpsFuture[Request] {.cps.} =
  while true:
    let packet = await node.socket.recvFrom(4096)
    doAssert packet.address == Loopback
    let msg = decodeDhtMessage(packet.data)
    doAssert msg.isQuery
    let request = Request(msg: msg, port: packet.port)
    if node.source == 0:
      node.source = packet.port
      node.identity = msg.queryerId
    doAssert node.source == packet.port and node.identity == msg.queryerId
    doAssert msg.transactionId notin node.transactions
    node.transactions.incl(msg.transactionId)
    case msg.queryType
    of "ping":
      inc node.pings
      node.reply(request, encodePingResponse(msg.transactionId, testId(99)))
    of "find_node":
      inc node.selfLookups
      doAssert msg.targetId == node.identity
      node.reply(request, encodeFindNodeResponse(msg.transactionId, testId(99), @[]))
    else:
      return request

proc pendingCount(service: DhtService): int =
  withSpinLock(service.dhtSpinLock):
    result = service.dhtPendingQueries.len

proc checkIdle(service: DhtService) =
  doAssert service.subscribers.len == 0
  doAssert service.dhtSock.closed
  doAssert service.pendingCount == 0
  doAssert service.receiver == nil and service.maintenance == nil
  doAssert service.slots.availablePermits == DhtConcurrentRounds

proc checkEarlyContacts(makePrivate: bool): CpsVoidFuture {.cps.} =
  # A single warm round with one immediate response, one delayed and
  # one silent node. Drive the real UDP inbox but never start peer dials.
  let service = newDhtService(bindAddress = Loopback)
  let client = service.torrent(9)
  let fast = newLocalDht()
  let late = newLocalDht()
  let silent = newLocalDht()
  doAssert service.setupDhtSocket()
  service.receiver = service.dhtRecvDrainLoop()
  try:
    for i, node in [fast, late, silent]:
      doAssert service.dhtAddNode(DhtNode(id: testId(40 + i), ip: Loopback,
        port: node.socket.localPort.uint16, lastSeen: epochTime()))
    let started = getMonoTime()
    let discovery = client.dhtIterativeGetPeers(testId(9))
    let a = await fast.nextRequest()
    let b = await late.nextRequest()
    let c = await silent.nextRequest()
    doAssert a.msg.queryType == "get_peers" and b.msg.queryType == "get_peers" and
      c.msg.queryType == "get_peers"
    fast.reply(a, encodeGetPeersResponse(a.msg.transactionId, testId(40), "",
      @[("203.0.113.1", 7101'u16)]))
    var sentLate = false
    var firstMs = -1
    var secondMs = -1
    while true:
      await lock(client.mtx)
      let elapsed = (getMonoTime() - started).inMilliseconds.int
      if firstMs < 0 and "203.0.113.1:7101" in client.pendingPeerKeys:
        firstMs = elapsed
        if makePrivate:
          client.isPrivate = true
          client.applyPrivateProtocolGating()
      if secondMs < 0 and "203.0.113.2:7102" in client.pendingPeerKeys:
        secondMs = elapsed
      unlock(client.mtx)
      if not sentLate and (elapsed >= 120 or (makePrivate and firstMs >= 0)):
        sentLate = true
        late.reply(b, encodeGetPeersResponse(b.msg.transactionId, testId(41), "",
          @[("203.0.113.2", 7102'u16)]))
      if discovery.finished or secondMs >= 0: break
      await cpsSleep(5)
    let count = await discovery
    let totalMs = (getMonoTime() - started).inMilliseconds.int
    echo "get_peers first/second/end ms: ", firstMs, "/", secondMs, "/", totalMs
    doAssert service.dhtTransIdCounter == 3 and service.pendingCount == 0
    doAssert service.slots.availablePermits == DhtConcurrentRounds
    doAssert firstMs in 0 ..< DhtRoundTimeoutMs div 2
    if makePrivate:
      doAssert secondMs < 0 and client.pendingPeers.len == 0 and totalMs < DhtRoundTimeoutMs
    else:
      doAssert count == 2 and client.pendingPeers.len == 2
      doAssert secondMs in 120 ..< DhtRoundTimeoutMs
      doAssert totalMs >= DhtRoundTimeoutMs - 50
      for node in service.dhtFindClosest(testId(9), 3):
        doAssert node.failCount == int(node.id == testId(42))
  finally:
    client.stop()
    service.dhtCleanup()
    await service.receiver
    service.receiver = nil
    fast.socket.close()
    late.socket.close()
    silent.socket.close()
  service.checkIdle()

proc checkBusyClient(): CpsVoidFuture {.cps.} =
  # A busy client must not hold up the global round queue. Preserve
  # its answer and token for ordinary delivery after releasing the slot.
  let node = newLocalDht()
  let service = node.localService()
  let client = service.torrent(8)
  doAssert service.setupDhtSocket()
  service.receiver = service.dhtRecvDrainLoop()
  try:
    doAssert service.dhtAddNode(DhtNode(id: testId(99), ip: Loopback,
      port: node.socket.localPort.uint16, lastSeen: epochTime()))
    let started = getMonoTime()
    let discovery = client.dhtIterativeGetPeers(testId(8))
    let request = await node.nextRequest()
    await lock(client.mtx)
    try:
      node.answerLookup(request)
      while service.slots.availablePermits != DhtConcurrentRounds and
          (getMonoTime() - started).inMilliseconds < DhtRoundTimeoutMs:
        await cpsSleep(10)
      doAssert service.slots.availablePermits == DhtConcurrentRounds
      doAssert (getMonoTime() - started).inMilliseconds >= 180
      doAssert not discovery.finished and service.pendingCount == 0 and client.pendingPeers.len == 0
    finally:
      unlock(client.mtx)
    let count = await discovery
    doAssert count == 1 and client.pendingPeers.len == 1
    let announce = await node.nextRequest()
    doAssert announce.msg.queryType == "announce_peer" and announce.msg.token == "token-8"
  finally:
    client.stop()
    service.dhtCleanup()
    await service.receiver
    service.receiver = nil
    node.socket.close()
  service.checkIdle()
  echo "PASS: contended peer admission preserves DHT pacing, token and shared permits"

proc checkSharing(node: LocalDht, path: string): CpsVoidFuture {.cps.} =
  let service = node.localService(path)
  let privateClient = service.torrent(3)
  privateClient.isPrivate = true
  privateClient.applyPrivateProtocolGating()
  await privateClient.dhtLoop()
  await service.torrent(4, false).dhtLoop()
  doAssert service.dhtSock == nil and not service.loaded and not fileExists(path)

  let a = service.torrent(1)
  let b = service.torrent(2)
  let runnerA = a.dhtLoop()
  let runnerB = b.dhtLoop()
  var lookups: HashSet[int]
  var announcements: HashSet[int]
  while announcements.len < 2:
    let query = await node.nextRequest()
    let n = query.msg.infoHash[0].int
    doAssert n in 1..2 and query.msg.infoHash == testId(n)
    if query.msg.queryType == "get_peers":
      doAssert n notin lookups
      doAssert not query.msg.scrape
      lookups.incl(n)
      node.answerLookup(query)
    else:
      doAssert query.msg.queryType == "announce_peer" and n in lookups
      doAssert n notin announcements and query.msg.token == "token-" & $n
      doAssert query.msg.rawAnnouncePort == 6100 + n and not query.msg.impliedPort
      announcements.incl(n)
  doAssert node.pings == 1 and node.selfLookups == 1
  doAssert a.dhtSock == b.dhtSock and a.dhtSock.localPort == node.source
  doAssert service.dhtNodeCount == 1 and privateClient.dhtNodeCount == 0
  doAssert a.dhtNodeCount == 1 and b.dhtNodeCount == 1
  await service.save()
  doAssert service.saveError.len == 0
  let snapshot = readDhtSnapshot(path)
  doAssert snapshot.id == node.identity and snapshot.contacts.len == 1
  doAssert snapshot.contacts[0].ip == Loopback and snapshot.contacts[0].port.int == node.socket.localPort
  let blob = readFile(path)
  doAssert nodeIdToStr(testId(1)) notin blob and "token-" notin blob
  doAssert getFilePermissions(path) == {fpUserRead, fpUserWrite}
  a.stop()
  await runnerA
  doAssert not b.dhtSock.closed and not runnerB.finished
  doAssert a.pendingPeerKeys.len == 1 and "203.0.113.1:7101" in a.pendingPeerKeys
  b.stop()
  await runnerB
  doAssert b.pendingPeerKeys.len == 1 and "203.0.113.2:7102" in b.pendingPeerKeys
  service.checkIdle()
  echo "PASS: one socket and bootstrap, distinct announces, tokens and peer queues"

  # A resumed torrent joins a fresh transport using the same routes.
  node.source = 0
  let resumed = service.torrent(1)
  let resumedWorker = resumed.dhtLoop()
  let query = await node.nextRequest()
  doAssert query.msg.queryType == "get_peers" and query.msg.infoHash == testId(1)
  doAssert node.identity == snapshot.id
  node.answerLookup(query)
  let announced = await node.nextRequest()
  doAssert announced.msg.queryType == "announce_peer" and announced.msg.infoHash == testId(1)
  resumed.stop()
  await resumedWorker
  service.checkIdle()
  await service.shutdown()

  # A different service with no roots must reload and confirm the saved contact.
  node.source = 0
  node.transactions.clear()
  let warm = newDhtService(statePath = path, bindAddress = Loopback)
  let c = warm.torrent(5)
  let runnerC = c.dhtLoop()
  let warmQuery = await node.nextRequest()
  doAssert warmQuery.msg.infoHash == testId(5) and node.identity == snapshot.id
  doAssert node.pings == 3 and warm.dhtNodeCount == 1
  await warm.shutdown()
  await runnerC
  warm.checkIdle()
  await warm.shutdown()
  await warm.torrent(6).dhtLoop()
  warm.checkIdle()
  echo "PASS: resume, warm cache without DNS, final stop with a pending query"

proc checkPreview(node: LocalDht): CpsVoidFuture {.cps.} =
  let service = node.localService()
  let preview = service.torrent(1)
  preview.config.metadataOnly = true
  let worker = preview.dhtLoop()
  let lookup = await node.nextRequest()
  doAssert lookup.msg.queryType == "get_peers" and lookup.msg.infoHash == testId(1)
  doAssert not lookup.msg.scrape
  node.answerLookup(lookup)
  let bootstrapped = await preview.events.recv()
  doAssert bootstrapped.kind == cekInfo and "bootstrapped" in bootstrapped.errMsg
  let completed = await preview.events.recv()
  doAssert completed.kind == cekInfo and "lookup #1" in completed.errMsg
  doAssert preview.pendingPeers.len == 1
  # A second lookup on the same socket acts as a barrier. A preview must
  # not have sent an announce, even when the lookup yielded a valid token.
  let transfer = service.torrent(2)
  let activeWorker = transfer.dhtLoop()
  let activeLookup = await node.nextRequest()
  doAssert activeLookup.msg.queryType == "get_peers" and activeLookup.msg.infoHash == testId(2)
  node.answerLookup(activeLookup)
  let announce = await node.nextRequest()
  doAssert announce.msg.queryType == "announce_peer" and announce.msg.infoHash == testId(2)
  preview.stop()
  transfer.stop()
  await worker
  await activeWorker
  service.checkIdle()
  await service.shutdown()
  echo "PASS: metadata previews discover peers without announcing the torrent"

proc checkScrapeSchedule(node: LocalDht): CpsVoidFuture {.cps.} =
  # A libtorrent-style store returns addresses OR a pair of BEP 33
  # filters. A fresh client should get addresses on its very first pass.
  let service = newDhtService(bindAddress = Loopback, readOnly = true,
    bootstrapNodes = @[DhtNode(ip: Loopback, port: node.socket.localPort.uint16)])
  let client = service.torrent(7)
  let worker = client.dhtLoop()
  try:
    let first = await node.nextRequest()
    doAssert first.msg.queryType == "get_peers" and not first.msg.scrape
    doAssert first.msg.infoHash == testId(7)
    node.answerLookup(first)
    let refreshed = await node.nextRequest()
    doAssert refreshed.msg.queryType == "get_peers" and refreshed.msg.scrape
    doAssert refreshed.msg.infoHash == testId(7)
    await lock(client.mtx)
    let known = "203.0.113.7:7107" in client.pendingPeerKeys
    unlock(client.mtx)
    doAssert known and client.dhtScrape().responses == 0
    var filters = DhtFilters(peers: newString(256), seeds: newString(256))
    filters.seeds.addScrapeIp("203.0.113.7")
    node.reply(refreshed, encodeGetPeersResponse(refreshed.msg.transactionId,
      testId(99), "", filters = filters))
    let boot = await client.events.recv()
    let initial = await client.events.recv()
    let updated = await client.events.recv()
    doAssert "bootstrapped" in boot.errMsg and "lookup #1" in initial.errMsg
    doAssert "lookup #2" in updated.errMsg
    let estimate = client.dhtScrape()
    doAssert estimate.responses == 1 and estimate.seeds == 1 and estimate.peers == 0
    doAssert not client.needsDhtScrape(testId(7), epochTime())
  finally:
    client.stop()
    await worker
    await service.shutdown()
  service.checkIdle()
  echo "PASS: cold DHT lookups request peers before collecting an estimate on refresh"

proc checkFairness(node: LocalDht): CpsVoidFuture {.cps.} =
  let service = node.localService()
  var clients: seq[TorrentClient]
  var workers: seq[CpsVoidFuture]
  for clientId in 1..DhtConcurrentRounds + 3:
    let client = service.torrent(clientId)
    clients.add(client)
    workers.add(client.dhtLoop())
  var active: HashSet[int]
  var held: seq[Request]
  while active.len < DhtConcurrentRounds:
    let query = await node.nextRequest()
    doAssert query.msg.queryType == "get_peers"
    let n = query.msg.infoHash[0].int
    doAssert n notin active
    active.incl(n)
    held.add(query)
  doAssert service.pendingCount == DhtConcurrentRounds
  doAssert service.slots.availablePermits == 0
  var queued = 1
  while queued in active: inc queued
  let started = getMonoTime()
  clients[queued - 1].stop()
  await workers[queued - 1]
  doAssert service.pendingCount == DhtConcurrentRounds
  # The first magnet just learned it is private. A late reply must neither
  # queue a peer nor announce. Give the next two waiters a turn immediately.
  let privateIndex = held[0].msg.infoHash[0].int - 1
  clients[privateIndex].isPrivate = true
  clients[privateIndex].applyPrivateProtocolGating()
  await workers[privateIndex]
  node.answerLookup(held[0])
  let pausedIndex = held[1].msg.infoHash[0].int - 1
  clients[pausedIndex].stop()
  await workers[pausedIndex]
  for i in 0..1:
    let replacement = await node.nextRequest()
    let replacementId = replacement.msg.infoHash[0].int
    doAssert replacement.msg.queryType == "get_peers"
    doAssert replacementId != queued and replacementId notin active
    active.incl(replacementId)
  doAssert (getMonoTime() - started).inMilliseconds < DhtRoundTimeoutMs
  doAssert clients[privateIndex].dhtNodeCount == 0
  doAssert clients[privateIndex].pendingPeerKeys.len == 0
  doAssert service.pendingCount == DhtConcurrentRounds
  let finalStop = service.shutdown()
  await service.shutdown()
  await finalStop
  await waitAll(workers)
  for worker in workers: worker.read()
  service.checkIdle()
  echo "PASS: bounded lookups, paused waiters, private transition and concurrent quit"

proc checkFullClients(node: LocalDht, listener: TcpListener, path: string): CpsVoidFuture {.cps.} =
  let service = node.localService()
  let config = ClientConfig(downloadDir: path, sharedListener: listener, maxPeers: 2,
    sharedNatMgr: NatManager(protocol: npNone), enableDht: true, sharedDht: service)
  let a = newMagnetClient(testId(10), @[], config = config)
  let b = newMagnetClient(testId(11), @[], config = config)
  let first = a.start()
  let second = b.start()
  let requestA = await node.nextRequest()
  let requestB = await node.nextRequest()
  doAssert requestA.msg.queryType == "get_peers" and requestB.msg.queryType == "get_peers"
  doAssert requestA.msg.infoHash != requestB.msg.infoHash
  let completing = if requestA.msg.infoHash == testId(11): requestA else: requestB
  a.stop()
  await first
  doAssert a.state == csStopped and a.dhtWorker == nil
  doAssert b.state == csDownloading and not b.dhtSock.closed
  # Return a token only. The client can announce, and has no peer to dial.
  node.reply(completing, encodeGetPeersResponse(completing.msg.transactionId, testId(99), "ok"))
  let announced = await node.nextRequest()
  doAssert announced.msg.queryType == "announce_peer" and announced.msg.infoHash == testId(11)
  doAssert announced.msg.announcePort.int == listener.localPort
  b.stop()
  await second
  doAssert b.state == csStopped and b.dhtWorker == nil
  service.checkIdle()
  await service.shutdown()
  echo "PASS: real torrent sessions join discovery workers without interrupting siblings"

proc checkCache(path: string) =
  let now = epochTime()
  let v4 = DhtNode(id: testId(7), ip: "192.0.2.7", port: 6881, lastSeen: now)
  let v6 = DhtNode(id: testId(8), ip: "2001:db8::8", port: 6882, lastSeen: now)
  let snapshot = DhtSnapshot(id: testId(10), contacts: @[v4, v6, v4])
  let data = encodeDhtSnapshot(snapshot, now)
  let decoded = decodeDhtSnapshot(data, now)
  doAssert decoded.id == snapshot.id and decoded.contacts.len == 2
  doAssert decoded.contacts[1].id == v6.id and decoded.contacts[1].ip.isIpv6
  doAssert decodeDhtSnapshot(data, now + MaxRouteAge + 2).contacts.len == 0
  doAssert decodeDhtSnapshot(data, now - 63).contacts.len == 0
  doAssert decodeDhtSnapshot(data[0..^2], now).id.isZeroNodeId
  var corrupt = data
  corrupt[19] = char(ord(corrupt[19]) xor 1)
  doAssert decodeDhtSnapshot(corrupt, now).id.isZeroNodeId
  writeDhtSnapshot(path, snapshot)
  doAssert readDhtSnapshot(path).contacts.len == 2
  createSymlink(path, path & ".link")
  doAssert readDhtSnapshot(path & ".link").id.isZeroNodeId
  writeFile(path, repeat("x", 16384))
  doAssert readDhtSnapshot(path).id.isZeroNodeId
  var table = newRoutingTable(testId(10))
  var confirmed = v4
  confirmed.lastQueried = now
  doAssert table.addNode(confirmed)
  var unconfirmed = v4
  unconfirmed.port = 7001
  doAssert not table.addNode(unconfirmed)
  doAssert not table.markFailed(v4)
  doAssert table.markFailed(confirmed) and table.totalNodes == 1
  doAssert table.markFailed(confirmed) and table.totalNodes == 0
  var store = DhtPeerStore()
  for i in 0..MaxStoredInfoHashes:
    store.addPeer(testId(i), Loopback, 6881)
  doAssert store.peers.len == MaxStoredInfoHashes
  echo "PASS: bounded, versioned cache, expiry and damaged-file recovery"

proc checkCacheSave(path: string): CpsVoidFuture {.cps.} =
  let service = newDhtService(statePath = path, bindAddress = Loopback)
  let client = service.torrent(1)
  client.natMgr = NatManager(externalIp: "203.0.113.8")
  client.refreshSecureDhtIdentity()
  let identity = generateSecureNodeId(client.natMgr.externalIp)
  writeDhtSnapshot(path, DhtSnapshot(id: identity))
  await service.save()
  doAssert readDhtSnapshot(path).id == identity
  await service.loadRoutes()
  doAssert service.dhtIdentity == identity
  doAssert service.dhtAddNode(DhtNode(id: testId(3), ip: Loopback, port: 6881,
    lastSeen: epochTime()))
  # A directory cannot be replaced with a file. The failed publish leaves it
  # alone and keeps the snapshot dirty for the next save.
  removeFile(path)
  createDir(path)
  await service.save()
  doAssert service.saveError.len > 0 and dirExists(path)
  for tag, name in walkDir(path.parentDir):
    doAssert not name.lastPathPart.startsWith(".dht-")
  removeDir(path)
  let first = service.save()
  await service.save()
  await first
  doAssert service.saveError.len == 0
  let snapshot = readDhtSnapshot(path)
  doAssert snapshot.id == identity and snapshot.contacts.len == 1
  await service.shutdown()
  echo "PASS: safe startup and atomic save retry after failed replacement"

proc setAlternate(client: TorrentClient, second: NodeId) =
  for i, b in second: client.metainfo.info.infoHashV2[i] = b

proc addContact(client: TorrentClient, n: int): PeerConn =
  result = newPeerConn(Loopback, uint16(4100 + n), client.swarmHash(srPrimary),
    client.peerId, client.peerEvents)
  result.state = psActive
  result.wasConnected = true
  result.peerSupportsExtensions = true
  discard result.extensions.registerExtension(UtPexName)
  result.extensions.decodeExtHandshake("d1:md6:ut_pexi9eee")
  client.setPeer(result.cachedAddr, result)
  inc client.connectedPeerCount

proc checkSeedPacing() =
  let service = newDhtService(bindAddress = Loopback)
  let client = service.torrent(4)
  client.config.uploadSlots = 4
  client.config.maxPeers = 40
  client.config.enablePex = true
  client.metadataExchange = nil
  client.setAlternate(testId(5))
  client.pieceMgr = newPieceManager(TorrentInfo(name: "test", totalLength: BlockSize,
    pieceLength: BlockSize, pieces: repeat('x', 20)))
  doAssert client.dhtLookupDelay(srPrimary) == 30_000
  client.state = csSeeding
  let first = client.addContact(1)
  let second = client.addContact(2)
  for i in 3..22: discard client.addContact(i)
  doAssert not client.wantsSeedContacts(srPrimary) and client.wantsSeedContacts(srAlternate)
  doAssert client.dhtLookupDelay(srPrimary) == 15_000
  first.peerInterested = true
  second.peerInterested = true
  first.peerUploadOnly = true
  second.peerBitfield = @[0x80'u8]
  doAssert client.dhtLookupDelay(srPrimary) == 15_000
  first.peerUploadOnly = false
  second.peerBitfield = @[]
  second.slotDraining = true
  doAssert client.dhtLookupDelay(srPrimary) == 20_000
  second.slotDraining = false
  second.wasConnected = false
  doAssert client.dhtLookupDelay(srPrimary) == 20_000
  second.wasConnected = true
  doAssert client.dhtLookupDelay(srPrimary) == 120_000
  doAssert client.dhtLookupDelay(srAlternate) == 15_000
  client.metainfo.announce = "https://tracker.example/announce"
  doAssert not client.trackerlessPex
  doAssert client.dhtLookupDelay(srAlternate) == 15_000
  for i in 1..8:
    client.pendingPeers.push(PendingPeer(port: i.uint16, swarm: srPrimary, source: srcDht))
  doAssert client.dhtLookupDelay(srAlternate) == 15_000
  first.peerInterested = false
  doAssert client.dhtLookupDelay(srPrimary) == 60_000
  client.config.maxPeers = client.connectedPeerCount
  doAssert client.dhtLookupDelay(srPrimary) == 120_000
  doAssert client.dhtLookupDelay(srAlternate) >= 60_000
  var delays: HashSet[int]
  for n in 1..15:
    let ms = jitteredLookupDelay(15_000, testId(n), 6)
    doAssert ms in 15_000..16_250 and ms == jitteredLookupDelay(15_000, testId(n), 6)
    delays.incl(ms)
  doAssert delays.len > 10
  client.stop()
  echo "PASS: seed lookups follow interested demand, hybrid route, queue capacity and stable jitter"

proc checkPublication(): CpsVoidFuture {.cps.} =
  let service = newDhtService(bindAddress = Loopback)
  let client = service.torrent(9)
  client.state = csSeeding
  client.metadataExchange = nil
  client.config.enablePex = true
  let clock = DhtDiscoveryClock()
  let nodes = [newLocalDht(), newLocalDht()]
  let target = testId(9)
  let tokens = DhtLookup()
  doAssert service.setupDhtSocket()
  service.receiver = service.dhtRecvDrainLoop()
  try:
    for i, node in nodes:
      let contact = DhtNode(id: testId(40 + i), ip: Loopback,
        port: node.socket.localPort.uint16, lastSeen: epochTime())
      doAssert service.dhtAddNode(contact)
      tokens.storageNodes.add(contact)
      tokens.tokens[peerKey(contact.ip, contact.port)] = "retry"
    client.finishLookup(DhtLookup(), target, clock)
    doAssert clock.published[dpLocalV4].port == 0
    # This IPv4-only socket cannot submit to the IPv6 loopback.
    let failed = DhtLookup(storageNodes: @[DhtNode(ip: "::1", port: 6182)])
    failed.tokens[peerKey("::1", 6182)] = "retry"
    client.finishLookup(failed, target, clock)
    doAssert clock.published[dpV6].port == 0
    for attempt in 0..1:
      if attempt == 1:
        for i in 1..2: discard client.addContact(i)
      let before = service.dhtTransIdCounter
      let discovery = client.dhtIterativeGetPeers(target, clock = clock)
      var scrapes = 0
      for i, node in nodes:
        let query = await node.nextRequest()
        doAssert query.msg.queryType == "get_peers" and query.msg.noSeed == (attempt == 1)
        if query.msg.scrape:
          # Unsupported scrape, no values and no filters.
          inc scrapes
          node.reply(query, encodeGetPeersResponse(query.msg.transactionId, testId(40 + i), "token"))
        else:
          node.reply(query, encodeGetPeersResponse(query.msg.transactionId, testId(40 + i),
            "token", peers = @[("203.0.113.8", 7111'u16)]))
      let count = await discovery
      doAssert count == 1 - attempt and scrapes == 1 - attempt
      if attempt == 0:
        for node in nodes:
          let announced = await node.nextRequest()
          doAssert announced.msg.queryType == "announce_peer" and announced.msg.seed
      else:
        doAssert service.dhtTransIdCounter == before + 2
    let previous = clock.published[dpLocalV4]
    doAssert previous.port == client.config.listenPort and previous.seed
    doAssert clock.published[dpV6].port == 0 and clock.published[dpPublicV4].port == 0
    doAssert not previous.publicationDue(target, previous.port, true,
      previous.nextAt - initDuration(milliseconds = 1))
    doAssert previous.publicationDue(target, previous.port, true, previous.nextAt)
    doAssert previous.publicationDue(testId(8), previous.port, true, getMonoTime())
    for step in 1..3:
      if step == 1: inc client.config.listenPort
      if step == 2: client.state = csDownloading
      if step == 3: clock.published[dpLocalV4].nextAt = getMonoTime()
      client.finishLookup(tokens, target, clock)
      for node in nodes:
        let sent = await node.nextRequest()
        doAssert sent.msg.queryType == "announce_peer" and sent.msg.seed == (step == 1)
        doAssert sent.msg.rawAnnouncePort == client.config.listenPort.int64
    let retry = DhtDiscoveryClock()
    client.config.listenPort = 0
    client.finishLookup(tokens, target, retry)
    doAssert retry.published[dpLocalV4].port == 0
  finally:
    client.stop()
    service.dhtCleanup()
    await service.receiver
    service.receiver = nil
    for node in nodes: node.socket.close()
  service.checkIdle()
  echo "PASS: ordinary discoveries and bounded scrapes, independent announce batches and immediate port/seed updates"

proc checkSwarmRoutes(node: LocalDht, late: bool): CpsVoidFuture {.cps.} =
  let service = node.localService()
  let client = service.torrent(1)
  let second = testId(2)
  if not late: client.setAlternate(second)
  let worker = client.dhtLoop()
  var targets: HashSet[int]
  var announced: HashSet[int]
  while 2 notin announced:
    let request = await node.nextRequest()
    let n = request.msg.infoHash[0].int
    doAssert n in 1..2 and request.msg.infoHash == testId(n)
    if request.msg.queryType == "get_peers":
      doAssert n notin targets
      doAssert not request.msg.scrape
      targets.incl(n)
      if n == 2:
        node.answerLookup(request)
      elif late:
        node.reply(request, encodeGetPeersResponse(request.msg.transactionId, testId(99), "token-1"))
      # For a dual-topic startup the primary deliberately never responds.
    else:
      doAssert request.msg.queryType == "announce_peer" and n in targets
      doAssert request.msg.token == "token-" & $n and request.msg.rawAnnouncePort == 6101
      announced.incl(n)
      if n == 1:
        doAssert late and 2 notin targets
        # A newly parsed single-topic magnet can reveal the hybrid alias.
        client.setAlternate(second)
        client.routesResolved()
  doAssert targets.len == 2 and announced.len == (if late: 2 else: 1)
  doAssert client.pendingPeers.len == 1 and client.pendingPeers[0].swarm == srAlternate
  doAssert client.pendingPeers[0].source == srcDht and client.pendingPeers[0].port == 7102
  doAssert node.pings == 1 and node.selfLookups == 1
  client.stop()
  await worker
  service.checkIdle()

proc runTests(path: string): CpsVoidFuture {.cps.} =
  checkSeedPacing()
  await checkPublication()
  await checkEarlyContacts(false)
  await checkEarlyContacts(true)
  await checkBusyClient()
  await checkCacheSave(path.parentDir / "cache-save.dat")
  # Older CPS transforms run defer at suspension. Keep each loopback
  # socket open through its entire test, even when the test suspends.
  var node = newLocalDht()
  try:
    await checkSharing(node, path)
  finally:
    node.socket.close()
  node = newLocalDht()
  try:
    await checkPreview(node)
  finally:
    node.socket.close()
  node = newLocalDht()
  try:
    await checkScrapeSchedule(node)
  finally:
    node.socket.close()
  for late in [false, true]:
    node = newLocalDht()
    try:
      await checkSwarmRoutes(node, late)
    finally:
      node.socket.close()
  echo "PASS: alternate DHT target despite a stalled primary, and after late metadata resolution"
  node = newLocalDht()
  try:
    await checkFairness(node)
  finally:
    node.socket.close()
  node = newLocalDht()
  var listener: TcpListener
  try:
    listener = tcpListen(Loopback, 0)
    await checkFullClients(node, listener, path.parentDir)
  finally:
    if listener != nil: listener.close()
    node.socket.close()

let scratch = createTempDir("cps-dht-", "")
when defined(testDhtMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  checkCache(scratch / "cache.dat")
  let done = withTimeout(runTests(scratch / "state" / "dht.dat"), 20000)
  runCps(done)
  done.read()
finally:
  when defined(testDhtMt): shutdownMtRuntime(loop)
  removeDir(scratch)
