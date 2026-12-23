## Explicit sampling without a torrent or a real routing cache. Only
## loopback roots, peers and sockets, including the silent timeout fixture.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client

const Loopback = "127.0.0.1"

proc hashId(n: int): NodeId =
  result[0] = 123
  result[^1] = n.byte

type Root = object
  socket: UdpSocket
  node: DhtNode

proc rootFor(ip: string, n: int): Root =
  result.socket = newUdpSocket(if ip == Loopback: AF_INET else: AF_INET6)
  try:
    result.socket.bindAddr(ip, 0)
    result.node = DhtNode(id: hashId(n), ip: ip, port: result.socket.localPort.uint16,
                          lastSeen: epochTime())
  except CatchableError:
    result.socket.close()
    raise

proc bootstrap(root: Root): CpsVoidFuture {.cps.} =
  let first = await root.socket.recvFrom(4096)
  let ping = decodeDhtMessage(first.data)
  doAssert ping.queryType == "ping"
  doAssert root.socket.trySendToAddr(encodePingResponse(ping.transactionId, root.node.id),
                                     root.node.ip, first.port)
  let second = await root.socket.recvFrom(4096)
  let find = decodeDhtMessage(second.data)
  doAssert find.queryType == "find_node" and first.port == second.port
  doAssert root.socket.trySendToAddr(encodeFindNodeResponse(find.transactionId, root.node.id, @[]),
                                     root.node.ip, second.port)

proc answer(root: Root, hashes: seq[NodeId], interval: int): CpsVoidFuture {.cps.} =
  let request = await root.socket.recvFrom(4096)
  let query = decodeDhtMessage(request.data)
  doAssert query.queryType == "sample_infohashes" and query.targetId == query.queryerId
  if interval == -2: return # deliberately silent
  let reply = if interval == -1:
                encodeFindNodeResponse(query.transactionId, root.node.id, @[])
              else:
                encodeSampleResponse(query.transactionId, root.node.id,
                  DhtSamples(interval: interval, total: hashes.len, hashes: hashes))
  doAssert root.socket.trySendToAddr(reply, root.node.ip, request.port)

proc nextTick(service: DhtService) =
  # Skip only the global 10-second polling interval. The per-node
  # cooldowns remain in force across all the following calls.
  withSpinLock(service.dhtSpinLock):
    service.nextSample = getMonoTime()

proc settled(service: DhtService): CpsVoidFuture {.cps.} =
  for i in 0..100:
    var idle = false
    withSpinLock(service.dhtSpinLock):
      idle = service.sampleCall == nil and service.dhtPendingQueries.len == 0
    if idle and service.slots.availablePermits == DhtConcurrentRounds: return
    await cpsSleep(5)
  doAssert false, "sample did not retire its transaction and permit"

proc attach(service: DhtService, root: Root) =
  var node = root.node
  node.lastSeen = epochTime()
  doAssert service.dhtAddNode(node)
  service.nextTick()

proc localRecords(service: DhtService, lease: DhtSampleLease): CpsVoidFuture {.cps.} =
  echo "BEGIN local"
  let request = decodeDhtMessage(encodeGetPeersQuery("q", hashId(90), hashId(91)))
  let reply = decodeDhtMessage(service.queryReply(request, Loopback, 1982))
  let announce = decodeDhtMessage(encodeAnnouncePeerQuery("a", hashId(90), hashId(92),
    1983, reply.respToken))
  discard service.queryReply(announce, Loopback, 1982)
  echo "announces ", service.dhtHealth().storedSwarms
  withSpinLock(service.dhtSpinLock):
    service.dhtPeerStore.addPeer(hashId(93), Loopback, 1984, now = epochTime() - DhtPeerTtl)
    service.dhtPeerStore.addPeer(hashId(94), "::1", 1985)
  service.nextTick()
  echo "sending local"
  let found = await lease.sampleInfohashBatch()
  echo "found ", found.len
  doAssert found == @[hashId(92)]
  service.nextTick()
  let repeated = await lease.sampleInfohashBatch()
  echo "repeated ", repeated.len
  doAssert repeated.len == 0
  echo "PASS: only live matching announces, no query targets or recent duplicates"

proc backoff(service: DhtService, lease: DhtSampleLease, nodes: seq[Root]): CpsVoidFuture {.cps.} =
  for index in 0..2:
    let root = nodes[index]
    let key = peerKey(root.node.ip, root.node.port)
    service.attach(root)
    let before = epochTime()
    let batch = lease.sampleInfohashBatch()
    await root.answer(@[], -index)
    let hashes = await batch
    doAssert hashes.len == 0
    let minimum = if index == 0: 600 else: 900
    doAssert service.sampleCooldown[key] >= before + minimum.float
    service.nextTick()
    let skipped = await lease.sampleInfohashBatch()
    doAssert skipped.len == 0 and not batch.hasError
  echo "PASS: backoff for empty, unsupported and silent nodes"

proc queued(service: DhtService, lease: DhtSampleLease, root: Root): CpsVoidFuture {.cps.} =
  service.attach(root)
  let before = service.dhtTransIdCounter
  for i in 0..<DhtConcurrentRounds: doAssert service.slots.tryAcquire()
  let batch = lease.sampleInfohashBatch()
  await cpsSleep(10)
  doAssert not batch.finished
  batch.cancel()
  for i in 0..100:
    if service.sampleInFlight(lease.stopped) == nil: break
    await cpsSleep(5)
  doAssert service.sampleInFlight(lease.stopped) == nil
  doAssert service.slots.availablePermits == 0 and service.dhtTransIdCounter == before
  for i in 0..<DhtConcurrentRounds: service.slots.release()
  await service.settled()
  echo "PASS: cancelling a queued sample neither sends nor leaks a shared permit"

proc cancellation(service: DhtService, lease: DhtSampleLease, nodes: seq[Root]): CpsVoidFuture {.cps.} =
  let other = service.openDhtSampleLease()
  let ready = await other.joined
  doAssert ready
  let root = nodes[4]
  let next = nodes[5]
  let final = nodes[6]
  try:
    service.attach(root)
    let abandoned = lease.sampleInfohashBatch()
    await root.answer(@[], -2)
    abandoned.cancel()
    await service.settled()
    doAssert abandoned.isCancelled and lease.active
    service.attach(next)
    let pending = lease.sampleInfohashBatch()
    await next.answer(@[], -2)
    let wait = lease.close()
    wait.cancel()
    await lease.close()
    let stopped = await pending
    doAssert stopped.len == 0 and not lease.active and other.active
    doAssert service.dhtHealth().ready and service.subscribers.len == 1
    await service.settled()
    service.attach(final)
    let last = other.sampleInfohashBatch()
    await final.answer(@[], -2)
    await service.shutdown()
    let empty = await last
    doAssert empty.len == 0 and not other.active and not service.openDhtSampleLease().active
    await other.close()
    doAssert service.subscribers.len == 0 and service.boundPort == 0
    await service.settled()
  finally:
    await other.close()
  echo "PASS: cancellation, joined close, independent leases and automatic final shutdown"

proc exercise(ip: string): CpsVoidFuture {.cps.} =
  var root: Root
  try:
    root = rootFor(ip, 1)
  except CatchableError:
    if ip != "::1": raise
    echo "SKIP: IPv6 loopback unavailable"
    return
  let service = newDhtService(bindAddress = ip, bootstrapNodes = @[root.node])
  let lease = service.openDhtSampleLease()
  var nodes: seq[Root]
  doAssert lease.active
  try:
    let early = await lease.sampleInfohashBatch()
    doAssert early.len == 0
    await root.bootstrap()
    await service.settled()
    doAssert service.dhtHealth().ready and service.subscribers.len == 1
    let disabled = await lease.sampleInfohashBatch(limit = 0)
    doAssert disabled.len == 0
    var hashes = @[hashId(2), hashId(2), default(NodeId)]
    for i in 3..19: hashes.add(hashId(i))
    let batch = lease.sampleInfohashBatch(limit = 1000)
    let second = await lease.sampleInfohashBatch()
    doAssert second.len == 0
    let before = epochTime()
    await root.answer(hashes, 21600)
    let found = await batch
    doAssert found.len == 16 and found[0] == hashId(2) and found[^1] == hashId(17)
    let key = peerKey(ip, root.node.port)
    doAssert service.sampleCooldown[key] >= before + 21600
    doAssert service.nextSample > getMonoTime()
    service.nextTick()
    let cooling = await lease.sampleInfohashBatch()
    doAssert cooling.len == 0 and service.dhtHealth().pending == 0
    echo "PASS: ", ip, " cold bootstrap, one bounded sample, maximum advertised cooldown"
    if ip == Loopback:
      # Hold all seven ports until shutdown to avoid UDP endpoint reuse.
      for i in 70..76: nodes.add(rootFor(ip, i))
      await service.backoff(lease, nodes)
      await service.localRecords(lease)
      await service.queued(lease, nodes[3])
      await service.cancellation(lease, nodes)
  finally:
    echo "closing ", service.dhtHealth().pending
    await lease.close()
    echo "closed"
    await service.shutdown()
    echo "shutdown"
    root.socket.close()
    for node in nodes: node.socket.close()

proc eligibility() =
  let service = newDhtService(bindAddress = Loopback)
  service.dhtSock = newUdpSocket()
  let now = epochTime()
  defer: service.dhtCleanup()
  var node = DhtNode(id: hashId(200), ip: Loopback, port: 5101, lastSeen: now)
  doAssert service.dhtRoutingTable.addNode(node) # Only sent a query.
  doAssert service.sampleContact(now).port == 0
  node.lastSeen = now - DhtBucketRefreshSec - 1
  doAssert service.dhtAddNode(node)
  doAssert service.sampleContact(now).port == 0
  node.lastSeen = now
  doAssert service.dhtAddNode(node)
  doAssert service.sampleContact(now).port == node.port
  node.lastQueried = now
  service.dhtMarkFailed(node)
  doAssert service.sampleContact(now).port == 0
  echo "PASS: exclude query-only, stale and failed routing contacts"

proc runCases(): CpsVoidFuture {.cps.} =
  eligibility()
  await exercise(Loopback)
  await exercise("::1")

when defined(testDhtMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  let done = withTimeout(runCases(), 15000)
  runCps(done)
  done.read()
finally:
  when defined(testDhtMt): shutdownMtRuntime(loop)
