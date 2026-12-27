## Explicit sampling without a torrent or a real routing cache. Only
## loopback roots, peers and sockets, including the silent timeout fixture.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client

const Loopback = "127.0.0.1"

proc hashId(n: int): NodeId =
  result[0] = 123
  result[^2] = (n shr 8).byte
  result[^1] = (n and 255).byte

type Root = object
  socket: UdpSocket
  node: DhtNode

proc compact(node: DhtNode): CompactNodeInfo =
  CompactNodeInfo(id: node.id, ip: node.ip, port: node.port)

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
  doAssert query.queryType == "sample_infohashes" and query.hasTarget and query.targetId != query.queryerId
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
  let health = service.dhtHealth()
  doAssert health.sampleReplies == 2 and health.sampleFailures == 2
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
  let health = service.dhtHealth()
  doAssert health.sampleReplies == 2 and health.sampleFailures == 2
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
    let batch = lease.sampleInfohashBatch(limit = 16)
    let second = await lease.sampleInfohashBatch()
    doAssert second.len == 0
    let before = epochTime()
    await root.answer(hashes, 21600)
    let found = await batch
    doAssert found.len == 16 and found[0] == hashId(2) and found[^1] == hashId(17)
    let key = peerKey(ip, root.node.port)
    doAssert service.sampleCooldown[key] >= before + 21600
    doAssert service.nextSample > getMonoTime()
    let wireDeadline = service.nextSample
    let sent = service.dhtTransIdCounter
    let full = await lease.sampleInfohashBatch(limit = 0)
    doAssert full.len == 0 and lease.remainder.len == 2
    let first = await lease.sampleInfohashBatch(limit = 1)
    let last = await lease.sampleInfohashBatch()
    let gated = await lease.sampleInfohashBatch()
    doAssert first == @[hashId(18)] and last == @[hashId(19)] and gated.len == 0
    doAssert service.dhtTransIdCounter == sent and service.nextSample == wireDeadline
    doAssert service.dhtHealth().sampleReplies == 1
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

proc contactWindow() =
  let service = newDhtService(bindAddress = Loopback)
  service.dhtSock = newUdpSocket()
  defer: service.dhtCleanup()
  # Every contact falls in the same bucket, opposite our own ID.
  var own: NodeId
  own[0] = 254
  service.dhtNodeId = own
  service.dhtRoutingTable = newRoutingTable(own)
  let now = epochTime()
  for i in 1..DhtRecentLimit:
    let node = DhtNode(id: hashId(i), ip: Loopback, port: i.uint16, lastSeen: now)
    if i <= K: doAssert service.dhtRoutingTable.addNode(node)
    else: discard service.dhtAddNode(node)
  # Proven respondents displace query-only occupants. Subsequent
  # responses refresh the contact window without evicting good routes.
  doAssert service.dhtNodeCount == K
  for node in service.dhtRoutingTable.findClosest(own, K):
    doAssert node.port.int in (K + 1)..(2 * K) and node.lastQueried == now
    service.sampleCooldown[peerKey(node.ip, node.port)] = now + 60
  doAssert service.sampleContact(now).port > 2 * K
  let duplicate = DhtNode(id: hashId(K + 1), ip: Loopback, port: (K + 1).uint16, lastSeen: now)
  doAssert service.dhtAddNode(duplicate)
  doAssert service.dhtHealth().recentContacts == DhtRecentLimit - K
  for i in DhtRecentLimit + 1..DhtRecentLimit + K + 1:
    doAssert not service.dhtAddNode(DhtNode(id: hashId(i), ip: Loopback, port: i.uint16, lastSeen: now))
  doAssert service.dhtHealth().recentContacts == DhtRecentLimit
  doAssert peerKey(Loopback, (K + 1).uint16) in service.recentByEndpoint
  doAssert peerKey(Loopback, (K + 2).uint16) notin service.recentByEndpoint
  doAssert service.dhtNodeCount == K
  doAssert service.bootstrapLookup().initial.port.int == DhtRecentLimit + K + 1
  service.pruneRecentContacts(now + DhtBucketRefreshSec + 1)
  doAssert service.dhtHealth().recentContacts == 0
  doAssert service.bootstrapLookup().initial.port == 0
  doAssert service.recentOrder.head == nil and service.recentOrder.tail == nil
  echo "PASS: bounded distinct recent contacts preserve K healthy routes and expire"

proc sampleHistory() =
  let service = newDhtService(bindAddress = Loopback)
  defer: service.dhtCleanup()
  # Six hours at the maximum lease rate must not saturate history.
  for i in 0..<DhtMaxSampleInterval div SamplePeriodSec:
    doAssert service.claimSample($i)
    service.finishSample($i, service.stopSignal, DhtMaxSampleInterval)
  doAssert not service.claimSample("0")
  for i in service.sampleCooldown.len..<DhtSampleCooldownLimit:
    doAssert service.claimSample($i)
  doAssert not service.claimSample("overflow")
  service.sampleCooldown["1"] = epochTime() - 1
  doAssert service.claimSample("new") and "1" notin service.sampleCooldown
  doAssert not service.claimSample("0")
  let lease = DhtSampleLease(service: service, stopped: newCpsVoidFuture(),
                             released: newCpsVoidFuture())
  let call = DhtSampleCall(cancel: newCpsVoidFuture())
  let first = DhtSamples(hashes: @[hashId(0)])
  for i in countup(0, SampleHashHistory - 1, SampleBatchLimit):
    var remote: DhtSamples
    for j in 0..<min(SampleBatchLimit, SampleHashHistory - i): remote.hashes.add(hashId(i + j))
    doAssert lease.finishBatch(call, remote, SampleBatchLimit) == remote.hashes
  doAssert lease.recentHashes.len == SampleHashHistory
  doAssert lease.finishBatch(call, first, 1).len == 0
  echo "PASS: six-hour endpoint backoff and full 15-minute hash deduplication window"
  # A packet containing only unusable hashes cannot block later requests.
  let duplicate = DhtSamples(hashes: @[hashId(0), default(NodeId), hashId(1)])
  doAssert lease.finishBatch(call, duplicate, 1).len == 0 and lease.remainder.len == 0
  var maximum: DhtSamples
  for i in 0..SampleRemainderLimit + 1: maximum.hashes.add(hashId(SampleHashHistory + i))
  doAssert lease.finishBatch(call, maximum, 1).len == 1
  doAssert lease.remainder.len == SampleRemainderLimit
  let later = getMonoTime() + initDuration(seconds = BucketRefreshInterval)
  doAssert lease.takeRemainder(1, later).len == 0 and lease.remainder.len == 0
  echo "PASS: duplicate-only and expired responses leave no pending hashes"

proc refreshBuckets() =
  let service = newDhtService(bindAddress = Loopback)
  defer: service.dhtCleanup()
  let now = epochTime()
  let stale = now - DhtBucketRefreshSec - 1
  var own: NodeId
  own[0] = 254
  service.dhtRoutingTable = newRoutingTable(own)
  for i in 1..K + 1:
    discard service.dhtRoutingTable.addNode(
      DhtNode(id: hashId(i), ip: Loopback, port: i.uint16, lastSeen: stale))
  doAssert service.dhtRoutingTable.buckets.len == 2
  doAssert service.maintenanceLookup(now).stopped == nil
  for bucket in service.dhtRoutingTable.buckets.mitems: bucket.lastChanged = stale
  let first = service.maintenanceLookup(now)
  let second = service.maintenanceLookup(now + 30)
  doAssert first.initial.port != 0 and first.target[0] < 128
  doAssert second.initial.port == 0 and second.target[0] >= 128
  doAssert service.dhtRoutingTable.buckets[0].lastChanged == stale
  service.dhtRoutingTable.buckets[0].lastChanged = now
  doAssert service.maintenanceLookup(now + 60).stopped == nil
  echo "PASS: rotate stale bucket ranges, including empty splits, without faking success"

proc bootstrapChain(): CpsVoidFuture {.cps.} =
  # Every respondent knows exactly one fresh contact and also sends
  # duplicate, already-visited and invalid contacts.
  var roots: seq[Root]
  for i in 0..DhtIterativeMaxRounds: roots.add(rootFor(Loopback, 101 + i))
  let service = newDhtService(bindAddress = Loopback, bootstrapNodes = @[roots[0].node])
  let lease = service.openDhtSampleLease()
  try:
    let first = await roots[0].socket.recvFrom(4096)
    let ping = decodeDhtMessage(first.data)
    doAssert ping.queryType == "ping"
    doAssert roots[0].socket.trySendToAddr(encodePingResponse(ping.transactionId,
      roots[0].node.id), Loopback, first.port)
    for i in 0..<DhtIterativeMaxRounds:
      let request = await roots[i].socket.recvFrom(4096)
      let query = decodeDhtMessage(request.data)
      doAssert query.queryType == "find_node" and query.targetId == ping.queryerId
      doAssert service.dhtHealth().recentContacts == max(i, 1)
      let next = roots[i + 1].node.compact()
      var duplicate = next
      duplicate.id = hashId(99)
      let contacts = @[next, duplicate, roots[0].node.compact(),
        CompactNodeInfo(id: hashId(98), ip: Loopback, port: request.port.uint16),
        CompactNodeInfo(ip: Loopback, port: roots[^1].node.port)]
      doAssert roots[i].socket.trySendToAddr(encodeFindNodeResponse(query.transactionId,
        roots[i].node.id, contacts), Loopback, request.port)
    await service.settled()
    doAssert service.dhtTransIdCounter == DhtIterativeMaxRounds + 1
    doAssert service.dhtHealth().recentContacts == DhtIterativeMaxRounds
    doAssert service.dhtNodeCount == DhtIterativeMaxRounds
    echo "PASS: bounded multi-hop self lookup confirms contacts with find_node"
  finally:
    await lease.close()
    await service.shutdown()
    for root in roots: root.socket.close()

proc sampleChain(): CpsVoidFuture {.cps.} =
  var roots: seq[Root]
  for i in 0..3: roots.add(rootFor(Loopback, 111 + i))
  let service = newDhtService(bindAddress = Loopback, bootstrapNodes = @[roots[0].node])
  let lease = service.openDhtSampleLease()
  try:
    await roots[0].bootstrap()
    await service.settled()
    for i in 0..2:
      service.nextTick()
      let batch = lease.sampleInfohashBatch()
      let request = await roots[i].socket.recvFrom(4096)
      let query = decodeDhtMessage(request.data)
      doAssert query.queryType == "sample_infohashes" and query.hasTarget
      doAssert query.queryerId != query.targetId
      # Receiving a referral does not add its endpoint to the table.
      doAssert service.dhtNodeCount == max(i, 1)
      var contacts: seq[CompactNodeInfo]
      if i < 2:
        let next = roots[i + 1].node.compact()
        contacts = @[next, next, roots[0].node.compact(),
          CompactNodeInfo(id: query.queryerId, ip: Loopback, port: 4000),
          CompactNodeInfo(id: hashId(41), ip: Loopback, port: request.port.uint16),
          CompactNodeInfo(id: hashId(42), ip: "::1", port: 4001),
          CompactNodeInfo(ip: Loopback, port: 4002)]
      let expected = if i == 0: @[hashId(20)] else: newSeq[NodeId]()
      let wire = if i == 1: # Legacy find_node fallback with no sample.
                   encodeFindNodeResponse(query.transactionId, roots[i].node.id, contacts)
                 else:
                   encodeSampleResponse(query.transactionId, roots[i].node.id,
                     DhtSamples(interval: 600, total: expected.len, hashes: expected), contacts)
      doAssert roots[i].socket.trySendToAddr(wire, Loopback, request.port)
      let hashes = await batch
      doAssert hashes == expected
      doAssert lease.referrals.len == ord(i < 2)
      let health = service.dhtHealth()
      doAssert health.recentContacts == i + 1 and health.nodes4 == i + 1
      doAssert health.sampleReplies == 1 + ord(i == 2) and health.sampleFailures == ord(i >= 1)
    service.nextTick()
    let exhausted = await lease.sampleInfohashBatch()
    doAssert exhausted.len == 0 and service.dhtTransIdCounter == 5
    let refresh = service.maintenanceLookup()
    doAssert refresh.stopped == lease.stopped
    doAssert service.maintenanceLookup().stopped == nil
    # Advance only the usual maintenance tick. Three known, cooling
    # contacts answer find_node. Just one supplies a new endpoint.
    let refill = service.populateRoutes(refresh, Alpha, 2)
    for i in 0..3:
      let request = await roots[i].socket.recvFrom(4096)
      let query = decodeDhtMessage(request.data)
      doAssert query.queryType == "find_node" and query.targetId == refresh.target
      let contacts = if i == 0: @[roots[3].node.compact()] else: newSeq[CompactNodeInfo]()
      doAssert roots[i].socket.trySendToAddr(encodeFindNodeResponse(query.transactionId,
        roots[i].node.id, contacts), Loopback, request.port)
    await refill
    doAssert service.dhtTransIdCounter == 9
    let resumed = lease.sampleInfohashBatch(limit = 1)
    await roots[3].answer(@[hashId(21), hashId(21), hashId(20), hashId(22), hashId(22)], 600)
    let hashes = await resumed
    doAssert hashes == @[hashId(21)] and lease.remainder.len == 1
    doAssert service.dhtHealth().sampleReplies == 3
    echo "PASS: sample and legacy referrals, validation, counters and paced refill"
  finally:
    await lease.close()
    await service.shutdown()
    for root in roots: root.socket.close()
  doAssert service.dhtHealth().recentContacts == 0
  doAssert lease.remainder.len == 0 and lease.recentHashes.len == 0 and lease.referrals.len == 0

proc indexPacing(): CpsVoidFuture {.cps.} =
  let first = rootFor(Loopback, 51)
  let second = rootFor(Loopback, 52)
  let service = newDhtService(bindAddress = Loopback, bootstrapNodes = @[first.node])
  let lease = service.openDhtSampleLease()
  try:
    let ready = lease.waitForSampleBootstrap()
    let paused = service.openDhtSampleLease()
    let abandoned = paused.waitForSampleBootstrap()
    doAssert not ready.finished and not abandoned.finished
    await paused.close()
    await abandoned
    doAssert not paused.active and lease.active and not ready.finished
    await first.bootstrap()
    await ready
    doAssert service.dhtHealth.ready
    await service.settled()
    # Even an over-eager caller cannot start two batches within a second.
    var hashes: seq[NodeId]
    for i in 1..DhtMaxSamples: hashes.add(hashId(i))
    let start = getMonoTime()
    let batch = lease.sampleInfohashBatch(1000, minIntervalMs = 0)
    let deadline = service.nextSample
    doAssert deadline >= start + initDuration(seconds = 1)
    doAssert deadline <= getMonoTime() + initDuration(seconds = 1)
    await first.answer(hashes, 21600)
    let found = await batch
    doAssert found == hashes and found.len == 20
    let key = peerKey(Loopback, first.node.port)
    let refresh = service.sampleCooldown[key]
    var next = second.node
    next.lastSeen = epochTime()
    doAssert service.dhtAddNode(next)
    let other = service.openDhtSampleLease()
    if getMonoTime() < deadline:
      let blocked = await other.sampleInfohashBatch(50, minIntervalMs = 1)
      doAssert blocked.len == 0 and service.nextSample == deadline
    service.nextTick()
    let standard = other.sampleInfohashBatch(12)
    await second.answer(@[hashId(21)], 600)
    let one = await standard
    doAssert one == @[hashId(21)] and service.sampleCooldown[key] == refresh
    doAssert service.nextSample >= start + initDuration(seconds = 10)
    await other.close()
    await service.settled()
    # Park the index on its own permits. Foreground operations must
    # still be able to acquire every global slot, even during cancellation.
    for i in 0 ..< DhtMetadataRounds: doAssert service.metadataSlots.tryAcquire()
    let stop = newCpsVoidFuture()
    let parked = service.metadataRound(@[first.node], hashId(42), stop, DhtRequest(), nil)
    await cpsSleep(10)
    doAssert not parked.finished and service.slots.availablePermits == DhtConcurrentRounds
    stop.complete()
    let empty = await parked
    doAssert empty.len == 0 and service.metadataSlots.availablePermits == 0
    for i in 0 ..< DhtMetadataRounds: service.metadataSlots.release()
    doAssert service.metadataSlots.availablePermits == DhtMetadataRounds
  finally:
    await lease.close()
    await service.shutdown()
    first.socket.close()
    second.socket.close()
  echo "PASS: full index sample, per-service pacing, endpoint deadlines and foreground reservation"

proc runCases(): CpsVoidFuture {.cps.} =
  eligibility()
  contactWindow()
  sampleHistory()
  refreshBuckets()
  await bootstrapChain()
  await sampleChain()
  await indexPacing()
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
