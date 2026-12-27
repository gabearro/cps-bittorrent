## Service lifecycle. A torrent owns its stop signal, peer queue and lookup
## timers. The last departure joins the shared receiver before permitting a
## fresh subscription to replace the transport.

proc installRoutes(service: DhtService, snapshot: DhtSnapshot) =
  # Keep the early return in ordinary code. Inside a CPS procedure an
  # early return can move the frame before withSpinLock releases the lock.
  withSpinLock(service.dhtSpinLock):
    service.loaded = true
    if isZeroNodeId(snapshot.id): return
    if service.publicIp.len == 0 or snapshot.id.isValidSecureNodeId(service.publicIp):
      service.dhtNodeId = snapshot.id
      service.dhtRoutingTable.ownId = snapshot.id
      service.dhtRoutingTable6.ownId = snapshot.id
    for node in snapshot.contacts:
      if not service.shouldAcceptDhtNode(node.id, node.ip): continue
      var known = node
      known.lastQueried = node.lastSeen
      if isIpv6(node.ip): discard service.dhtRoutingTable6.addNode(known)
      else: discard service.dhtRoutingTable.addNode(known)

proc loadRoutes(service: DhtService): CpsVoidFuture {.cps.} =
  if service.loaded or service.statePath.len == 0: return
  let path = service.statePath
  var snapshot: DhtSnapshot
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      let loaded = await spawnBlocking(proc(): DhtSnapshot {.gcsafe.} =
        readDhtSnapshot(path))
      snapshot = loaded
    else:
      snapshot = readDhtSnapshot(path)
  except CatchableError:
    return
  service.installRoutes(snapshot)

proc routeSnapshot(service: DhtService): tuple[revision: uint64, data: DhtSnapshot] =
  withSpinLock(service.dhtSpinLock):
    # Never overwrite existing routes while the first read is outstanding.
    if not service.loaded: return
    result.revision = service.revision
    if service.revision == service.savedRevision: return
    result.data.id = service.dhtNodeId
    template collect(routes: untyped) =
      for bucket in routes.buckets:
        for node in bucket.nodes:
          if node.lastQueried > 0 and node.failCount == 0:
            var confirmed = node
            confirmed.lastSeen = node.lastQueried
            result.data.contacts.add(confirmed)
    collect(service.dhtRoutingTable)
    collect(service.dhtRoutingTable6)
  result.data.contacts.sort(proc(a, b: DhtNode): int = cmp(b.lastSeen, a.lastSeen))
  if result.data.contacts.len > MaxSavedNodes: result.data.contacts.setLen(MaxSavedNodes)

proc saveLocked(service: DhtService): CpsVoidFuture {.cps.} =
  # Keep the recoverable write error separate from the caller's finally.
  # Older CPS transforms can skip a nested exception handler.
  let current = service.routeSnapshot()
  if current.revision == service.savedRevision: return
  let path = service.statePath
  let snapshot = current.data
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      await spawnBlocking(proc() {.gcsafe.} = writeDhtSnapshot(path, snapshot))
    else:
      writeDhtSnapshot(path, snapshot)
  except CatchableError as err:
    service.saveError = err.msg
    return
  service.saveError = ""
  service.savedRevision = current.revision

proc save*(service: DhtService): CpsVoidFuture {.cps.} =
  ## Serialize snapshots behind a single writer. A failed cache save is a
  ## recoverable condition and never prevents transfers or shutdown.
  if service == nil or service.statePath.len == 0: return
  await lock(service.persistence)
  try:
    await service.saveLocked()
  finally:
    unlock(service.persistence)

proc bootstrapRoots(service: DhtService): seq[DhtNode] =
  for node in service.bootstrapNodes:
    if node.port == 0: continue
    var marker = node.id
    if marker.isZeroNodeId: marker[0] = 1  # Configured roots need no known ID.
    if service.shouldAcceptDhtNode(marker, node.ip):
      result.addNodeIfEndpointNew(node)
    if result.len >= 4 * K: break
  result.includeOtherFamily(DhtIterativeWidth)
  if result.len > DhtIterativeWidth: result.setLen(DhtIterativeWidth)

proc needsBootstrap(service: DhtService, now = epochTime()): bool =
  # Inbound queries and stale cache entries can keep a table non-empty
  # long after the last reply from a node that can actually route queries.
  if not service.ready.finished: return true
  withSpinLock(service.dhtSpinLock):
    if not service.bootstrapped or now - service.lastResponse > 300: return true
    template healthy(table: untyped) =
      for bucket in table.buckets:
        for node in bucket.nodes:
          if node.lastQueried > 0 and node.failCount == 0: return false
    healthy(service.dhtRoutingTable)
    healthy(service.dhtRoutingTable6)
  true

proc recordBootstrap(service: DhtService, success: bool) =
  withSpinLock(service.dhtSpinLock):
    service.bootstrapped = success
    inc service.bootstrapAttempts
    if not success: inc service.bootstrapFailures

proc bootstrapService(service: DhtService): CpsFuture[bool] {.cps.} =
  # Ping a bounded sample before trusting a warm cache. A dead saved node
  # must never disable the ordinary DNS bootstrap path.
  let id = service.dhtIdentity()
  let known = service.dhtFindClosest(id, DhtIterativeWidth)
  if known.len > 0:
    let alive = await service.dhtRound(known, dqPing, id, service.stopSignal)
    if alive.len > 0: return true
  if not service.dhtActive: return false
  if service.bootstrapNodes.len > 0 or service.bindAddress in ["127.0.0.1", "::1"]:
    let roots = service.bootstrapRoots()
    let seeded = await service.dhtRound(roots, dqPing, id, service.stopSignal)
    return seeded.len > 0
  return await service.dhtBootstrap(fresh = true)

type RouteLookup = object
  target: NodeId
  initial: DhtNode
  stopped: CpsVoidFuture

proc bootstrapLookup(service: DhtService): RouteLookup =
  # A responsive root can be outside a still-full bucket of cached
  # routes. Keep a slot for a just-confirmed endpoint in the first turn.
  withSpinLock(service.dhtSpinLock):
    result.target = service.dhtNodeId
    result.stopped = service.stopSignal
    let latest = service.recentOrder.tail
    if latest != nil and latest.value.failCount == 0 and
        epochTime() - latest.value.lastQueried < DhtBucketRefreshSec:
      result.initial = latest.value

proc maintenanceLookup(service: DhtService, now = epochTime()): RouteLookup =
  # Choose one stale range across both families. Also refresh empty
  # ranges after a split. Rotating by attempt time stops an unreachable
  # bucket from monopolizing maintenance without marking it healthy.
  withSpinLock(service.dhtSpinLock):
    var oldest: ptr Bucket
    template select(routes: untyped) =
      for bucket in routes.buckets.mitems:
        if now - bucket.lastChanged >= DhtBucketRefreshSec and
            (bucket.nodes.len != 0 or now - bucket.lastLookup >= DhtBucketRefreshSec) and
            (oldest == nil or bucket.lastLookup < oldest.lastLookup):
          oldest = addr bucket
    if service.bindAddress.len == 0 or not service.bindAddress.isIpv6:
      select(service.dhtRoutingTable)
    if service.dhtSock != nil and service.dhtSock.domain == AF_INET6 and
        (service.bindAddress.len == 0 or service.bindAddress.isIpv6):
      select(service.dhtRoutingTable6)
    let refill = move(service.sampleRefill)
    if oldest != nil:
      oldest.lastLookup = now
      result.stopped = service.stopSignal
      result.target = oldest[].refreshTarget()
      for node in oldest.nodes:
        if result.initial.port == 0 or node.lastSeen < result.initial.lastSeen:
          result.initial = node
    elif refill != nil and not refill.finished:
      # All sample contacts were cooling down. A live subscriber can
      # request a fresh neighborhood on the normal maintenance cadence.
      result.stopped = refill
      result.target = generateNodeId()

proc populateRoutes(service: DhtService, route: RouteLookup, width, maxRounds: int): CpsVoidFuture {.cps.} =
  # Use find_node itself to confirm each referral and obtain the next
  # shortlist. Never install a referred address before it answers us.
  let lookup = DhtLookup()
  var known = service.dhtFindClosest(route.target, width)
  if route.initial.port != 0:
    lookup.consider(service, route.initial)
    known.includeOtherFamily(width - 1)
  for node in known:
    if lookup.candidates.len == width: break
    lookup.consider(service, node)
  var nearest: seq[DhtNode]
  var rounds = 0
  while rounds < maxRounds and service.dhtActive and not route.stopped.finished and
      lookup.candidates.len > 0:
    let contacts = lookup.nextCandidates(route.target, width)
    if nearest.len == K and
        xorDistance(nearest[^1].id, route.target) < xorDistance(contacts[0].id, route.target):
      break
    inc rounds
    let answers = await service.dhtRound(contacts, dqFindNode, route.target, route.stopped)
    if not service.dhtActive or route.stopped.finished: break
    for answer in answers:
      nearest.add(DhtNode(id: answer.message.responderId))
      for node in answer.message.nodes:
        lookup.consider(service, DhtNode(id: node.id, ip: unmapIpv4(node.ip), port: node.port))
    sortByXorDistance(nearest, route.target, K)

proc populateRoutes(service: DhtService): CpsVoidFuture =
  # Other subscribers can already use the responsive bootstrap roots.
  service.populateRoutes(service.bootstrapLookup(), DhtIterativeWidth, DhtIterativeMaxRounds)

proc maintainDht(service: DhtService): CpsVoidFuture {.cps.} =
  await service.loadRoutes()
  var retryMs = 10000
  var rotated = getMonoTime()
  var aged = rotated
  while service.dhtActive:
    # Rotate secrets and expire data even when a network change prevents
    # bootstrap for several minutes.
    let now = getMonoTime()
    if (now - rotated).inMilliseconds >= DhtSecretRotationMs:
      service.dhtRotateSecret()
      rotated = now
    if (now - aged).inSeconds >= int(DhtPeerStoreTtlSec / 2):
      service.dhtExpirePeers(DhtPeerStoreTtlSec)
      aged = now
    if service.needsBootstrap():
      var seeded = false
      try:
        seeded = await service.bootstrapService()
      except CatchableError:
        discard
      if not service.dhtActive: break
      # A peer's PORT ping can win while an older DNS attempt times out.
      if not seeded and not service.needsBootstrap(): seeded = true
      service.recordBootstrap(seeded)
      if not seeded:
        await sleepOrSignal(retryMs, service.stopSignal)
        retryMs = min(60000, retryMs * 2)
        continue
      retryMs = 10000
      if not service.ready.finished: service.ready.complete()
      await service.populateRoutes()
    await sleepOrSignal(DhtLookupIntervalMs, service.stopSignal)
    if not service.dhtActive: break
    let refresh = service.maintenanceLookup()
    if refresh.stopped != nil:
      # At most six queries per maintenance tick, as two independently
      # paced turns in the same FIFO as ordinary torrent lookups.
      await service.populateRoutes(refresh, Alpha, 2)
    if service.dhtActive: await service.save()

proc probePorts(service: DhtService, first: DhtPortHint): CpsFuture[seq[DhtAnswer]] =
  let request = DhtRequest()
  var nodes: seq[DhtNode]
  var current = first
  for i in 0 ..< DhtIterativeWidth:
    if current.hintActive():
      nodes.add(current.node)
      request.portHints.add(current)
    if i + 1 == DhtIterativeWidth: break
    let another = service.portHints.tryRecv()
    if not another.isSome: break
    current = another.unsafeGet()
  service.dhtRound(nodes, dqPing, service.dhtIdentity(), service.stopSignal, request)

proc confirmPortRoute(service: DhtService) =
  # A confirmed peer can wake discovery while the normal bootstrap worker
  # is backing off. Only replies matched by transaction and endpoint count.
  withSpinLock(service.dhtSpinLock):
    if service.stopSignal.finished: return
    service.bootstrapped = true
  if not service.ready.finished: service.ready.complete()

proc portHintLoop(service: DhtService): CpsVoidFuture {.cps.} =
  try:
    while service.dhtActive:
      var first = await service.portHints.recv()
      if not service.dhtActive: break
      let answers = await service.probePorts(first)
      first = DhtPortHint()
      if answers.len > 0 and service.dhtActive: service.confirmPortRoute()
  except ChannelClosed:
    discard

proc subscribeLocked(service: DhtService, stopped: CpsVoidFuture): bool =
  if service.closed or stopped.finished: return false
  if service.subscribers.len == 0:
    if service.dhtInbox.isClosed: service.resetDhtTransport()
    if not service.setupDhtSocket():
      service.dhtCleanup()
      return false
    service.idle = newCpsVoidFuture()
    service.idle.ensureShared()
    try:
      service.boundPort = service.dhtSock.localPort.uint16
    except AsyncIoError:
      service.boundPort = 0
    service.portHints = newAsyncChannel[DhtPortHint](DhtHintCapacity)
    service.portWorker = service.portHintLoop()
    service.receiver = service.dhtRecvDrainLoop()
    service.maintenance = service.maintainDht()
  service.subscribers.add(stopped)
  true

proc joinDht(service: DhtService, stopped: CpsVoidFuture): CpsFuture[bool] {.cps.} =
  await lock(service.lifecycle)
  var joined = false
  try:
    joined = service.subscribeLocked(stopped)
  finally:
    unlock(service.lifecycle)
  return joined

proc leaveDht(service: DhtService, stopped: CpsVoidFuture): CpsVoidFuture {.cps.} =
  await lock(service.lifecycle)
  var idle: CpsVoidFuture
  try:
    let index = service.subscribers.find(stopped)
    if index >= 0:
      service.subscribers.del(index)
      if service.subscribers.len == 0:
        idle = service.idle
        if not service.stopSignal.finished: service.stopSignal.complete()
        service.portHints.close()
        service.dhtInbox.closeInbox()
        await waitAll(service.receiver, service.maintenance, service.portWorker)
        service.dhtCleanup()
        service.portWorker = nil
        service.portHints = nil
        service.receiver = nil
        service.maintenance = nil
        service.dhtSecret = ""
        service.dhtPrevSecret = ""
        await service.save()
  finally:
    if idle != nil: idle.complete()
    unlock(service.lifecycle)

proc shutdown*(service: DhtService): CpsVoidFuture {.cps.} =
  ## Final stop. Wake active subscriptions, then join all transport and
  ## persistence work. This never stops the rest of a torrent client.
  if service == nil: return
  await lock(service.lifecycle)
  service.closed = true
  let idle = service.idle
  if idle == nil: service.dhtCleanup()
  var subscribers: seq[CpsVoidFuture]
  for stopped in service.subscribers: subscribers.add(stopped)
  unlock(service.lifecycle)
  for stopped in subscribers:
    if not stopped.finished: stopped.complete()
  if idle != nil: await idle
  await service.save()

proc dhtLookupDelay(client: TorrentClient, swarm: SwarmRoute): int =
  # Caller holds client.mtx. Only live, interested downloaders consume
  # useful seed capacity. A busy hybrid route must not mask its sibling.
  if client.state != csSeeding or client.config.metadataOnly: return DhtLookupIntervalMs
  if client.config.maxPeers <= 0: return 4 * DhtLookupIntervalMs
  let capacity = min(client.uploadSlotLimit, client.config.maxPeers)
  let target = max(1, if client.hasAlternate: (capacity + 1) div 2 else: capacity)
  var demand = 0
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer.uploadOpen and peer.wasConnected and not peer.slotDraining and
        peer.peerInterested and not peer.peerUploadOnly and
        client.swarmFor(peer.infoHash) == swarm and not client.peerIsSeed(peer):
      inc demand
      if demand >= target: return 4 * DhtLookupIntervalMs
  # A full peer set can still rotate. Give existing candidates time
  # to drain before seeking more, especially with no dial slots left.
  if client.pendingPeers.len >= MaxPendingPeers: return 4 * DhtLookupIntervalMs
  let busy = client.freePeerSlots <= client.rendezvousSlots.len or client.halfOpenCount >= SeedHalfOpen
  var backlog = 0
  for i in 0 ..< client.pendingPeers.len:
    let candidate {.cursor.} = client.pendingPeers[i]
    if candidate.swarm == swarm and not candidate.seedOnlyHint:
      inc backlog
      if backlog >= min(8, client.config.maxPeers):
        return (if busy: 4 else: 2) * DhtLookupIntervalMs
  if busy:
    return (if client.pendingPeers.len > 0: 2 else: 1) * DhtLookupIntervalMs
  if demand == 0: 3 * DhtInitialLookupMs else: 4 * DhtInitialLookupMs

proc jitteredLookupDelay(delay: int, target: NodeId, count: int): int =
  # Deterministically spread co-started torrents without a shared RNG.
  var mix = uint32(count)
  for b in target: mix = (mix xor uint32(b)) * 16777619'u32
  let spread = min(2500, delay div 12)
  delay + int(mix mod uint32(spread + 1))

proc discoverSwarm(client: TorrentClient, swarm: SwarmRoute): CpsVoidFuture {.cps.} =
  if swarm == srAlternate:
    # A shared service may shut down independently during a metadata wait.
    while client.dhtActive and not client.hasAlternate and
        client.routesKnown != nil and not client.routesKnown.finished:
      await waitAllOrSignal([client.routesKnown], 600_000, client.dhtStop)
    if not client.hasAlternate: return
  let target = client.swarmHash(swarm)
  let clock = DhtDiscoveryClock()
  var lookupCount = 0
  while client.dhtActive:
    # Some BEP 33 responders (including libtorrent) send only the
    # filters on a scrape. Give each wire swarm an ordinary first
    # lookup. Collect its estimate on an already scheduled refresh.
    let found = await client.dhtIterativeGetPeers(target, allowScrape = lookupCount > 0, clock = clock)
    if not client.dhtActive: break
    inc lookupCount
    discard client.events.trySend(ClientEvent(kind: cekInfo,
      errMsg: "DHT lookup #" & $lookupCount & ": " & $found &
        " peers found, " & $client.dht.dhtNodeCount & " nodes in table"))
    if lookupCount <= 5:
      await sleepOrSignal(DhtInitialLookupMs, client.dhtStop)
    else:
      var delay = DhtLookupIntervalMs
      var wake: CpsVoidFuture
      await lock(client.mtx)
      try:
        delay = jitteredLookupDelay(client.dhtLookupDelay(swarm), target, lookupCount)
        if not client.config.metadataOnly:
          wake = newCpsVoidFuture()
          wake.ensureShared()
          client.dhtRefresh[swarm] = wake
      finally:
        unlock(client.mtx)
      if wake == nil:
        await sleepOrSignal(delay, client.dhtStop)
      else:
        let started = getMonoTime()
        await waitAllOrSignal([wake], delay, client.dhtStop)
        await lock(client.mtx)
        try:
          client.dhtRefresh[swarm] = nil
        finally:
          unlock(client.mtx)
        let remaining = DhtInitialLookupMs - (getMonoTime() - started).inMilliseconds.int
        if remaining > 0 and client.dhtActive:
          await sleepOrSignal(remaining, client.dhtStop)

proc discoverPeers(client: TorrentClient): CpsVoidFuture {.cps.} =
  let service = client.dht
  while client.dhtActive and not service.ready.finished:
    await waitAllOrSignal([service.ready], 30000, client.dhtStop)
    if not client.dhtActive: return
    if service.maintenance.finished:
      if service.maintenance.hasError: raise service.maintenance.getError()
      return
    if not service.ready.finished:
      discard client.events.trySend(ClientEvent(kind: cekError, retrying: true,
        errMsg: "DHT is still waiting for a bootstrap node."))
  if not client.dhtActive: return
  discard client.events.trySend(ClientEvent(kind: cekInfo,
    errMsg: "DHT bootstrapped: " & $service.dhtNodeCount & " nodes"))
  # Independent targets and tokens, with one subscription, one transport
  # and the service-wide FIFO budget shared by every lookup round.
  let primary = client.discoverSwarm(srPrimary)
  let alternate = client.discoverSwarm(srAlternate)
  await waitAll(primary, alternate)
  if primary.hasError: raise primary.getError()
  if alternate.hasError: raise alternate.getError()

proc dhtLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  if not client.dhtActive: return
  let service = client.dht
  let joined = await service.joinDht(client.dhtStop)
  if not joined:
    if client.dhtActive:
      discard client.events.trySend(ClientEvent(kind: cekError, errMsg: "DHT unavailable"))
    return
  try:
    await client.discoverPeers()
  except CatchableError as err:
    if client.dhtActive:
      discard client.events.trySend(ClientEvent(kind: cekError, errMsg: "DHT: " & err.msg))
  await service.leaveDht(client.dhtStop)

proc dhtCleanup(client: TorrentClient) =
  if client.config.sharedDht == nil and client.dht != nil: client.dht.dhtCleanup()

# Standalone clients use the same transport helpers.
proc setupDhtSocket(client: TorrentClient): bool = client.dht.setupDhtSocket()
proc dhtRecvDrainLoop(client: TorrentClient): CpsVoidFuture = client.dht.dhtRecvDrainLoop()
proc dhtRegisterPending(client: TorrentClient, key: string, fut: CpsFuture[DhtMessage]) =
  client.dht.dhtRegisterPending(key, fut)

proc dhtBootstrap(client: TorrentClient, resolver: BootstrapResolver = nil,
                  send: BootstrapSender = nil, timeoutMs = 5000,
                  fresh = false): CpsFuture[bool] =
  if not client.dhtActive: return completedFuture(false)
  client.dht.dhtBootstrap(resolver, send, timeoutMs, fresh)
