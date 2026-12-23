## An optional subscriber to the normal service. No background crawl,
## additional socket or parallel lookup graph. Calls use the same permit
## queue and per-endpoint cooldowns as explicit sampling.

proc sampleInFlight(service: DhtService, owner: CpsVoidFuture): DhtSampleCall =
  withSpinLock(service.dhtSpinLock):
    if service.sampleCall != nil and service.sampleCall.owner == owner:
      result = service.sampleCall

proc holdSampleLease(service: DhtService, joined: CpsFuture[bool],
                     stopped: CpsVoidFuture): CpsVoidFuture {.cps.} =
  let attached = await joined
  if not attached: return
  await stopped
  # shutdown() completes the same signal as close(). Only retire our own
  # sample, and drain it before the last subscriber can replace the socket.
  let call = service.sampleInFlight(stopped)
  if call != nil:
    call.cancel.complete()
    await call.drained
  await service.leaveDht(stopped)

proc openDhtSampleLease*(service: DhtService): DhtSampleLease =
  ## Start ordinary DHT bootstrap if necessary, without adding a torrent.
  ## The lease does not send sampling requests by itself. Use dhtHealth.ready
  ## to monitor bootstrap. A closed or unavailable service yields an inactive lease.
  if service == nil or service.closed: return nil
  result = DhtSampleLease(service: service, stopped: newCpsVoidFuture())
  result.stopped.ensureShared()
  result.joined = service.joinDht(result.stopped)
  result.released = service.holdSampleLease(result.joined, result.stopped)

proc active*(lease: DhtSampleLease): bool =
  ## True while opening or subscribed, including during bootstrap retries.
  lease != nil and not lease.stopped.finished and not lease.service.closed and
    not lease.released.finished

proc close*(lease: DhtSampleLease): CpsVoidFuture =
  ## Stop this subscription immediately and join its cleanup. Other DHT
  ## subscribers remain active. Safe to repeat or cancel the returned wait.
  if lease == nil: return completedVoidFuture()
  lease.stopped.complete()
  completionView(lease.released)

proc sampleContact(service: DhtService, now: float): DhtNode =
  # Under dhtSpinLock. Alternate families when both have usable routes.
  # Choose without materializing another routing table or sorting by ID.
  for prefer6 in [service.preferSample6, not service.preferSample6]:
    if prefer6 and service.dhtSock.domain == AF_INET: continue
    let routes {.cursor.} = if prefer6: service.dhtRoutingTable6 else: service.dhtRoutingTable
    var count = 0
    for bucket in routes.buckets:
      for node in bucket.nodes:
        if node.port == 0 or node.failCount != 0 or node.lastQueried <= 0 or
            now - node.lastQueried > DhtBucketRefreshSec or
            service.sampleCooldown.getOrDefault(peerKey(node.ip, node.port)) > now:
          continue
        inc count
        if btRand(count) == 0: result = node
    if count > 0:
      service.preferSample6 = not prefer6
      return

proc beginSample(lease: DhtSampleLease): tuple[call: DhtSampleCall, node: DhtNode] =
  let service = lease.service
  let now = getMonoTime()
  withSpinLock(service.dhtSpinLock):
    if not lease.active or not service.canRequest or not service.bootstrapped or
        not service.ready.finished or service.sampleCall != nil or now < service.nextSample:
      return
    result.node = service.sampleContact(epochTime())
    if result.node.port == 0 and service.dhtPeerStore.peers.len == 0: return
    result.call = DhtSampleCall(owner: lease.stopped, cancel: newCpsVoidFuture(),
                                drained: newCpsVoidFuture())
    result.call.cancel.ensureShared()
    result.call.drained.ensureShared()
    service.sampleCall = result.call
    service.nextSample = now + initDuration(seconds = 10)

proc finishBatch(lease: DhtSampleLease, call: DhtSampleCall, remote: DhtSamples,
                 limit: int): seq[NodeId] =
  let service = lease.service
  let now = getMonoTime()
  withSpinLock(service.dhtSpinLock):
    service.sampleCall = nil
    if call.cancel.finished or not lease.active: return
    while lease.recent.len > 0 and (now - lease.recent.peekFirst.at).inSeconds >= 900:
      discard lease.recent.popFirst()
    template offer(value: NodeId) =
      let candidate = value
      if result.len < limit and not candidate.isZeroNodeId and candidate notin result:
        var known = false
        for item in lease.recent:
          if item.hash == candidate:
            known = true
            break
        if not known: result.add(candidate)
    # Give both sources room when the local store alone could fill the batch.
    var offset = 0
    while offset < remote.hashes.len and result.len < (limit + 1) div 2:
      offer(remote.hashes[offset])
      inc offset
    # Local samples come only from live, token-validated announce_peer
    # records, never get_peers requests or routing-table targets.
    let timestamp = epochTime()
    let local = service.dhtPeerStore.sampleInfohashes(timestamp)
    for hash in local.hashes:
      for peer in service.dhtPeerStore.peers[hash]:
        if timestamp - peer.addedAt < DhtPeerTtl and service.shouldAcceptDhtAddress(peer.ip):
          offer(hash)
          break
      if result.len == limit: break
    for i in offset ..< remote.hashes.len:
      offer(remote.hashes[i])
    for hash in result:
      if lease.recent.len == DhtSampleHistory: discard lease.recent.popFirst()
      lease.recent.addLast((hash, now))

proc sampleInfohashBatch*(lease: DhtSampleLease, limit = 8): CpsFuture[seq[NodeId]] =
  ## Return up to min(limit, 16) candidate hashes, never torrent metadata.
  ## The caller must independently verify metadata and apply privacy policy.
  ## Empty when opening, busy, cooling down or out of eligible contacts and
  ## local announcements. At most one confirmed contact per call, one active
  ## batch per service and ten seconds between starts. No referrals followed.
  ## Cancelling the returned future stops just this batch.
  if limit <= 0 or not lease.active or not lease.joined.finished or
      lease.joined.hasError or not lease.joined.read():
    return completedFuture(newSeq[NodeId]())
  let (call, node) = lease.beginSample()
  if call == nil: return completedFuture(newSeq[NodeId]())
  let count = min(limit, 16)
  let view = newCpsFuture[seq[NodeId]]()
  view.ensureShared()
  view.pinFutureRuntime()
  view.addCallback(proc() = call.cancel.complete())
  let service = lease.service
  let sample = if node.port == 0: completedFuture(DhtSamples())
               else: service.sampleDhtInfohashes(node, service.dhtIdentity(), call)
  sample.addCallback(proc() =
    let remote = if sample.hasError: DhtSamples() else: sample.read()
    let hashes = lease.finishBatch(call, remote, count)
    if not view.finished: view.complete(hashes)
    call.drained.complete()
  )
  result = view
