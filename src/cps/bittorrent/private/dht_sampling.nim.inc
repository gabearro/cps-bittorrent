## An optional subscriber to the normal service. No background crawl,
## additional socket or parallel lookup graph. Calls use the same permit
## queue and per-endpoint cooldowns as explicit sampling.

proc sampleInFlight(service: DhtService, owner: CpsVoidFuture): DhtSampleCall =
  withSpinLock(service.dhtSpinLock):
    if service.sampleCall != nil and service.sampleCall.owner == owner:
      result = service.sampleCall

proc clearSampleLease(lease: DhtSampleLease) =
  let service = lease.service
  withSpinLock(service.dhtSpinLock):
    if service.sampleRefill == lease.stopped: service.sampleRefill = nil
    reset(lease.referrals)
    reset(lease.remainder)
    reset(lease.recentHashes)
    reset(lease.recent)

proc holdSampleLease(lease: DhtSampleLease): CpsVoidFuture {.cps.} =
  let service = lease.service
  let stopped = lease.stopped
  let attached = await lease.joined
  if not attached: return
  await stopped
  # shutdown() completes the same signal as close(). Only retire our own
  # sample, and drain it before the last subscriber can replace the socket.
  let call = service.sampleInFlight(stopped)
  if call != nil:
    call.cancel.complete()
    await call.drained
  lease.clearSampleLease()
  await service.leaveDht(stopped)

proc openDhtSampleLease*(service: DhtService): DhtSampleLease =
  ## Start ordinary DHT bootstrap if necessary, without adding a torrent.
  ## The lease does not send sampling requests by itself. Use dhtHealth.ready
  ## to monitor bootstrap. A closed or unavailable service yields an inactive lease.
  if service == nil or service.closed: return nil
  result = DhtSampleLease(service: service, stopped: newCpsVoidFuture())
  result.stopped.ensureShared()
  result.joined = service.joinDht(result.stopped)
  result.released = result.holdSampleLease()

proc active*(lease: DhtSampleLease): bool =
  ## True while opening or subscribed, including during bootstrap retries.
  lease != nil and not lease.stopped.finished and not lease.service.closed and
    not lease.released.finished

proc waitForSampleBootstrap*(lease: DhtSampleLease): CpsVoidFuture {.cps.} =
  ## Wait for the first usable routes or the end of this subscription.
  ## No sample is sent. Check active before starting the first batch.
  if not lease.active: return
  # A previous subscription may still be retiring the last socket.
  # Only read ready after the lease has joined the new transport.
  if not lease.joined.finished: await waitAll(lease.joined)
  if lease.joined.hasError or not lease.joined.read(): return
  while lease.active and not lease.service.ready.finished:
    await waitAllOrSignal([lease.service.ready], 60_000, lease.stopped)

proc close*(lease: DhtSampleLease): CpsVoidFuture =
  ## Stop this subscription immediately and join its cleanup. Other DHT
  ## subscribers remain active. Safe to repeat or cancel the returned wait.
  if lease == nil: return completedVoidFuture()
  lease.stopped.complete()
  completionView(lease.released)

const
  SampleRemainderLimit = DhtPacketLimit div NodeIdLen
  SampleBatchLimit = SampleRemainderLimit
  # Include both remote hashes and local announcements. Consuming a
  # partial reply is not a network request and need not wait for the wire.
  SampleHashHistory = (DhtMaxSamples + SampleRemainderLimit) *
    (BucketRefreshInterval div SamplePeriodSec)
  SampleReferralLimit = 4 * K

proc expireHashes(lease: DhtSampleLease, now: MonoTime) =
  while lease.recent.len > 0 and
      (now - lease.recent.peekFirst.at).inSeconds >= BucketRefreshInterval:
    lease.recentHashes.excl(lease.recent.popFirst().hash)

proc rememberHashes(lease: DhtSampleLease, hashes: openArray[NodeId], now: MonoTime) =
  for hash in hashes:
    if lease.recent.len >= SampleHashHistory:
      lease.recentHashes.excl(lease.recent.popFirst().hash)
    lease.recentHashes.incl(hash)
    lease.recent.addLast((hash, now))

proc takeRemainder(lease: DhtSampleLease, limit: int, now: MonoTime): seq[NodeId] =
  if lease.remainder.len == 0: return
  if (now - lease.remainderAt).inSeconds >= BucketRefreshInterval:
    lease.remainder.clear()
    return
  lease.expireHashes(now)
  while lease.remainder.len > 0 and result.len < limit:
    let hash = lease.remainder.popFirst()
    if not hash.isZeroNodeId and hash notin lease.recentHashes and hash notin result:
      result.add(hash)
  lease.rememberHashes(result, now)

proc sampleContact(service: DhtService, now: float): DhtNode =
  # Include endpoints that answered a transaction even if their routing
  # buckets were full. Incoming queries and cached addresses do not count.
  # Reservoir sampling keeps both address families available in one pass.
  service.pruneRecentContacts(now)
  var sample: array[bool, DhtNode]
  var count: array[bool, int]
  for key, entry in service.recentByEndpoint:
    let node {.cursor.} = entry.value
    let v6 = isIpv6(node.ip)
    if node.failCount != 0 or node.id == service.dhtNodeId or
        (v6 and service.dhtSock.domain == AF_INET) or
        service.sampleCooldown.getOrDefault(key) > now: continue
    inc count[v6]
    if btRand(count[v6]) == 0: sample[v6] = node
  for v6 in [service.preferSample6, not service.preferSample6]:
    if count[v6] > 0:
      service.preferSample6 = not v6
      return sample[v6]

proc rememberReferrals(lease: DhtSampleLease, contacts: seq[CompactNodeInfo], now: float) =
  # Only a matched reply to this lease can supply candidates. Keep the
  # shortlist in memory, separate from confirmed routes and the disk cache.
  let service = lease.service
  for contact in contacts:
    if lease.referrals.len >= SampleReferralLimit: break
    let ip = unmapIpv4(contact.ip)
    if contact.port == 0 or contact.id == service.dhtNodeId or
        (service.dhtSock.domain == AF_INET and isIpv6(ip)) or
        not service.shouldAcceptDhtNode(contact.id, ip): continue
    let host = if isIpv6(ip): canonicalizeIpv6(ip) else: ip
    if host == service.bindAddress and contact.port == service.boundPort: continue
    let key = peerKey(host, contact.port)
    if key in service.recentByEndpoint or service.sampleCooldown.getOrDefault(key) > now: continue
    lease.referrals.addNodeIfEndpointNew(DhtNode(id: contact.id, ip: host,
      port: contact.port, lastSeen: now))

proc sampleReferral(lease: DhtSampleLease, now: float): DhtNode =
  let service = lease.service
  # Recheck at dispatch. A concurrent torrent may have already verified
  # the node, or a different lease may have obtained a refresh interval.
  var index = -1
  var i = 0
  while i < lease.referrals.len:
    let node = lease.referrals[i]
    let key = peerKey(node.ip, node.port)
    if now - node.lastSeen > DhtBucketRefreshSec or node.id == service.dhtNodeId or
        key in service.recentByEndpoint or service.sampleCooldown.getOrDefault(key) > now:
      lease.referrals.delete(i)
      continue
    if index < 0: index = i
    if isIpv6(node.ip) == service.preferSample6:
      index = i
      break
    inc i
  if index >= 0:
    result = lease.referrals[index]
    lease.referrals.delete(index)
    service.preferSample6 = not isIpv6(result.ip)

proc beginSample(lease: DhtSampleLease, limit: int, minIntervalMs = DefaultSampleIntervalMs): tuple[
    call: DhtSampleCall, node: DhtNode, buffered: seq[NodeId]] =
  let service = lease.service
  let now = getMonoTime()
  withSpinLock(service.dhtSpinLock):
    if not lease.active or not service.canRequest or not service.bootstrapped or
        not service.ready.finished or service.sampleCall != nil:
      return
    result.buffered = lease.takeRemainder(limit, now)
    if result.buffered.len > 0 or now < service.nextSample: return
    let timestamp = epochTime()
    if lease.preferReferral: result.node = lease.sampleReferral(timestamp)
    if result.node.port == 0: result.node = service.sampleContact(timestamp)
    if result.node.port == 0 and not lease.preferReferral:
      result.node = lease.sampleReferral(timestamp)
    if result.node.port == 0:
      service.sampleRefill = lease.stopped
      if service.dhtPeerStore.peers.len == 0: return
    else:
      service.sampleRefill = nil
    lease.preferReferral = result.node.lastQueried > 0
    result.call = DhtSampleCall(owner: lease.stopped, cancel: newCpsVoidFuture(),
                                drained: newCpsVoidFuture())
    result.call.cancel.ensureShared()
    result.call.drained.ensureShared()
    service.sampleCall = result.call
    let interval = clamp(minIntervalMs, SamplePeriodSec * 1000, DhtMaxSampleInterval * 1000)
    service.nextSample = now + initDuration(milliseconds = interval)

proc finishBatch(lease: DhtSampleLease, call: DhtSampleCall, remote: DhtSamples,
                 limit: int): seq[NodeId] =
  let service = lease.service
  let now = getMonoTime()
  withSpinLock(service.dhtSpinLock):
    service.sampleCall = nil
    if call.cancel.finished or not lease.active: return
    let timestamp = epochTime()
    lease.rememberReferrals(call.referrals, timestamp)
    lease.expireHashes(now)
    template fresh(candidate: NodeId): bool =
      not candidate.isZeroNodeId and candidate notin lease.recentHashes and candidate notin result
    template offer(value: NodeId) =
      let candidate = value
      if result.len < limit and fresh(candidate): result.add(candidate)
    # Give both sources room when the local store alone could fill the batch.
    var offset = 0
    while offset < remote.hashes.len and result.len < (limit + 1) div 2:
      offer(remote.hashes[offset])
      inc offset
    # Local samples come only from live, token-validated announce_peer
    # records, never get_peers requests or routing-table targets.
    let local = service.dhtPeerStore.sampleInfohashes(timestamp)
    for hash in local.hashes:
      for peer in service.dhtPeerStore.peers[hash]:
        if timestamp - peer.addedAt < DhtPeerTtl and service.shouldAcceptDhtAddress(peer.ip):
          offer(hash)
          break
      if result.len == limit: break
    for i in offset ..< remote.hashes.len:
      let candidate = remote.hashes[i]
      if not fresh(candidate): continue
      if result.len < limit:
        result.add(candidate)
      elif lease.remainder.len < SampleRemainderLimit and candidate notin lease.remainder:
        lease.remainder.addLast(candidate)
        lease.remainderAt = now
    lease.rememberHashes(result, now)

proc sampleInfohashBatch*(lease: DhtSampleLease, limit = 8,
                          minIntervalMs = DefaultSampleIntervalMs): CpsFuture[seq[NodeId]] =
  ## Return up to one packet's worth of candidate hashes, never torrent metadata.
  ## The caller must independently verify metadata and apply privacy policy.
  ## Empty when opening, busy, cooling down or out of eligible contacts and
  ## local announcements. Return unused hashes from the previous reply
  ## first. At most one request per call, one active batch per service and
  ## a service-wide minimum of one second between new requests. The default
  ## is ten seconds. Changing the pace never shortens a node's own refresh
  ## interval or a deadline already issued. A subsequent request can use a
  ## fresh referral. Only a matching reply can confirm the endpoint.
  ## Cancelling the returned future stops just this batch.
  if limit <= 0 or not lease.active or not lease.joined.finished or
      lease.joined.hasError or not lease.joined.read():
    return completedFuture(newSeq[NodeId]())
  let count = min(limit, SampleBatchLimit)
  let (call, node, buffered) = lease.beginSample(count, minIntervalMs)
  if call == nil: return completedFuture(buffered)
  let view = newCpsFuture[seq[NodeId]]()
  view.ensureShared()
  view.pinFutureRuntime()
  view.addCallback(proc() = call.cancel.complete())
  let service = lease.service
  # BEP 51 target steers the returned contacts, not the sampled hashes.
  # A constant local target keeps returning the same small neighborhood.
  var target = generateNodeId()
  if target == service.dhtIdentity(): target[0] = target[0] xor 1
  let sample = if node.port == 0: completedFuture(DhtSamples())
               else: service.sampleDhtInfohashes(node, target, call)
  sample.addCallback(proc() =
    let remote = if sample.hasError: DhtSamples() else: sample.read()
    let hashes = lease.finishBatch(call, remote, count)
    if not view.finished: view.complete(hashes)
    call.drained.complete()
  )
  result = view
