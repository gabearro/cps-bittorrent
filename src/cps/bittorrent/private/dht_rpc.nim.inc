## Explicit BEP 44 and 51 requests share the active service's endpoint,
## FIFO permits, transaction matching, round deadlines and stop signal.

type
  DhtItemResult* = object
    ## A read returns the newest verified value. A write reports how many
    ## peers acknowledged it. errorCode preserves a KRPC rejection, if any.
    item*: DhtItem
    responses*, stored*, errorCode*: int

proc canRequest(service: DhtService): bool =
  service != nil and service.dhtActive and service.dhtSock != nil and
    not service.dhtSock.closed and not service.closed

proc collectRead(service: DhtService, lookup: DhtLookup, response: DhtAnswer,
                 target: NodeId, salt: string, afterSeq: int64, report: var DhtItemResult) =
  let msg {.cursor.} = response.message
  inc report.responses
  if msg.errorCode != 0:
    report.errorCode = msg.errorCode
    return
  for contact in msg.nodes:
    lookup.consider(service, DhtNode(id: contact.id, ip: unmapIpv4(contact.ip), port: contact.port))
  lookup.remember(response)
  if msg.itemError != 0:
    report.errorCode = msg.itemError
    return
  if msg.item.encoded.len == 0: return
  var item = msg.item
  if item.publicKey.len > 0: item.salt = salt
  if not item.verifyDhtItem(target):
    report.errorCode = if item.publicKey.len > 0: 206 else: 203
    return
  if item.publicKey.len > 0 and item.sequence <= afterSeq: return
  if report.item.encoded.len == 0 or item.sequence > report.item.sequence:
    report.item = item

proc itemExchange(service: DhtService, target: NodeId, salt: string,
                  request: DhtRequest): CpsFuture[DhtItemResult] {.cps, nosinks.} =
  var report: DhtItemResult
  if not service.canRequest or salt.len > 64:
    report.errorCode = 202
    return report
  let stopped = service.stopSignal
  let publish = request.item.encoded.len > 0
  let lookup = DhtLookup()
  for node in service.dhtFindClosest(target, 3 * K): lookup.consider(service, node)
  var round = 0
  while not stopped.finished and lookup.candidates.len > 0 and round < DhtIterativeMaxRounds:
    inc round
    let nodes = lookup.nextCandidates(target)
    let replies = await service.dhtRound(nodes, dqGetItem, target, stopped, request)
    if stopped.finished: break
    for response in replies:
      service.collectRead(lookup, response, target, salt, request.afterSeq, report)
    if not publish and report.item.encoded.len > 0 and report.item.publicKey.len == 0: break
  if not publish or stopped.finished: return report
  request.tokens = move lookup.tokens
  sortByXorDistance(lookup.storageNodes, target, K)
  var offset = 0
  while not stopped.finished and offset < lookup.storageNodes.len:
    let until = min(offset + DhtIterativeWidth, lookup.storageNodes.len)
    let batch: seq[DhtNode] = lookup.storageNodes[offset ..< until]
    let replies = await service.dhtRound(batch, dqPutItem, target, stopped, request)
    if stopped.finished: break
    for reply in replies:
      if reply.message.errorCode == 0: inc report.stored
      else: report.errorCode = reply.message.errorCode
    offset = until
  return report

proc getDhtItem*(service: DhtService, target: NodeId, salt = "",
                 afterSeq = -1'i64): CpsFuture[DhtItemResult] =
  ## Query an active service for a specific item. Supply its salt when
  ## reading a salted publication. Missing or older values have no bytes.
  ## A disabled BEP 44 service returns error code 204 without sending a query.
  if service != nil and service.features.disableItems:
    return completedFuture(DhtItemResult(errorCode: 204))
  service.itemExchange(target, salt, DhtRequest(afterSeq: afterSeq))

proc putDhtItem*(service: DhtService, item: DhtItem, cas = -1'i64): CpsFuture[DhtItemResult] =
  ## Publish once to the closest token holders found by a bounded lookup.
  ## No private key is retained or automatically reused for republication.
  ## A disabled BEP 44 service returns error code 204 without sending a query.
  if service != nil and service.features.disableItems:
    return completedFuture(DhtItemResult(errorCode: 204))
  if not service.canRequest or service.readOnly: return completedFuture(DhtItemResult(errorCode: 202))
  if cas < -1 or (cas >= 0 and item.publicKey.len == 0) or item.salt.len > 64 or
      item.publicKey.len notin [0, 32] or not item.verifyDhtItem(item.dhtItemTarget()):
    return completedFuture(DhtItemResult(errorCode: 203))
  service.itemExchange(item.dhtItemTarget(), item.salt,
    DhtRequest(afterSeq: -1, item: item, cas: cas))

const
  SamplePeriodSec = 1
  DefaultSampleIntervalMs = 10_000
  # Size this independently of the hash deduplication window. At the
  # fastest service rate a six-hour interval can cover 21600 endpoints.
  # Keep spare space for explicit requests. Never evict a live cooldown.
  DhtSampleCooldownLimit = DhtMaxSampleInterval div SamplePeriodSec + 128

proc claimSample(service: DhtService, key: string): bool =
  let now = epochTime()
  withSpinLock(service.dhtSpinLock):
    if service.sampleCooldown.getOrDefault(key) > now: return false
    if service.sampleCooldown.len >= DhtSampleCooldownLimit or
        (service.sampleCooldown.len >= 256 and now >= service.samplePruneAt):
      service.samplePruneAt = now + 60
      var expired: seq[string]
      for address, deadline in service.sampleCooldown:
        if deadline <= now: expired.add(address)
      for address in expired: service.sampleCooldown.del(address)
      if service.sampleCooldown.len >= DhtSampleCooldownLimit: return false
    service.sampleCooldown[key] = Inf
    result = true

proc finishSample(service: DhtService, key: string, stopped: CpsVoidFuture, interval: int) =
  withSpinLock(service.dhtSpinLock):
    if stopped != service.stopSignal: return
    if interval > 0: service.sampleCooldown[key] = epochTime() + interval.float
    else: service.sampleCooldown.del(key)

proc sampleDhtInfohashes(service: DhtService, node: DhtNode, target: NodeId,
                         call: DhtSampleCall): CpsFuture[DhtSamples] {.cps, nosinks.} =
  var sample: DhtSamples
  if not service.canRequest or node.port == 0: return sample
  var marker = node.id
  if marker.isZeroNodeId: marker[0] = 1
  let ip = unmapIpv4(node.ip)
  if not service.shouldAcceptDhtNode(marker, ip): return sample
  let key = peerKey(ip, node.port)
  if not service.claimSample(key): return sample
  let transport = service.stopSignal
  let stopped = if call == nil: transport else: call.cancel
  var endpoint = node
  endpoint.ip = if isIpv6(ip): canonicalizeIpv6(ip) else: ip
  try:
    let replies = await service.dhtRound(@[endpoint], dqSampleInfohashes, target, stopped)
    # A stop can race the pacing delay after a valid response. Keep the
    # advertised interval even if the caller no longer wants the hashes.
    if replies.len > 0:
      sample = replies[0].message.samples
      # Some nodes implement only the find_node fallback. Their
      # referrals can still bring the next lease call to a BEP 51 node.
      if call != nil: call.referrals = replies[0].message.nodes
  finally:
    var interval = sample.interval
    if call != nil:
      # Some nodes answer unknown methods as find_node. Leave these and
      # silent contacts alone longer than nodes providing useful samples.
      interval = max(interval, if not sample.supported: 900
                               elif sample.hashes.len == 0: 600 else: 300)
    service.finishSample(key, transport, interval)
  if stopped.finished: return DhtSamples()
  return sample

proc sampleDhtInfohashes*(service: DhtService, node: DhtNode,
                          target: NodeId): CpsFuture[DhtSamples] =
  ## Ask just the supplied endpoint for a sample. No referrals are followed.
  ## Repeated requests to this node respect its advertised refresh interval.
  service.sampleDhtInfohashes(node, target, nil)
