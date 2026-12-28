## Per-torrent unchoking. Everything here runs under the torrent lock.
## Decisions enqueue messages, but never wait for the peer or a rate token.

type
  UploadRank = object
    peer: PeerConn
    score, tie: float
    order: int
  UploadPicks = object
    regular: HeapQueue[UploadRank]
    incumbent, alternative, preferred: PeerConn
    alternatives: int

proc uploadCandidate(p: PeerConn): bool {.inline.} =
  p.uploadOpen and p.peerInterested and not p.slotDraining

proc nearUploadCap(sample: UploadSchedulingStats, limit: float): bool {.inline.} =
  limit > 0 and sample.payloadBytes.float >= limit * sample.intervalSeconds * 0.94

proc uploadSample(client: TorrentClient, seconds, limit: float,
                  uploaded: int64): UploadSchedulingStats =
  result.intervalSeconds = seconds
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if not p.uploadCandidate: continue
    if p.uploadRetrySize > 0:
      if not p.canQueueUpload(p.uploadRetrySize) or not client.disk.canQueueDiskRead(p):
        inc result.deferred
        continue
      p.uploadRetrySize = 0
      p.uploadHistory.retrying = true
      p.uploadHistory.dryRounds = 0
    inc result.interested
    if p.amChoking:
      inc result.waiting
      if not p.uploadHistory.sampled: inc result.untried
      elif p.preferSeedOffer: inc result.returning
    else:
      inc result.granted
      p.uploadHistory.sampled = true
      let payload = p.bytesUploaded - p.prevBytesUploaded
      if payload > 0:
        inc result.sending
        result.payloadBytes += payload
        p.uploadHistory.dryRounds = 0
      elif p.hasPendingUpload or client.disk.hasUploadRead(p):
        # A peer waiting on our disk, a paced writer or a blocked socket
        # has already requested data. Don't treat it as an unused offer.
        inc result.pending
        p.uploadHistory.dryRounds = 0
      else:
        if p.uploadHistory.dryRounds < 2: inc p.uploadHistory.dryRounds
        if p.uploadHistory.dryRounds >= 2: inc result.idle
  # A peer can finish and disconnect between ticks. Its successful writes
  # still used uplink capacity. Don't mistake departures for congestion.
  if client.uploadControl.lastSample > 0:
    result.payloadBytes = max(result.payloadBytes, uploaded - client.uploadControl.lastUploaded)
  result.rateLimited = result.nearUploadCap(limit) or
    (limit > 0 and client.adaptiveSeed and client.bandwidthLimiter.hasBandwidthWaiters(Upload))
  result.queuePressure = client.uploadBudget.queuedBytes >= MaxQueuedUploadBytes * 3 div 4 or
    (client.disk != nil and client.disk.uploads.len >= DiskReadPressure)

proc blockedGrants(sample: UploadSchedulingStats): bool {.inline.} =
  # Every incumbent is sending or has actual work. A silent offer should
  # rotate instead of triggering growth, even if other writers are busy.
  sample.pending > 0 and sample.sending + sample.pending == sample.granted and
    sample.untried + sample.returning > 0

proc adaptUploadSlots(client: TorrentClient, sample: UploadSchedulingStats, now, limit: float) =
  # Measure the marginal goodput of changing concurrency. A faster sender
  # with spare capacity can serve many slow receivers. On a shared bottleneck
  # more recipients only split the same bandwidth and take longer per piece.
  let c = addr client.uploadControl
  let ceiling = slotCeiling(limit)
  let elapsed = now - c.lastSample
  let seeding = client.state == csSeeding
  if c.target == 0 or elapsed <= 0 or elapsed > 3 * UnchokeIntervalMs.float / 1000 or
      c.seeding != seeding or c.lastLimit != limit:
    # Do not learn across a pause, clock change, transition or rate change.
    let target = if c.target > 0: c.target else: MaxUnchokedPeers
    c[] = UploadControl(target: min(target, ceiling), lastSample: now,
                        seeding: seeding, lastLimit: limit)
    return
  c.lastSample = now
  let rate = sample.payloadBytes.float / elapsed
  let previous = c.lastRate
  let lastSending = c.lastSending
  c.lastRate = rate
  c.lastSending = sample.sending
  let demand = min(ceiling, max(MaxUnchokedPeers, sample.interested))
  let seed = client.adaptiveSeed
  let busy = sample.rateLimited or sample.queuePressure
  if rate > 0 or sample.pending == 0: c.stalledProbe = false
  if sample.granted == 0 or rate <= 0:
    # Keep offering slots to new candidates. Lack of requests is not a
    # throughput sample and should not open dozens of empty queues.
    c.baselineSlots = 0
    if seed and not busy and not c.stalledProbe and sample.blockedGrants and
        sample.granted == c.target and c.target < demand:
      # No completed blocks to estimate a rate. Try one bounded group of
      # waiting receivers without cancelling writes or opening new slots
      # on every tick if the whole disk or uplink has stopped.
      c.stalledProbe = true
      c.baselineSlots = c.target
      c.baselineRate = 0
      c.baselineSending = 0
      c.target = min(demand, c.target + MaxUnchokedPeers)
      return
    if previous <= 0 and sample.pending == 0: c.target = min(ceiling, MaxUnchokedPeers)
    if sample.granted == 0:
      c.settle = 0
      c.narrowing = false
    return
  if c.target > demand or sample.granted < c.target:
    c.target = min(c.target, demand)
    c.baselineSlots = 0
    return
  let dropped = previous > 0 and rate < previous * 0.65
  # A newly productive optimistic grant changes the demand estimate even
  # when it raises aggregate throughput by less than the link-change test.
  let filled = seed and not busy and lastSending < sample.sending and
    sample.sending == c.target and rate >= previous * 1.04
  let recovered = previous > 0 and (rate > previous * 1.35 or filled)
  if dropped or recovered:
    c.settle = 0
    # Lost interest can lower the aggregate rate without any congestion.
    c.narrowing = dropped and (not seed or busy or sample.sending == sample.granted)
  if c.baselineSlots > 0:
    let growing = c.target > c.baselineSlots
    # Near the hard cap, even perfect scaling from 62 to 64 recipients
    # gains only 3.2%. Require at most half the proportional gain.
    let gain = min(0.04, (c.target - c.baselineSlots).float / (2 * c.baselineSlots).float)
    let improved = if growing: rate >= c.baselineRate * (1.0 + gain)
                   else: rate >= c.baselineRate * 0.97
    let baseline = c.baselineSlots
    c.baselineSlots = 0
    if not improved:
      # Removing a third of the receivers can itself cost a third of the
      # payload. Always restore the established count before another trial.
      let perSlotCollapse = rate * baseline.float < c.baselineRate * c.target.float * 0.65
      c.target = min(demand, baseline)
      let noNewDemand = seed and growing and not busy and sample.sending <= c.baselineSending
      if seed and growing and not busy and c.baselineSending == baseline:
        # Leave room to explore without gambling the last productive
        # receiver on a peer that may never actually request anything.
        c.target = min(demand, baseline + 1)
      c.backoff = min(12, max(3, c.backoff * 2))
      # Undoing an unsuccessful probe is not a sudden link recovery.
      if not perSlotCollapse: c.lastRate = c.baselineRate
      c.settle = if perSlotCollapse and dropped: 1 else: c.backoff
      c.quiet = 0
      c.narrowing = (growing and not noNewDemand or perSlotCollapse and dropped) and
        c.target > MaxUnchokedPeers
      return
    c.backoff = 0
    if not growing:
      c.settle = 1
      c.narrowing = not recovered
      return
  let keep = max(MaxUnchokedPeers, sample.sending + sample.pending + 1)
  if seed and sample.untried == 0 and sample.idle > 0 and c.target > keep:
    # Keep one exploratory slot after everyone has had an offer. Two dry
    # grants can alternate their grace intervals without ever expiring
    # together. Retire only the ones whose response window has ended.
    c.target = max(keep, c.target - sample.idle)
    c.narrowing = false
    return
  if seed and not busy and sample.idle > 0: c.narrowing = false
  if c.settle > 0:
    dec c.settle
    return
  var trial = c.target
  let active = if seed: sample.sending == c.target or
                  (sample.sending == c.target - 1 and sample.untried > 0) or
                  sample.blockedGrants
               else: sample.sending * 2 >= c.target
  if busy or c.narrowing:
    if seed and not c.narrowing and not sample.queuePressure and sample.sending == c.target:
      # Hitting the cap with every receiver active is a successful fit.
      # Cutting proven grants here periodically creates a throughput dip.
      c.quiet = 0
      return
    inc c.quiet
    if c.target <= MaxUnchokedPeers:
      c.narrowing = false
    elif c.narrowing or c.quiet >= 2:
      # On a hidden bottleneck a single step down is the only low sample.
      # Continue trying smaller grants until a cut costs useful throughput.
      trial = max(MaxUnchokedPeers, c.target * 3 div 4)
  elif active and sample.interested > c.target and c.target < ceiling:
    # Grow geometrically, bounded by actual interest. A full-power probe
    # costs one interval and is rolled back on a throughput plateau.
    let extra = (c.target + 1) div 2
    let step = if seed and sample.blockedGrants: MaxUnchokedPeers
               elif seed: max(MaxUnchokedPeers, extra)
               else: extra
    trial = min(demand, c.target + step)
    c.quiet = 0
  else:
    c.quiet = 0
  if trial != c.target:
    c.baselineSlots = c.target
    c.baselineSending = sample.sending
    c.baselineRate = rate
    c.target = trial
    c.quiet = 0

proc `<`(a, b: UploadRank): bool {.inline.} =
  if a.score != b.score: return a.score < b.score
  if a.tie != b.tie: return a.tie < b.tie
  a.order > b.order

proc uploadRank(client: TorrentClient, p: PeerConn, order: int,
                seconds: float, automatic: bool): UploadRank =
  let down = p.bytesDownloaded - p.prevBytesDownloaded
  let up = p.bytesUploaded - p.prevBytesUploaded
  let h = addr p.uploadHistory
  let useful = p.contributedBytes
  let received = max(0'i64, useful - h.contributed).float / seconds
  let sent = max(0'i64, up).float / seconds
  h.contributed = useful
  p.prevBytesDownloaded = p.bytesDownloaded
  p.prevBytesUploaded = p.bytesUploaded
  result = UploadRank(peer: p, order: order)
  let reciprocal = client.config.uploadPolicy == uspReciprocal and client.state == csDownloading
  if automatic:
    # Remember one previous interval. A small incumbent preference avoids
    # swapping equally productive receivers for measurement noise.
    let bonus = if p.amChoking: 1.0 else: 1.05
    let outgoing = (sent * 0.75 + h.sentRate * 0.25) * bonus
    let incoming = (received * 0.75 + h.receivedRate * 0.25) * bonus
    h.sentRate = sent
    h.receivedRate = received
    if not p.peerInterested:
      h.dryRounds = 0
      h.offered = 0
      h.sampled = false
    elif up > 0:
      h.dryRounds = 0
    if p.peerInterested and h.offered == 0: h.offered = client.uploadRound
    result.score = if h.dryRounds >= 2: -1.0
                   elif reciprocal: incoming
                   else: outgoing
    result.tie = if reciprocal: outgoing else: 0.0
    if client.adaptiveSeed and result.score <= 0:
      # Give a new grant a full interval to respond. Keep a request that
      # is still being serviced ahead of an untested receiver. Break ties
      # among dry offers by age, not by position in the peer table.
      if not p.amChoking and h.dryRounds < 2:
        result.tie = if h.dryRounds == 0: 3.0 else: 1.0
      elif h.retrying:
        # A legacy peer must reissue a request after CHOKE. It has shown
        # demand even if the full queue prevented the first payload.
        result.tie = 2.0
      else:
        # A failed growth trial may have ended after one silent sample.
        # A withdrawn grant needs no further grace ahead of a new peer.
        if p.amChoking and h.dryRounds > 0: result.score = -1.0
        result.tie = -float(h.offered)
  else:
    result.score = if reciprocal: down.float else: up.float
  if client.config.uploadPolicy == uspRoundRobin:
    result.score = -p.lastUploadGrant.float
    result.tie = 0
  elif client.state == csSeeding and client.config.uploadPolicy == uspReciprocal and
      result.score > 0 and p.uploadCandidate and p.availabilityKnown and
      client.servingScarce(p, up > 0):
    # Prefer a scarce block among similarly productive receivers. Keep
    # real byte rates for capacity adaptation, the optimistic turn for new
    # peers, and the explicit fastest/round-robin policies unchanged.
    result.score *= 1.125

proc considerProbe(client: TorrentClient, pool: var UploadPicks, p: PeerConn,
                   automatic: bool) =
  if p.cachedAddr == client.optimisticPeerKey:
    pool.incumbent = p
    return
  inc pool.alternatives
  if automatic:
    # FIFO among continuously interested peers. New arrivals join at the
    # current round, so a busy swarm cannot starve the oldest waiter.
    if pool.alternative == nil or p.uploadHistory.offered < pool.alternative.uploadHistory.offered or
        (client.adaptiveSeed and p.uploadHistory.offered == pool.alternative.uploadHistory.offered and
         not p.amChoking and pool.alternative.amChoking and p.uploadHistory.dryRounds < 2):
      pool.alternative = p
    if client.adaptiveSeed and p.amChoking and p.preferSeedOffer and
        (pool.preferred == nil or p.uploadHistory.offered < pool.preferred.uploadHistory.offered):
      pool.preferred = p
  elif btRand(pool.alternatives) == 0:
    pool.alternative = p

proc startUploadSampling(client: TorrentClient, now: float) =
  # Seed the clock and the counter together so the first demand wake can
  # use a real rate even when it arrives well before the ordinary timer.
  let limit = client.bandwidthLimiter.effectiveRate(Upload)
  client.uploadControl = UploadControl(target: client.uploadSlotLimit(limit),
    lastSample: now, lastLimit: limit, seeding: client.state == csSeeding)
  if client.pieceMgr != nil: client.uploadControl.lastUploaded = client.pieceMgr.uploaded

proc refreshUnchokes(client: TorrentClient, now: float) =
  if client.state notin {csDownloading, csSeeding}: return
  let automatic = client.config.uploadSlots <= 0
  let seconds = if client.uploadControl.lastSample > 0 and now > client.uploadControl.lastSample:
                  now - client.uploadControl.lastSample
                else: UnchokeIntervalMs.float / 1000
  let seed = client.adaptiveSeed
  client.uploadCheckSoon = false
  inc client.uploadRound
  let limit = client.bandwidthLimiter.effectiveRate(Upload)
  let uploaded = if client.pieceMgr != nil: client.pieceMgr.uploaded else: 0'i64
  var sample = client.uploadSample(seconds, limit, uploaded)
  if automatic: client.adaptUploadSlots(sample, now, limit)
  else: client.uploadControl = UploadControl(lastSample: now)
  client.uploadControl.lastUploaded = uploaded
  let slots = client.uploadSlotLimit(limit)
  sample.target = slots
  # If explicitly restricted to one slot, spend one in three rounds
  # exploring. Otherwise keep a single independent optimistic grant.
  let probe = slots > 1 or client.uploadRound mod 3 == 0
  let regular = slots - ord(probe)
  let full = seed and sample.rateLimited and sample.sending == slots and
    sample.waiting > 0 and not sample.queuePressure
  # Speed up exploration only when enough new or proven demand is
  # waiting to fill every slot again. Silent offers don't keep a seed
  # on the faster rotation indefinitely.
  let crowded = full and sample.untried + sample.returning > slots
  let period = if crowded: UnchokeIntervalMs.float / 1000 else: OptimisticUnchokeSec
  let due = now < client.optimisticSince or now - client.optimisticSince >= period
  var pool: UploadPicks
  for order, key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if p == nil or p.state != psActive: continue
    var candidate = client.uploadRank(p, order, seconds, automatic)
    if not p.uploadCandidate or p.uploadRetrySize > 0: continue
    if full and candidate.score > 0:
      # At identical rates, favor receivers served least so far. Keep the
      # optimistic peer in its slot until rotation, then let it earn a
      # regular grant. Rate remains the primary key for every receiver.
      candidate.tie = if not due and p.cachedAddr == client.optimisticPeerKey: -Inf
                      else: -p.bytesUploaded.float
    # The min-heap contains the exact best K scores for the chosen budget.
    # Each other peer enters the optimistic pool once, even when displaced.
    if pool.regular.len < regular:
      pool.regular.push(candidate)
      continue
    if regular > 0 and pool.regular[0] < candidate:
      candidate = pool.regular.replace(candidate)
    if probe: client.considerProbe(pool, candidate.peer, automatic)

  let dry = seed and pool.incumbent != nil and pool.incumbent.uploadHistory.dryRounds >= 2
  let rotate = dry or due
  let optimistic = if dry and pool.preferred != nil: pool.preferred
                   elif pool.incumbent != nil and (not rotate or pool.alternative == nil):
                     pool.incumbent
                   else: pool.alternative
  if optimistic != pool.incumbent: client.optimisticSince = now
  client.optimisticPeerKey = if optimistic != nil: optimistic.cachedAddr else: ""
  var winners: array[MaxUploadSlots, PeerConn]
  var i = pool.regular.len
  while i > 0:
    dec i
    winners[i] = pool.regular.pop().peer
    winners[i].uploadHistory.chosen = client.uploadRound
  if optimistic != nil:
    winners[regular] = optimistic
    optimistic.uploadHistory.chosen = client.uploadRound

  # Withdraw grants before issuing new ones. A full writer that can't
  # accept CHOKE still occupies a real slot. Never advertise extra grants.
  var free = slots
  var untested, proven: bool
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if not p.uploadOpen: continue
    if not p.amChoking:
      if p.uploadHistory.chosen == client.uploadRound or not client.queueChoke(p, true): dec free
      else: inc sample.chokes
    elif seed and p.peerInterested and not p.slotDraining and p.uploadRetrySize == 0 and
        p.uploadHistory.chosen != client.uploadRound:
      if not p.uploadHistory.sampled: untested = true
      elif p.preferSeedOffer: proven = true
  for idx in 0 ..< slots:
    let p = winners[idx]
    if p == nil: continue
    if p.amChoking:
      if free <= 0 or not client.queueChoke(p, false): continue
      dec free
      inc sample.unchokes
    if idx < regular: p.lastUploadGrant = client.uploadRound
    p.uploadHistory.offered = client.uploadRound + 1
    if p.peerSupportsFastExt and client.state == csSeeding:
      client.suggestScarcePiece(p, now)
  if optimistic != nil and optimistic.amChoking: client.optimisticPeerKey = ""
  if free > 0 and sample.interested > slots - free: client.refillUploads(addr sample)
  if seed:
    let control = client.uploadControl
    # Another torrent can fill the shared limiter while our own rate is
    # well below the cap. Hold the grants under contention, but check for
    # freed bandwidth promptly if proven or untried receivers are waiting.
    # Once this torrent fills the link on its own, resume normal timing.
    let watchCapacity = full and (untested or proven) and not sample.nearUploadCap(limit)
    let checkGrowth = (not sample.rateLimited or watchCapacity) and not sample.queuePressure and
      slots < slotCeiling(control.lastLimit) and control.settle == 0
    # A routine optimistic rotation can displace an active receiver at
    # the cap. Observe its replacement promptly even after all peers have
    # had an offer, so a failed rotation costs two short observations.
    let replaced = sample.rateLimited and sample.chokes > 0 and
      sample.unchokes > 0 and sample.sending >= slots
    if sample.deferred > 0 or control.baselineSlots > 0 or
        (sample.interested > slots and
         (replaced or ((untested or proven) and sample.sending + sample.pending < sample.granted) or
          (checkGrowth and sample.sending >= slots - ord(untested)))):
      client.requestUploadCheck()
  sample.probing = client.uploadCheckSoon
  client.uploadDecision = sample
