## Per-torrent unchoking. Everything here runs under the torrent lock.
## Decisions enqueue messages, but never wait for the peer or a rate token.

type
  UploadSample = object
    interested, granted, sending: int
    sent: float
  UploadRank = object
    peer: PeerConn
    score, tie: float
    order: int
  UploadPicks = object
    regular: HeapQueue[UploadRank]
    incumbent, alternative: PeerConn
    alternatives: int

proc uploadCandidate(p: PeerConn): bool {.inline.} =
  p.uploadOpen and p.peerInterested and not p.slotDraining

proc uploadSample(client: TorrentClient): UploadSample =
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if not p.uploadCandidate: continue
    if p.uploadRetrySize > 0:
      if not p.canQueueUpload(p.uploadRetrySize): continue
      p.uploadRetrySize = 0
    inc result.interested
    if not p.amChoking:
      inc result.granted
      let payload = p.bytesUploaded - p.prevBytesUploaded
      if payload > 0:
        inc result.sending
        result.sent += payload.float

proc adaptUploadSlots(client: TorrentClient, sample: UploadSample, now: float) =
  # Measure the marginal goodput of changing concurrency. A faster sender
  # with spare capacity can serve many slow receivers. On a shared bottleneck
  # more recipients only split the same bandwidth and take longer per piece.
  let c = addr client.uploadControl
  let limit = client.bandwidthLimiter.effectiveRate(Upload)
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
  let rate = sample.sent / elapsed
  let previous = c.lastRate
  c.lastRate = rate
  let demand = min(ceiling, max(MaxUnchokedPeers, sample.interested))
  if sample.granted == 0 or rate <= 0:
    # Keep offering slots to new candidates. Lack of requests is not a
    # throughput sample and should not open dozens of empty queues.
    c.baselineSlots = 0
    if previous <= 0: c.target = min(ceiling, MaxUnchokedPeers)
    return
  if c.target > demand or sample.granted < c.target:
    c.target = min(c.target, demand)
    c.baselineSlots = 0
    return
  let saturated = limit > 0 and rate >= limit * 0.94
  let queued = client.uploadBudget.queuedBytes >= MaxQueuedUploadBytes * 3 div 4
  let dropped = previous > 0 and rate < previous * 0.65
  let recovered = previous > 0 and rate > previous * 1.35
  if dropped or recovered:
    c.settle = 0
    c.narrowing = dropped
  if c.baselineSlots > 0:
    let growing = c.target > c.baselineSlots
    let improved = if growing: rate >= c.baselineRate * 1.04
                   else: rate >= c.baselineRate * 0.97
    let baseline = c.baselineSlots
    c.baselineSlots = 0
    if not improved:
      # Removing a third of the receivers can itself cost a third of the
      # payload. Always restore the established count before another trial.
      let perSlotCollapse = rate * baseline.float < c.baselineRate * c.target.float * 0.65
      c.target = min(demand, baseline)
      c.backoff = min(12, max(3, c.backoff * 2))
      # Undoing an unsuccessful probe is not a sudden link recovery.
      if not perSlotCollapse: c.lastRate = c.baselineRate
      c.settle = if perSlotCollapse and dropped: 1 else: c.backoff
      c.quiet = 0
      c.narrowing = (growing or perSlotCollapse and dropped) and c.target > MaxUnchokedPeers
      return
    c.backoff = 0
    if not growing:
      c.settle = 1
      c.narrowing = not recovered
      return
  if c.settle > 0:
    dec c.settle
    return
  var trial = c.target
  let active = sample.sending * 2 >= c.target
  if saturated or queued or c.narrowing:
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
    trial = min(demand, c.target + (c.target + 1) div 2)
    c.quiet = 0
  else:
    c.quiet = 0
  if trial != c.target:
    c.baselineSlots = c.target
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
    elif up > 0 or (not p.amChoking and p.hasPendingUpload):
      h.dryRounds = 0
    elif not p.amChoking and h.dryRounds < 2:
      inc h.dryRounds
    if p.peerInterested and h.offered == 0: h.offered = client.uploadRound
    result.score = if h.dryRounds >= 2: -1.0
                   elif reciprocal: incoming
                   else: outgoing
    result.tie = if reciprocal: outgoing else: 0.0
  else:
    result.score = if reciprocal: down.float else: up.float
  if client.config.uploadPolicy == uspRoundRobin:
    result.score = -p.lastUploadGrant.float
    result.tie = 0

proc considerProbe(client: TorrentClient, pool: var UploadPicks, p: PeerConn,
                   automatic: bool) =
  if p.cachedAddr == client.optimisticPeerKey:
    pool.incumbent = p
    return
  inc pool.alternatives
  if automatic:
    # FIFO among continuously interested peers. New arrivals join at the
    # current round, so a busy swarm cannot starve the oldest waiter.
    if pool.alternative == nil or p.uploadHistory.offered < pool.alternative.uploadHistory.offered:
      pool.alternative = p
  elif btRand(pool.alternatives) == 0:
    pool.alternative = p

proc refreshUnchokes(client: TorrentClient, now: float) =
  if client.state notin {csDownloading, csSeeding}: return
  let automatic = client.config.uploadSlots <= 0
  let seconds = if client.uploadRound > 0 and now > client.uploadControl.lastSample:
                  now - client.uploadControl.lastSample
                else: UnchokeIntervalMs.float / 1000
  inc client.uploadRound
  let sample = client.uploadSample()
  if automatic: client.adaptUploadSlots(sample, now)
  else: client.uploadControl = UploadControl()
  let slots = client.uploadSlotLimit
  # If explicitly restricted to one slot, spend one in three rounds
  # exploring. Otherwise keep a single independent optimistic grant.
  let probe = slots > 1 or client.uploadRound mod 3 == 0
  let regular = slots - ord(probe)
  var pool: UploadPicks
  for order, key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if p == nil or p.state != psActive: continue
    var candidate = client.uploadRank(p, order, seconds, automatic)
    if not p.uploadCandidate or p.uploadRetrySize > 0: continue
    # The min-heap contains the exact best K scores for the chosen budget.
    # Each other peer enters the optimistic pool once, even when displaced.
    if pool.regular.len < regular:
      pool.regular.push(candidate)
      continue
    if regular > 0 and pool.regular[0] < candidate:
      candidate = pool.regular.replace(candidate)
    if probe: client.considerProbe(pool, candidate.peer, automatic)

  let rotate = now < client.optimisticSince or now - client.optimisticSince >= OptimisticUnchokeSec
  let optimistic = if pool.incumbent != nil and (not rotate or pool.alternative == nil):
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
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if p.uploadOpen and not p.amChoking and
        (p.uploadHistory.chosen == client.uploadRound or not p.queueChoke(true)): dec free
  for idx in 0 ..< slots:
    let p = winners[idx]
    if p == nil: continue
    if p.amChoking:
      if free <= 0 or not p.queueChoke(false): continue
      dec free
    if idx < regular: p.lastUploadGrant = client.uploadRound
    p.uploadHistory.offered = client.uploadRound + 1
  if optimistic != nil and optimistic.amChoking: client.optimisticPeerKey = ""
  if free > 0 and sample.interested > slots - free: client.refillUploads()
