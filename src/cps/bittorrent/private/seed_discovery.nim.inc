## A trackerless public seed needs live BEP 11 contacts to discover a new
## downloader between DHT searches. BEP 33 noseed is an optional preference
## for lookup replies, independent of announcing ourselves as a seed.
const
  SeedPexTarget = 2
  KnownSeederTtlSec = 3600.0
  SeedRetryDelaySec = 60.0
  MaxRetiredSeeders = 512
  UsefulPexGraceSec = 150.0  # Allow two ordinary BEP 11 updates.
  SeedHalfOpen = 6
  # Independent token buckets. A full roster must not spend the first
  # live referral's credit. Only charge dials that actually started.
  SeedBurst = [sdkExplore: 16, sdkReferral: 4, sdkSeed: 2]
  SeedSpacingMs = [sdkExplore: 1250, sdkReferral: 400, sdkSeed: 15000]

proc trackerlessPex(client: TorrentClient): bool =
  if not client.config.enablePex or client.isPrivate or client.config.metadataOnly or
      client.metadataExchange != nil: return false
  # The group exists even if the embedded or edited tracker list is empty.
  # An unverified URL suggested by a peer must not suppress peer discovery.
  if client.trackers != nil:
    if client.trackers.urls.len > 0: return false
  elif client.metainfo.announce.len > 0 or client.metainfo.announceList.len > 0:
    if client.permittedTrackers(collectTrackerUrls(client.metainfo)).len > 0: return false
  for url in client.texCandidates:
    if client.trackerExchangeVerified(url): return false
  true

proc usablePex(peer: PeerConn): bool {.inline.} =
  peer != nil and peer.state == psActive and peer.wasConnected and
    not peer.slotDraining and not peer.commands.isClosed and peer.peerSupportsExtensions and
    peer.extensions.localId(UtPexName) != 0 and peer.extensions.remoteId(UtPexName) != 0

proc usefulPex(peer: PeerConn, now: float): bool {.inline.} =
  peer.lastUsefulPexAt > 0 and now >= peer.lastUsefulPexAt and
    now - peer.lastUsefulPexAt < UsefulPexGraceSec and peer.usablePex

proc hasSeedContacts(client: TorrentClient, swarm: SwarmRoute, target: int): bool =
  var missing = target
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer.usablePex and client.swarmFor(peer.infoHash) == swarm:
      dec missing
      if missing == 0: return true

proc wantsSeedContacts(client: TorrentClient, swarm: SwarmRoute): bool =
  if client.state != csSeeding or client.config.maxPeers <= 0 or not client.trackerlessPex: return false
  # Even a one-slot client may ask for seeds when completely isolated.
  # The slot can subsequently rotate to a downloader.
  not client.hasSeedContacts(swarm, min(SeedPexTarget, max(1, client.config.maxPeers - 1)))

proc seedOnlyHint(candidate: PendingPeer): bool {.inline.} =
  # Only trust the flag on this referral. Historical endpoint flags may
  # belong to a different connection, port mapping or swarm.
  (candidate.pexFlags and uint8(pexSeedOnly)) != 0

proc dialKind(p: PendingPeer): SeedDialKind {.inline.} =
  if p.seedOnlyHint: sdkSeed
  elif p.downloaderHint or p.recentReferral or p.roster == prSample: sdkReferral
  else: sdkExplore

proc speculative(p: PendingPeer): bool {.inline.} =
  not p.tcpOnly and p.source in {srcTracker, srcDht, srcPex} and p.dialKind == sdkExplore

proc newSeedDemand(client: TorrentClient, swarm: SwarmRoute) =
  # A single new interested peer is enough to resume ordinary exploration.
  # Never refund token-bucket credit or let a repeated INTERESTED mint it.
  let delayed = client.seedExploration[swarm].probes >= SeedBurst[sdkExplore]
  reset(client.seedExploration[swarm])
  if delayed and client.pendingPeers.len > 0: client.wakeDials()

proc explorationWait(client: TorrentClient, swarm: SwarmRoute, now: MonoTime): int =
  # Large, mostly completed swarms can keep every seed dialing and falling
  # back to TCP indefinitely. Back off only blind probes while two actual
  # PEX contacts can refer new downloaders. Keep sampling even at the cap.
  let search = client.seedExploration[swarm]
  if search.probes < SeedBurst[sdkExplore] or client.connectedPeerCount < SeedPexTarget or
      not client.config.enablePex or client.isPrivate or now < search.last: return 0
  let factor = if search.probes >= 4 * SeedBurst[sdkExplore]: 4
               elif search.probes >= 2 * SeedBurst[sdkExplore]: 2
               else: 1
  let left = factor * SeedSpacingMs[sdkExplore] - (now - search.last).inMilliseconds.int
  if left > 0 and client.hasSeedContacts(swarm, SeedPexTarget): return left

proc seedBudgetWait(client: TorrentClient, kind: SeedDialKind, now: MonoTime,
                    reserve = 0): int =
  if client.halfOpenCount >= SeedHalfOpen + (if kind == sdkReferral: 2 else: 0): return 1000
  if client.nextSeedDial[kind] <= now: return 0
  let credit = (SeedBurst[kind] - 1 - reserve) * SeedSpacingMs[kind]
  max(0, (client.nextSeedDial[kind] - now).inMilliseconds.int - credit)

proc spareReferralWait(client: TorrentClient, now: MonoTime): int =
  # Let the rest of a second roster borrow idle capacity. Never spend the
  # last two referral credits or compete when several dials are pending.
  if client.halfOpenCount >= SeedHalfOpen div 2: return high(int)
  client.seedBudgetWait(sdkReferral, now, reserve = 2)

proc preferredSeedDial(client: TorrentClient, now = getMonoTime(),
                       deferred = default(HashSet[string])): int =
  # Never infer demand from a missing flag byte. Preserve BEP 40 and FIFO
  # within each group and the first contacts of an isolated swarm.
  let first {.cursor.} = client.pendingPeers[0]
  let reserved = client.rendezvousSlots.len > 0
  let immediate = not reserved and (deferred.len == 0 or first.ip notin deferred)
  if immediate and (client.pendingPeers.len == 1 or first.source == srcManual or
      first.tcpOnly or client.isPrivate): return 0
  # A depleted bucket must not stall the other classes. Compute the waits
  # once per class, even if the heap contains hundreds of endpoints.
  var waits: array[SeedDialKind, int]
  for kind in SeedDialKind: waits[kind] = client.seedBudgetWait(kind, now)
  if immediate and waits[first.dialKind] == 0 and (first.recentReferral or
      (first.seedOnlyHint and client.wantsSeedContacts(first.swarm))): return 0
  let boostedDelay = min(waits[sdkReferral], waits[sdkExplore])
  let rosterDelay = min(waits[sdkExplore], client.spareReferralWait(now))
  # Never scan the live contacts once per candidate. Account for the wait
  # in ranking too, so another route or a live referral can go first.
  var quiet: array[SwarmRoute, int]
  for swarm in SwarmRoute: quiet[swarm] = client.explorationWait(swarm, now)
  # Sample a new batch before spending the rest of the exploration
  # budget on an old tracker roster. Never skip the head twice in a row.
  let exploreNew = not client.lastExploredFresh and client.seedExploredThrough > 0 and
    client.nextPendingOrder > client.seedExploredThrough and client.pendingPeers.len > SeedHalfOpen
  template rank(p: PendingPeer): tuple[waitMs, tier: int] =
    (if p.source == srcManual or p.tcpOnly: (0, 0)
     elif p.seedOnlyHint: (waits[sdkSeed], 6)
     elif p.recentReferral: (boostedDelay, 1)
     elif p.downloaderHint: (waits[sdkReferral], 2)
     elif p.roster == prSample: (boostedDelay, 3)
     elif p.roster == prBacklog: (rosterDelay, 5)
     elif exploreNew and p.order > client.seedExploredThrough: (waits[sdkExplore], 4)
     else: (waits[sdkExplore], 5))
  result = -1
  var best: tuple[waitMs, tier: int]
  for i in 0 ..< client.pendingPeers.len:
    let candidate {.cursor.} = client.pendingPeers[i]
    if deferred.len != 0 and candidate.ip in deferred: continue
    if reserved:
      # An exact match can join its introduction without a budget wait.
      # Rank every other dial normally within the remaining capacity.
      if not client.fitsRendezvous(candidate.key, candidate.ip, candidate.tcpOnly): continue
      for slot in client.rendezvousSlots:
        if slot.key == candidate.key: return i
    var score = rank(candidate)
    if quiet[candidate.swarm] > 0 and candidate.speculative:
      score[0] = max(score[0], quiet[candidate.swarm])
    if result < 0 or score < best:
      best = score
      result = i
      continue
    if score != best: continue
    let current {.cursor.} = client.pendingPeers[result]
    let better = if score[1] == 4 and candidate.priority == current.priority:
                   candidate.order > current.order
                 else: candidate < current
    if better: result = i

proc seedDialPlan(client: TorrentClient, candidate: PendingPeer,
                  now: MonoTime): tuple[budget: SeedDialKind, waitMs: int, probe: bool] =
  # Bootstrap promptly. Once established, keep learning new endpoints even
  # when speculative SYNs and failed handshakes need to slow down. Manual
  # peers, reserved introductions and a working route's retry take priority.
  result.budget = candidate.dialKind
  if client.state != csSeeding or candidate.source == srcManual or candidate.tcpOnly or
      client.metadataWindow != nil or client.layerExchange != nil: return
  for slot in client.rendezvousSlots:
    if slot.key == candidate.key: return
  result.waitMs = client.seedBudgetWait(result.budget, now)
  # A boost may accelerate admission, never delay it. Capture the chosen
  # bucket before the dial changes the half-open count.
  if result.waitMs > 0 and (candidate.recentReferral or candidate.roster == prSample):
    let ordinaryDelay = client.seedBudgetWait(sdkExplore, now)
    if ordinaryDelay < result.waitMs:
      result = (sdkExplore, ordinaryDelay, false)
  elif result.waitMs > 0 and candidate.roster == prBacklog:
    let spare = client.spareReferralWait(now)
    if spare < result.waitMs: result = (sdkReferral, spare, false)
  result.probe = candidate.speculative and client.config.enablePex and not client.isPrivate
  if result.probe:
    result.waitMs = max(result.waitMs, client.explorationWait(candidate.swarm, now))

proc recordSeedDial(client: TorrentClient, candidate: PendingPeer, now: MonoTime,
                    kind = candidate.dialKind, probe = candidate.speculative) =
  if candidate.source == srcManual or candidate.tcpOnly: return
  client.nextSeedDial[kind] = max(now, client.nextSeedDial[kind]) +
    initDuration(milliseconds = SeedSpacingMs[kind])
  if probe and client.state == csSeeding and client.config.enablePex and not client.isPrivate:
    let search = addr client.seedExploration[candidate.swarm]
    if now < search.last or (now - search.last).inSeconds >= int64(SeedRetryDelaySec):
      search.probes = 0
    search.probes = min(search.probes + 1, 4 * SeedBurst[sdkExplore])
    search.last = now
  if kind == sdkExplore:
    client.lastExploredFresh = candidate.order > client.seedExploredThrough
    client.seedExploredThrough = client.nextPendingOrder

proc deferKnownSeed(client: TorrentClient, key: string, now = epochTime(), freshHint = false): bool =
  if client.state != csSeeding or client.knownSeeders.len == 0: return false
  client.knownSeeders.withValue(key, retired):
    let age = now - retired[].time
    if age >= 0 and age < SeedRetryDelaySec: return true
    if not freshHint and age >= 0 and age < KnownSeederTtlSec and not client.wantsSeedContacts(retired[].swarm):
      return true
    client.knownSeeders.del(key)

proc expireSeedHistory(client: TorrentClient, now: float) =
  var stale: seq[string]
  for key, retired in client.knownSeeders:
    if now < retired.time or now - retired.time >= KnownSeederTtlSec: stale.add(key)
  for key in stale: client.knownSeeders.del(key)

proc rememberRetiredSeed(client: TorrentClient, peer: PeerConn, now: float) =
  if client.knownSeeders.len >= MaxRetiredSeeders and peer.cachedAddr notin client.knownSeeders:
    var oldestKey = ""
    var oldest = Inf
    for key, retired in client.knownSeeders:
      if retired.time < oldest:
        oldest = retired.time
        oldestKey = key
    client.knownSeeders.del(oldestKey)
  client.knownSeeders[peer.cachedAddr] = (now, client.swarmFor(peer.infoHash))

proc wakeSeedDiscovery(client: TorrentClient, swarm: SwarmRoute, lostDemand = false, completed = false) =
  # This is a one-shot, per-swarm wake. The DHT worker enforces its normal
  # minimum interval even when many connections close in the same batch.
  let wake = client.dhtRefresh[swarm]
  if wake == nil or wake.finished or client.state != csSeeding or client.isPrivate: return
  if not completed and not client.wantsSeedContacts(swarm):
    if not lostDemand: return
    for key in client.peerKeysCached:
      let p = client.peers.getOrDefault(key)
      if p != nil and p.state == psActive and p.wasConnected and not p.slotDraining and
          not p.commands.isClosed and p.peerInterested and
          not p.peerUploadOnly and p.markedSeedAt == 0 and client.swarmFor(p.infoHash) == swarm:
        return
  wake.complete()
