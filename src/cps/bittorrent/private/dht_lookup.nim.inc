## Shared, bounded KRPC rounds. Each client owns only its current shortlist
## and tokens. A new round rejoins the same FIFO as every other torrent.

const
  DhtRepublishMs = 240_000
  DhtScrapeRetryMs = 120_000

type
  # A gateway can advertise a different port on public IPv4 than on
  # native IPv6 or the LAN. Keep those clocks independent.
  DhtPublishRoute = enum dpPublicV4, dpLocalV4, dpV6
  DhtPublication = object
    target: NodeId
    port: uint16
    seed: bool
    nextAt: MonoTime

  DhtDiscoveryClock = ref object
    # Owned by one discoverSwarm worker, never shared across torrents.
    published: array[DhtPublishRoute, DhtPublication]
    nextScrapeAt: MonoTime

  DhtProbe = object
    node: DhtNode
    key: string
    reply: CpsFuture[DhtMessage]
    processed: bool

  DhtAnswer = object
    node: DhtNode
    message: DhtMessage

  DhtLookup = ref object
    candidates: seq[DhtNode]
    seen: HashSet[string]
    storageNodes: seq[DhtNode]
    tokens: Table[string, string]
    filters: DhtFilters
    responses: int
    scraping: bool

  PeerDiscovery = ref object
    client: TorrentClient
    lookup: DhtLookup
    found, remaining: int

  DhtRequest = ref object
    noSeed, scrape, scrapeSent, scrapeOnly: bool
    afterSeq, cas: int64
    item: DhtItem
    tokens: Table[string, string]
    portHints: seq[DhtPortHint]

proc requestBothFamilies(service: DhtService, kind: DhtQueryKind, now = epochTime()): bool =
  # Request both node lists during bootstrap. BEP 32 recommends using
  # the transport's family after that, with occasional recovery probes.
  if kind notin {dqFindNode, dqGetPeers}: return false
  withSpinLock(service.dhtSpinLock):
    if kind == dqFindNode or now - service.lastCrossProbe >= 300.0:
      service.lastCrossProbe = now
      result = true

proc sendProbe(service: DhtService, node: DhtNode, kind: DhtQueryKind,
               target: NodeId, request: DhtRequest, scrapeProbe = true): DhtProbe =
  if service.dhtSock == nil or service.dhtSock.closed: return
  if service.features.disableItems and kind in {dqGetItem, dqPutItem}: return
  let tid = service.nextDhtTransId()
  let identity = service.dhtIdentity()
  let dual = service.bindAddress.len == 0 and service.dhtSock.domain == AF_INET6 and
    service.requestBothFamilies(kind)
  let data = case kind
    of dqPing: encodePingQuery(tid, identity, service.readOnly)
    of dqGetPeers:
      let extended = request != nil and not service.features.disableScrape
      encodeGetPeersQuery(tid, identity, target, scrape = extended and request.scrape and scrapeProbe,
        noSeed = extended and request.noSeed, readOnly = service.readOnly, dualStack = dual)
    of dqFindNode: encodeFindNodeQuery(tid, identity, target, service.readOnly, dual)
    of dqSampleInfohashes: encodeSampleQuery(tid, identity, target, service.readOnly, dual)
    of dqGetItem: encodeGetItemQuery(tid, identity, target, request.afterSeq, service.readOnly)
    of dqPutItem:
      if service.readOnly: return
      let token = request.tokens.getOrDefault(peerKey(node.ip, node.port))
      if token.len == 0: return
      encodePutItemQuery(tid, identity, request.item, token, request.cas)
    of dqAnnouncePeer: return
  if data.len > MaxDiscoveryDatagram: return
  let key = dhtPendingKey(tid, node.ip, node.port.int)
  let response = newCpsFuture[DhtMessage]()
  response.pinFutureRuntime()
  service.dhtRegisterPending(key, response)
  try:
    if service.dhtSock.trySendToAddr(data, node.ip, node.port.int):
      return DhtProbe(node: node, key: key, reply: response)
  except CatchableError:
    discard
  service.dhtRemovePending(key)
  response.cancel()

proc retire(service: DhtService, probes: seq[DhtProbe]) =
  for probe in probes:
    service.dhtRemovePending(probe.key)
    if not probe.reply.finished: probe.reply.cancel()

proc collectAnswers(service: DhtService, probes: var seq[DhtProbe], kind: DhtQueryKind,
                    final: bool, answers: var seq[DhtAnswer]) =
  for probe in probes.mitems:
    if probe.processed or (not final and not probe.reply.finished): continue
    probe.processed = true
    if probe.reply.finished and not probe.reply.hasError:
      let message = probe.reply.read()
      if not message.isQuery and message.errorCode != 0:
        # An explicit rejection is a response, not a timeout.
        if kind in {dqGetItem, dqPutItem}:
          answers.add(DhtAnswer(node: probe.node, message: message))
        continue
      if not message.isQuery and service.shouldAcceptDhtNode(message.responderId, probe.node.ip):
        answers.add(DhtAnswer(node: probe.node, message: message))
        continue
    service.dhtMarkFailed(probe.node)

proc wakeRound(ready: AsyncEvent): proc() {.closure.} =
  # Completion callbacks only signal. The round owns the mutable state.
  result = proc() = ready.set()

proc offerContacts(discovery: PeerDiscovery, target: NodeId, answers: var seq[DhtAnswer])

proc dhtRound(service: DhtService, nodes: seq[DhtNode], kind: DhtQueryKind,
              target: NodeId, stopped: CpsVoidFuture,
              request: DhtRequest = nil,
              discovery: PeerDiscovery = nil): CpsFuture[seq[DhtAnswer]] {.cps, nosinks.} =
  if nodes.len == 0 or stopped.finished: return @[]
  # A queued torrent may be paused before a permit is available. If a
  # release won the handoff, observe its completion and return the permit.
  let turn = service.slots.acquire()
  if not turn.finished:
    await waitAllOrSignal([turn], 600_000, stopped)
    if not turn.finished:
      turn.cancel()
      await waitAll([turn])
  if turn.hasError: return @[]
  var probes: seq[DhtProbe]
  var answers: seq[DhtAnswer]
  # Older CPS transforms run defer when an await suspends. Keep the
  # transactions and permit live through both the replies and pacing.
  try:
    if not stopped.finished and service.dhtActive:
      let start = getMonoTime()
      var replies: seq[CpsFuture[DhtMessage]]
      for index, candidate in nodes:
        if stopped.finished or probes.len >= DhtIterativeWidth: break
        if request != nil and request.portHints.len > 0 and
            not request.portHints[index].hintActive(): continue
        # Some BEP 33 responders return only filters. Reserve the nearest
        # node for ordinary peers and sample at most one sibling per round.
        # A standalone swarm check has no dials to feed. Ask all of its
        # (smaller) batch for filters, including the closest responder.
        let scrapeProbe = nodes.len == 1 or index == 1 or (request != nil and request.scrapeOnly)
        let probe = service.sendProbe(candidate, kind, target, request, scrapeProbe)
        if probe.reply != nil:
          if kind == dqGetPeers and request != nil and request.scrape and
              scrapeProbe and not service.features.disableScrape:
            request.scrapeSent = true
          probes.add(probe)
          replies.add(probe.reply)
      let streaming = kind == dqGetPeers and discovery != nil
      let preview = request != nil and request.scrapeOnly
      var shortened = false
      if preview and replies.len > 1:
        # Follow fast referrals before one silent node consumes the short
        # preview budget. Still allow the full RTT on a slow route.
        await waitAllOrSignal(replies, DhtPreviewReplyMs, stopped)
        for reply in replies:
          if reply.finished and not reply.hasError:
            shortened = true
            break
        if not shortened and not stopped.finished:
          await waitAllOrSignal(replies, DhtRoundTimeoutMs - DhtPreviewReplyMs, stopped)
      elif replies.len > 0:
        let terminal = waitAllOrSignal(replies, DhtRoundTimeoutMs, stopped)
        if streaming and replies.len > 1 and not terminal.finished:
          # Keep the one original deadline and permit. A slow contact
          # must not withhold peers already returned by its siblings.
          let ready = newAsyncEvent()
          let notify = wakeRound(ready)
          terminal.addCallback(notify)
          for reply in replies: reply.addCallback(notify)
          while not terminal.finished:
            await ready.wait()
            ready.clear()
            if not terminal.finished and not stopped.finished:
              service.collectAnswers(probes, kind, false, answers)
              discovery.offerContacts(target, answers)
        else:
          await terminal
      if stopped.finished and preview:
        # A preview can reach its overall deadline mid-round. Keep answers
        # already received without penalizing nodes that had less time.
        service.collectAnswers(probes, kind, false, answers)
      elif probes.len > 0 and not stopped.finished:
        service.collectAnswers(probes, kind, not shortened, answers)
        if kind == dqSampleInfohashes:
          # Only count actual completed network requests. Waiting for
          # bootstrap, cooling down and local cancellations are not failures.
          var valid = 0
          for answer in answers:
            if answer.message.samples.supported: inc valid
          withSpinLock(service.dhtSpinLock):
            service.sampleReplies += valid
            service.sampleFailures += probes.len - valid
        if streaming: discovery.offerContacts(target, answers)
        # Bound packet rate even if a large set of local nodes answers instantly.
        let remaining = 200 - (getMonoTime() - start).inMilliseconds.int
        if remaining > 0: await sleepOrSignal(remaining, stopped)
  finally:
    service.retire(probes)
    service.slots.release()
  return answers

proc publicationDue(previous: DhtPublication, target: NodeId,
                    port: uint16, seed: bool, now: MonoTime): bool =
  previous.port != port or previous.target != target or previous.seed != seed or
    now >= previous.nextAt

proc dhtAnnouncement(client: TorrentClient, infoHash: NodeId, ip, token: string,
                     port = client.advertisedPort(ip)): string =
  # The shared DHT socket is separate from the peer listener.
  encodeAnnouncePeerQuery(client.dht.nextDhtTransId(), client.dhtNodeId, infoHash,
                          port, token, impliedPort = false,
                          seed = client.state == csSeeding and not client.dht.features.disableScrape,
                          readOnly = client.dht.readOnly)

proc needsDhtScrape(client: TorrentClient, target: NodeId, now: float): bool =
  if client.dht.features.disableScrape: return false
  # Avoid the two extra 256-byte filters per reply while a good estimate
  # or a successful tracker scrape is current for this exact swarm.
  let route = client.swarmFor(target)
  withSpinLock(client.dht.dhtSpinLock):
    if now - client.dhtFilterTimes[route] < 120.0: return false
  withSpinLock(client.trackerLock):
    for tracker in client.trackerSwarms[route].values:
      if tracker.lastScrape > 0 and tracker.nextScrape > now and
          tracker.scrapeError.len == 0: return false
  true

proc consider(lookup: DhtLookup, service: DhtService, node: DhtNode) =
  if node.port == 0 or node.failCount >= 2 or node.id == service.dhtIdentity() or
      not service.shouldAcceptDhtNode(node.id, node.ip): return
  if service.dhtSock != nil and service.dhtSock.domain == AF_INET and isIpv6(node.ip): return
  if node.ip == service.bindAddress and node.port == service.boundPort: return
  let key = peerKey(node.ip, node.port)
  if key notin lookup.seen:
    lookup.seen.incl(key)
    lookup.candidates.add(node)

proc nextCandidates(lookup: DhtLookup, target: NodeId, width = DhtIterativeWidth): seq[DhtNode] =
  # Keep a bounded, distance-ordered shortlist. Referrals only enter the
  # routing table after responding from their advertised endpoint.
  shortlist(lookup.candidates, target, 4 * K)
  let count = min(width, lookup.candidates.len)
  lookup.candidates.includeOtherFamily(count)
  if count == lookup.candidates.len: return move(lookup.candidates)
  # Transfer the selected prefix and slide the rest in place, preserving order.
  result = newSeqOfCap[DhtNode](count)
  for i in 0 ..< count:
    result.add(move(lookup.candidates[i]))
  lookup.candidates.delete(0 ..< count)

proc remember(lookup: DhtLookup, answer: DhtAnswer) =
  if answer.message.respToken.len notin 1..256: return
  var node = answer.node
  node.id = answer.message.responderId
  let key = peerKey(node.ip, node.port)
  if key notin lookup.tokens: lookup.storageNodes.add(node)
  lookup.tokens[key] = answer.message.respToken

proc considerLookup(client: TorrentClient, lookup: DhtLookup, node: DhtNode) =
  if client.metadataProbe and
      (not client.probeEndpoint(node.ip) or client.peerIpBlocked(node.ip)): return
  lookup.consider(client.dht, node)

proc consumeAnswers(client: TorrentClient, lookup: DhtLookup,
                    answers: seq[DhtAnswer], swarm: SwarmRoute, limit: int): int =
  # Caller holds client.mtx. Bound admissions, not raw contacts. Several
  # nodes often return the same peers or endpoints in retry cooldown.
  # Still consume referrals, scrapes and announce tokens from every reply.
  # A hybrid can record an alternate hint even when its heap is full.
  let capacity = if client.hasAlternate: limit
                 else: min(limit, MaxPendingPeers - client.pendingPeers.len)
  let now = epochTime()
  for answer in answers:
    if not client.dhtActive: break
    let msg {.cursor.} = answer.message
    for contact in msg.nodes:
      client.considerLookup(lookup, DhtNode(id: contact.id, ip: unmapIpv4(contact.ip), port: contact.port))
    for endpoint in msg.values:
      if result >= capacity: break
      if client.failedIps.len > 0:
        let failures = client.failedIps.getOrDefault(unmapIpv4(endpoint.ip))
        if failures.count >= IpFailThreshold and now - failures.lastFail < IpFailBackoffSec:
          continue
      if client.queuePeerIfNeeded(endpoint.ip, endpoint.port, srcDht, swarm = swarm):
        inc result
    if lookup.scraping and lookup.filters.mergeFilters(msg.filters): inc lookup.responses
    if not client.config.metadataOnly: lookup.remember(answer)

proc acceptContacts(discovery: PeerDiscovery, target: NodeId, answers: seq[DhtAnswer]) =
  # Called under the same client lock as a private metadata transition.
  let client = discovery.client
  if not client.dhtActive: return
  let limit = if client.metadataProbe: client.config.maxPeers - discovery.found
              else: discovery.remaining
  let count = client.consumeAnswers(discovery.lookup, answers, client.swarmFor(target), limit)
  discovery.found += count
  discovery.remaining -= count

proc offerContacts(discovery: PeerDiscovery, target: NodeId, answers: var seq[DhtAnswer]) =
  # Never hold a shared round permit waiting for a busy torrent. In
  # that case the caller still consumes the batch after permit release.
  var useful = false
  for answer in answers:
    if answer.message.values.len > 0:
      useful = true
      break
  if not useful or not discovery.client.mtx.tryLock(): return
  try:
    discovery.acceptContacts(target, answers)
    answers.setLen(0)
  finally:
    unlock(discovery.client.mtx)

proc finishLookup(client: TorrentClient, lookup: DhtLookup, target: NodeId,
                  clock: DhtDiscoveryClock) =
  # A preview can use get_peers before the user commits an Add. It has
  # no payload to serve, so never publish its port as a swarm member.
  if client.config.metadataOnly or not client.dhtActive: return
  if lookup.scraping and lookup.responses > 0:
    let route = client.swarmFor(target)
    withSpinLock(client.dht.dhtSpinLock):
      client.dhtFilters[route] = lookup.filters
      client.dhtFilterReplies[route] = lookup.responses
      client.dhtFilterTimes[route] = epochTime()
  if client.dht.readOnly or client.config.listenPort == 0 or client.dhtSock == nil or
      client.dhtSock.closed: return
  # A response from a distant router may arrive before the closest
  # storage nodes. Select the K nearest token holders across all rounds.
  shortlist(lookup.storageNodes, target, K)
  let now = getMonoTime()
  let seed = client.state == csSeeding
  var published = clock.published
  for node in lookup.storageNodes:
    if not client.dhtActive: break
    let route = if node.ip.isIpv6: dpV6
                elif isPublicIpv4(node.ip): dpPublicV4
                else: dpLocalV4
    let port = client.advertisedPort(node.ip)
    if not clock.published[route].publicationDue(target, port, seed, now): continue
    let token = lookup.tokens[peerKey(node.ip, node.port)]
    let data = client.dhtAnnouncement(target, node.ip, token, port)
    try:
      if client.dhtSock.trySendToAddr(data, node.ip, node.port.int):
        published[route] = DhtPublication(target: target, port: port, seed: seed,
          nextAt: now + initDuration(milliseconds = DhtRepublishMs))
    except CatchableError:
      discard
  # Commit after the entire K-nearest batch. A dropped or tokenless batch
  # must not suppress a retry, nor should one success skip its siblings.
  clock.published = published

proc metadataRound(service: DhtService, nodes: seq[DhtNode], target: NodeId,
                   stopped: CpsVoidFuture, request: DhtRequest,
                   discovery: PeerDiscovery): CpsFuture[seq[DhtAnswer]] {.cps, nosinks.} =
  # Take the background permit first. A queued metadata lookup holds no
  # shared permit and gets another turn only after its siblings.
  if stopped.finished: return @[]
  let turn = service.metadataSlots.acquire()
  if not turn.finished:
    await waitAllOrSignal([turn], 600_000, stopped)
    if not turn.finished:
      turn.cancel()
      await waitAll([turn])
  if turn.hasError: return @[]
  var batch: seq[DhtAnswer]
  try:
    if not stopped.finished:
      batch = await service.dhtRound(nodes, dqGetPeers, target, stopped, request, discovery)
  finally:
    service.metadataSlots.release()
  return batch

proc dhtIterativeGetPeers(client: TorrentClient, infoHash: NodeId,
                          allowScrape: bool = true,
                          clock: DhtDiscoveryClock = nil): CpsFuture[int] {.cps, nosinks.} =
  let service = client.dht
  if client.metadataProbe and not client.hasPeerSlot: return 0
  let pace = if clock == nil: DhtDiscoveryClock() else: clock
  let lookup = DhtLookup(scraping: allowScrape and getMonoTime() >= pace.nextScrapeAt and
    not client.config.metadataOnly and
    not client.metadataProbe and client.needsDhtScrape(infoHash, epochTime()))
  for node in service.dhtFindClosest(infoHash, 3 * K): client.considerLookup(lookup, node)
  let discovery = PeerDiscovery(client: client, lookup: lookup)
  var round = 0
  # Reserve BEP 33 noseed for healthy seeds. In trackerless swarms an
  # otherwise isolated seed may need another seed for peer exchange.
  var preferDownloaders = false
  if client.state == csSeeding:
    await lock(client.mtx)
    try:
      preferDownloaders = not client.wantsSeedContacts(client.swarmFor(infoHash))
    finally:
      unlock(client.mtx)
  while client.dhtActive and lookup.candidates.len > 0 and round < DhtIterativeMaxRounds:
    inc round
    # Background metadata searches often find the same peer at every
    # nearby node. Start with alpha nodes, then widen on misses.
    let width = if client.metadataProbe and round == 1: Alpha else: DhtIterativeWidth
    let nodes = lookup.nextCandidates(infoHash, width)
    let request = DhtRequest(noSeed: preferDownloaders and client.state == csSeeding,
      scrape: lookup.scraping and (nodes.len > 1 or round == 1))
    discovery.remaining = MaxPendingPeers
    let pending = if client.metadataProbe:
                    service.metadataRound(nodes, infoHash, client.dhtStop, request, discovery)
                  else:
                    service.dhtRound(nodes, dqGetPeers, infoHash, client.dhtStop, request, discovery)
    let answers = await pending
    if request.scrapeSent:
      # Unsupported or silent nodes never update dhtFilterTimes. Pace
      # attempts separately so they still get ordinary discovery probes.
      pace.nextScrapeAt = getMonoTime() + initDuration(milliseconds = DhtScrapeRetryMs)
    if not client.dhtActive: break
    var retry: CpsVoidFuture
    var graceMs = 0
    # offerContacts can have delivered every response during the round.
    # Check the active request even when that leaves an empty batch.
    let firstProbe = client.metadataProbe and round == 1
    if answers.len > 0 or (firstProbe and discovery.found > 0):
      # Metadata can switch off DHT while a round is in flight. Serialize
      # both the announce and enqueue decisions with that transition.
      await lock(client.mtx)
      try:
        if answers.len > 0: discovery.acceptContacts(infoHash, answers)
        if firstProbe and lookup.candidates.len > 0 and
            discovery.found < client.config.maxPeers and client.metadataWindow != nil and
            client.metadataWindow.pending.len > 0:
          # Only a real BEP 9 request earns a head start. Hold neither
          # round permit during the wait. Rejects wake discovery early.
          let age = max(0.0, epochTime() - client.metadataWindow.pending[0].sentAt)
          graceMs = int(1000 * (MetadataAlternateSec - age))
          if graceMs > 0:
            retry = newCpsVoidFuture()
            retry.ensureShared()
            client.metadataWindow.probeRetry = retry
      finally:
        unlock(client.mtx)
    if retry != nil:
      await waitAllOrSignal([retry], graceMs, client.dhtStop)
    if client.metadataProbe and discovery.found >= client.config.maxPeers: break
  if client.metadataProbe:
    # One iterative search suffices. Leave the shared service while the
    # bounded outbound peer set finishes, without waiting to reannounce.
    client.signalDiscoveryStop()
    # The only dial can fail while another DHT reply is still in flight.
    # Recheck ownership under the same lock as connectLoop.
    await lock(client.mtx)
    try:
      if client.exhaustedProbe: client.stop()
    finally:
      unlock(client.mtx)
  elif client.dhtActive:
    await lock(client.mtx)
    try:
      client.finishLookup(lookup, infoHash, pace)
    finally:
      unlock(client.mtx)
  return discovery.found
