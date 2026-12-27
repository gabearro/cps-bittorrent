# One-shot, read-only BEP 33 lookups. A check is a short subscription
# without a TorrentClient, peer listener, payload storage or announce_peer.
type DhtScrapeUpdate* = proc(estimate: DhtScrape) {.closure.}
  ## Called on the service executor when a preview has new information.

proc previewComplete(lookup: DhtLookup, answered: seq[DhtNode], target: NodeId): bool =
  if lookup.candidates.len == 0: return true
  # Early responders may be far from the swarm and hold almost no peers.
  # Follow closer referrals even when those first nodes returned filters.
  if answered.len < K or lookup.responses < Alpha: return false
  let threshold = xorDistance(answered[^1].id, target)
  for node in lookup.candidates:
    if xorDistance(node.id, target) < threshold: return false
  true

proc currentEstimate(filters: DhtFilters, replies, observed: int): DhtScrape =
  DhtScrape(responses: replies, observed: observed,
    seeds: round(filters.seeds.estimateScrape()).int,
    peers: round(filters.peers.estimateScrape()).int)

proc replenishPreview(service: DhtService, route: DhtLookup, hash: NodeId,
                      stopped: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # ready fires after a bootstrap ping. The service may have confirmed
  # better routes while our original shortlist was waiting for replies.
  let closest = service.dhtFindClosest(hash, 3 * K)
  for node in closest: route.consider(service, node)
  if route.candidates.len > 0 or closest.len == 0 or stopped.finished: return
  # A bootstrap router can answer find_node while ignoring a scrape.
  # The response supplies referrals only, never evidence of swarm size.
  let roots: seq[DhtNode] = closest[0 ..< min(Alpha, closest.len)]
  let replies = await service.dhtRound(roots, dqFindNode, hash, stopped,
    DhtRequest(scrapeOnly: true))
  if not stopped.finished:
    for answer in replies:
      for node in answer.message.nodes:
        route.consider(service, DhtNode(id: node.id, ip: unmapIpv4(node.ip), port: node.port))
    for node in service.dhtFindClosest(hash, 3 * K): route.consider(service, node)

proc readSwarmFilters(service: DhtService, target, alternate: NodeId,
                      stopped: CpsVoidFuture, onUpdate: DhtScrapeUpdate): CpsFuture[DhtScrape] {.cps.} =
  var report: DhtScrape
  if not service.ready.finished:
    await waitAllOrSignal([service.ready], 30_000, stopped)
  if stopped.finished or not service.ready.finished or not service.canRequest: return report
  var filters: DhtFilters
  var contacts: HashSet[string]
  let targets = [target, alternate]
  let count = if alternate.isZeroNodeId or target == alternate: 1 else: 2
  var routes: array[2, DhtLookup]
  var answered: array[2, seq[DhtNode]]
  for i in 0 ..< count:
    routes[i] = DhtLookup()
    for node in service.dhtFindClosest(targets[i], 3 * K):
      routes[i].consider(service, node)
  # A cold DHT often returns only referrals for the first four hops.
  # Share a bounded budget across both routing keys. All filters still
  # contribute to one union, including hybrid and dual-stack responses.
  var next = 0
  var replenished = 0
  for turn in 0 ..< 2 * DhtIterativeMaxRounds:
    if stopped.finished or not service.canRequest: break
    var index = -1
    for offset in 0 ..< count:
      let candidate = (next + offset) mod count
      if not routes[candidate].previewComplete(answered[candidate], targets[candidate]):
        index = candidate
        break
    if index < 0:
      # At most one fallback per routing key within the original time
      # and round budgets. Never repeat a scrape or prolong a useful result.
      if report.responses > 0 or contacts.len > 0 or replenished == count or
          turn + 1 == 2 * DhtIterativeMaxRounds: break
      await service.replenishPreview(routes[replenished], targets[replenished], stopped)
      inc replenished
      continue
    next = (index + 1) mod count
    let route = routes[index]
    let hash = targets[index]
    let nodes = route.nextCandidates(hash, Alpha)
    if nodes.len == 0: continue
    let replies = await service.dhtRound(nodes, dqGetPeers, hash, stopped,
      DhtRequest(scrape: true, scrapeOnly: true))
    let before = report.responses
    for answer in replies:
      let msg {.cursor.} = answer.message
      answered[index].add(DhtNode(id: msg.responderId))
      if filters.mergeFilters(msg.filters):
        inc report.responses
        inc route.responses
      for peer in msg.values:
        let ip = unmapIpv4(peer.ip)
        if peer.port > 0 and service.shouldAcceptDhtAddress(ip): contacts.incl(ip)
      for node in msg.nodes:
        route.consider(service, DhtNode(id: node.id, ip: unmapIpv4(node.ip), port: node.port))
    sortByXorDistance(answered[index], hash, K)
    if before != report.responses or report.observed != contacts.len:
      report = currentEstimate(filters, report.responses, contacts.len)
      if onUpdate != nil and not stopped.finished: onUpdate(report)
  return report

proc runSwarmScrape(service: DhtService, target, alternate: NodeId,
                    stopped: CpsVoidFuture, timeoutMs: int,
                    onUpdate: DhtScrapeUpdate): CpsFuture[DhtScrape] {.cps.} =
  let joined = await service.joinDht(stopped)
  if not joined: return DhtScrape()
  let checking = service.readSwarmFilters(target, alternate, stopped, onUpdate)
  await waitAllOrSignal([checking], timeoutMs, stopped)
  # Interrupt only this subscriber. Drain even failed requests before
  # leaving the service, then return the union of completed replies.
  if not stopped.finished: stopped.complete()
  await waitAll(checking)
  await service.leaveDht(stopped)
  return checking.read()

proc scrapeDhtSwarm*(service: DhtService, target: NodeId,
                     alternate = default(NodeId), timeoutMs = 5500,
                     onUpdate: DhtScrapeUpdate = nil): CpsFuture[DhtScrape] =
  ## Estimate one public swarm before joining it. Supply the verified second
  ## routing key for a hybrid. Call on the service executor. The caller must
  ## exclude private hashes. Zero responses means no BEP 33 estimate, even
  ## when ordinary get_peers replies supply an observed contact count.
  ## An optional nonblocking onUpdate receives interim estimates.
  ## Cancellation releases only this lookup. A disabled or proxied DHT
  ## returns no data without bootstrapping.
  if service == nil or service.closed or service.features.disableScrape or
      service.route.isProxied or target.isZeroNodeId or timeoutMs <= 0:
    return completedFuture(DhtScrape())
  let stopped = newCpsVoidFuture()
  stopped.ensureShared()
  let running = service.runSwarmScrape(target, alternate, stopped, min(30_000, timeoutMs), onUpdate)
  if running.finished: return running
  # Keep the owning coroutine alive until it has left the service.
  let view = newCpsFuture[DhtScrape]()
  view.ensureShared()
  view.pinFutureRuntime()
  running.addCallback(proc() =
    if not view.finished:
      if running.hasError: view.fail(running.getError())
      else: view.complete(running.read())
  )
  view.addCallback(proc() =
    if view.isCancelled and not stopped.finished: stopped.complete()
  )
  view
