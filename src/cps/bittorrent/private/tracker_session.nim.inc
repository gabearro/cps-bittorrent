## A single executor owns the live tracker set. Announce and scrape share a
## route lifetime, but use independent permits, requests and response clocks.

proc wakeRoute(route: TrackerRoute) =
  if route.delay != nil and not route.delay.finished: route.delay.complete()

proc interrupt(route: TrackerRoute) =
  if not route.interrupted.finished: route.interrupted.complete()
  if route.queued != nil and not route.queued.finished: route.queued.cancel()
  route.wakeRoute()

proc wakeAnnouncements(group: TrackerGroup, force: bool,
                       suggestions: seq[string] = @[]): bool {.discardable.} =
  for swarm in SwarmRoute:
    for route in group.routes[swarm].values:
      if route.closing != nil or route.interrupted.finished or
          route.announce == nil or route.announce.finished: continue
      if force and (if route.exchanged: route.url notin suggestions else: route.url notin group.urls):
        continue
      # Coalesce clicks during a request or its forced minimum interval,
      # but never report a wakeup for an expired or withdrawn route.
      result = true
      if route.delay == nil or (force and route.forced): continue
      if force: route.forced = true
      route.wakeRoute()

proc forceReannounce*(client: TorrentClient): bool =
  ## Wake this active transfer's current announce tasks. Coalesce clicks
  ## during requests, respect the most recent minimum interval and never
  ## cause a paused transfer or an unannounced private backup to start.
  if client == nil or client.state notin {csDownloading, csSeeding}: return false
  let group = client.trackers
  if group == nil or not group.announcing or
      (group.urls.len == 0 and client.texCandidates.len == 0): return false
  group.wakeAnnouncements(force = true, suggestions = client.texCandidates)

proc stopParams(client: TorrentClient): AnnounceParams =
  result = client.trackerParams()
  result.event = teStopped
  if client.pieceMgr != nil:
    result.downloaded = client.payloadBytesReceived
    result.uploaded = client.pieceMgr.uploaded
    result.left = client.pieceMgr.bytesRemaining
  else:
    result.left = 1

proc routeJobs(route: TrackerRoute): seq[CpsVoidFuture] =
  if route.announce != nil: result.add(route.announce)
  if route.scrape != nil: result.add(route.scrape)

proc removeTrackerRoute(client: TorrentClient, route: TrackerRoute): CpsVoidFuture {.cps.} =
  # Join first. A successful response racing removal may still give us
  # a tracker ID or establish that a stopped announce is required.
  await waitAll(route.routeJobs)
  let url = route.url
  let swarm = route.swarm
  var old: TrackerRuntime
  withSpinLock(client.trackerLock):
    old = client.trackerSwarms[swarm].getOrDefault(url)
    client.trackerSwarms[swarm].del(url)
    let other = swarm.otherSwarm
    if url in client.trackerSwarms[other]:
      client.publishTracker(other, client.trackerSwarms[other][url])
    else:
      client.trackerRuntime.del(url)
  if old.announced and not url.isWebSocketTracker:
    var finalParams = client.stopParams()
    finalParams.infoHash = old.infoHash
    finalParams.trackerId = old.trackerId
    finalParams.publicEndpointsOnly = client.config.publicTrackersOnly or old.exchanged or
      client.metainfo.sourceTrackerOnly(url)
    let completed = client.trackerCompleted != nil and client.trackerCompleted.finished
    await closeTracker(url, finalParams, completed and not old.completionSent,
      client.shutdownSignal)

proc retireTrackers(client: TorrentClient, group: TrackerGroup,
                    wanted: HashSet[string]): bool =
  # Keep a removed route in its slot until the stop reply or deadline.
  # An immediate remove/re-add cannot race the previous stopped event.
  result = true
  template retiring(route: TrackerRoute): bool =
    route.closing == nil and (route.url notin wanted or
      (route.swarm == srAlternate and not client.hasAlternate) or
      (route.exchanged and route.url notin client.texCandidates))
  # Withdraw queued requests first. Releasing a busy permit can otherwise
  # launch an already-removed URL synchronously while applying the edit.
  for swarm in SwarmRoute:
    for route in group.routes[swarm].values:
      if route.queued != nil and retiring(route): route.interrupt()
  for swarm in SwarmRoute:
    for url in safeTableKeys(group.routes[swarm]):
      let route = group.routes[swarm][url]
      if retiring(route):
        route.interrupt()
        route.closing = client.removeTrackerRoute(route)
        let changed = group.changed
        route.closing.addCallback(proc() = changed.set())
      if route.closing != nil:
        if route.closing.finished: group.routes[swarm].del(url)
        else: result = false

proc disconnectPrivateSwarm(client: TorrentClient) =
  # BEP 27: a backup cannot inherit peers learned from the prior tracker.
  reset(client.pendingPeers)
  client.pendingPeerKeys.clear()
  client.otherPeerRoutes.clear()
  client.utpReconnectInProgress.clear()
  client.utpReconnectState.clear()
  for key in client.snapshotPeerKeys():
    let peer = client.peers[key]
    discard client.releaseRequests(peer, key)
    client.updateAvailability(peer.peerBitfield, false)
    peer.retirePeer()
    client.releasePeerSlot(key)

iterator launchOrder(urls: seq[string]): string =
  # Give both transports a chance in the first batch. Keep the saved tier
  # order and the order within each class, including private failover.
  var web: seq[string]
  for url in urls:
    if url.isWebSocketTracker: web.add(url)
  var next = 0
  for url in urls:
    if not url.isWebSocketTracker:
      if next < web.len:
        yield web[next]
        inc next
      yield url
  while next < web.len:
    yield web[next]
    inc next

proc launchTrackerRoutes(client: TorrentClient, group: TrackerGroup, urls: seq[string]) =
  # Interleave both wire identities. A single-topic magnet can reveal the
  # other hash later, sharing exactly the same concurrency bounds.
  for url in launchOrder(urls):
    for swarm in SwarmRoute:
      if swarm == srAlternate and not client.hasAlternate: continue
      if url.isWebSocketTracker and (not client.webTorrentEnabled or
          client.swarmHash(swarm) != client.metainfo.info.infoHashV1): continue
      var route = group.routes[swarm].getOrDefault(url)
      if route == nil:
        route = TrackerRoute(url: url, swarm: swarm, exchanged: url in client.texCandidates,
          interrupted: newCpsVoidFuture())
        route.interrupted.ensureShared()
        group.routes[swarm][url] = route
      if route.closing != nil: continue
      if url.isWebSocketTracker:
        when defined(cpsWebTorrent):
          if group.announcing and route.announce == nil:
            route.announce = client.webTorrentTracker(route, group)
        continue
      if group.announcing and route.announce == nil:
        route.announce = client.announceTracker(route, group.ipv6, group)
      if group.scraping and not route.exchanged and not url.isWebSocketTracker and
          not client.metainfo.sourceTrackerOnly(url) and route.scrape == nil:
        route.scrape = client.scrapeTracker(route, group.scrapeSlots, group.scrapeDelay)

proc joinTrackerRoutes(group: TrackerGroup): seq[CpsVoidFuture] =
  # Avoid a recursive chain of permit handoffs during a large shutdown.
  for swarm in SwarmRoute:
    for route in group.routes[swarm].values:
      if route.queued != nil: route.interrupt()
  for swarm in SwarmRoute:
    for route in group.routes[swarm].values:
      route.interrupt()
      if route.closing != nil: result.add(route.closing)
      else: result.add(route.routeJobs)

proc trackerSession(client: TorrentClient, group: TrackerGroup): CpsVoidFuture {.cps.} =
  while client.state in {csDownloading, csSeeding}:
    group.changed.clear()
    let desired = if client.isPrivate and group.urls.len > 0:
                    @[group.urls[group.privateIndex]]
                  else: group.urls & client.texCandidates
    let retired = client.retireTrackers(group, desired.toHashSet())
    if group.switchPrivate and retired:
      await lock(client.mtx)
      try:
        client.disconnectPrivateSwarm()
        group.switchPrivate = false
        # A late private flag may leave the first route asleep after its
        # peer list was discarded along with the other trackers' peers.
        group.wakeAnnouncements(force = true)
      finally:
        unlock(client.mtx)
    if client.state notin {csDownloading, csSeeding}: break
    if not group.switchPrivate: client.launchTrackerRoutes(group, desired)
    await group.changed.wait()
  await waitAll(group.joinTrackerRoutes())
  reset(group.routes)
  client.trackers = nil

proc trackerGroup(client: TorrentClient, urls: seq[string]): TrackerGroup =
  if client.trackers == nil:
    client.trackers = TrackerGroup(urls: client.permittedTrackers(urls), changed: newAsyncEvent(),
      announceSlots: newAsyncSemaphore(MaxTrackerRequests),
      announceTurns: [false: newAsyncSemaphore(1), true: newAsyncSemaphore(1)],
      scrapeSlots: newAsyncSemaphore(MaxScrapeRequests))
  client.trackers

proc runTrackers(client: TorrentClient, group: TrackerGroup): CpsVoidFuture =
  if group.task == nil: group.task = client.trackerSession(group)
  else: group.changed.set()
  group.task

proc armTrackerCompletion(client: TorrentClient, group: TrackerGroup) =
  client.trackerCompleted = newCpsVoidFuture()
  client.trackerCompleted.ensureShared()
  client.trackerCompleted.addCallback(proc() = group.wakeAnnouncements(force = false))

proc withdrawTrackerCompletion(client: TorrentClient) =
  # A delayed reply or stop can still be waiting to report completion.
  # Require a fresh download after losing data. Leave each route's record
  # of an already sent completion and an initial seed's nil signal intact.
  if client.trackerCompleted == nil or not client.trackerCompleted.finished: return
  if client.trackers == nil: client.trackerCompleted = nil
  else: client.armTrackerCompletion(client.trackers)

proc startAnnounces(client: TorrentClient, urls: seq[string], ipv6: string): CpsVoidFuture =
  let group = client.trackerGroup(urls)
  if not group.announcing:
    group.announcing = true
    group.ipv6 = ipv6
    if client.state == csDownloading: client.armTrackerCompletion(group)
  client.runTrackers(group)

proc trackerLoop(client: TorrentClient): CpsVoidFuture =
  let urls = client.trackerGroup(collectTrackerUrls(client.metainfo)).urls
  if client.config.route.constrained:
    let address = client.config.route.bindAddress
    if not client.config.route.isProxied and isPublicIpv6(address):
      client.localIpv6 = address
  elif urls.len > 0 or client.dhtEnabled or client.config.enablePex:
    client.localIpv6 = getLocalIpv6()
  # Even a trackerless torrent can receive an explicit edit or a TEX update.
  client.startAnnounces(urls, client.localIpv6)
