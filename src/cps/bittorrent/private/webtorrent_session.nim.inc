## A WebSocket carries tracker messages only. Established data channels
## belong to PeerConn, independently of tracker reconnections or edits.
const
  MaxWebTorrentPending = 8
  WebOfferGraceMs = 150
  WebGatherTimeoutMs = 6500
  WebOfferLifetimeMs = 50_000
  WebAnnounceTimeoutMs = 15_000
  WebSignalRate = 64

type
  WebPhase = enum
    wpGathering, wpOffered, wpAnswering, wpNegotiating, wpOpen, wpTransferred, wpRetired
  WebPending = ref object
    id, remote: WebTorrentId
    stream: WebRtcStream
    incoming: bool
    phase: WebPhase
    task: CpsVoidFuture

  WebSession = ref object
    socket: TrackerWebSocket
    route: TrackerRoute
    localBind: string
    trackerId: string
    pending: seq[WebPending]
    recent: seq[WebTorrentId]
    received: int
    window: MonoTime
    open, announced, completed, closing: bool
    retryAt: int64  # monotonic milliseconds, zero when the extra batch was used

proc webLocalBind(client: TorrentClient, url: string): string =
  # Explicit test/LAN policy is deliberately limited to a numeric loopback
  # tracker. No hostname, magnet xs or redirect can opt into this path.
  if not client.config.allowLocalWebTorrent: return
  let host = web_uri.parseUri(url).hostname
  if host in ["127.0.0.1", "::1"]: result = host

proc webCandidateFilter(client: TorrentClient, localBind: string): WebRtcCandidateFilter =
  # ICE runs on the reactor, separate from the owner of the live peer table.
  # Take a value snapshot and recheck live policy again when admitting.
  let bans = client.config.bannedPeerIps()
  result = proc(ip: string, port: int): bool =
    if localBind.len > 0 and ip != localBind: return false
    if localBind.len == 0 and not publicSourceAddress(ip): return false
    try: result = canonicalPeerIp(ip) notin bans
    except ValueError: discard

proc webParams(client: TorrentClient, session: WebSession, event: TrackerEvent): AnnounceParams =
  result.infoHash = client.swarmHash(session.route.swarm)
  result.peerId = client.peerId
  result.event = event
  result.trackerId = session.trackerId
  if client.pieceMgr != nil:
    result.downloaded = client.payloadBytesReceived
    result.uploaded = client.pieceMgr.uploaded
    result.left = client.pieceMgr.bytesRemaining
  else:
    result.left = 1

proc webLive(client: TorrentClient, session: WebSession): bool {.inline.} =
  not session.closing and client.activeRoute(session.route) and client.webTorrentEnabled()

proc webPeerPresent(client: TorrentClient, id: WebTorrentId): bool =
  if id == client.peerId: return true
  for claim in client.webHandshakes.values:
    if claim.id == id: return true
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer != nil and peer.state == psActive and peer.remotePeerId == id: return true

proc adoptWebPeer(client: TorrentClient, session: WebSession, p: WebPending): bool =
  # Called while holding mtx. Do not equate SCTP or DTLS setup with a
  # BitTorrent connection. The wire greeting must match the advertised ID.
  if not client.webLive(session) or p.phase != wpOpen or client.webPeerPresent(p.remote) or
      (p.incoming and client.config.disableIncomingPeers): return false
  let stream = p.stream
  if stream.remotePort notin 1..65535: return false
  let ip = stream.remoteIp
  let port = uint16(stream.remotePort)
  if ip.len == 0 or client.peerIpBlocked(ip): return false
  if (session.localBind.len == 0 and not publicSourceAddress(ip)) or
      (session.localBind.len > 0 and ip != session.localBind): return false
  let key = peerKey(ip, port)
  if key in client.peers or not client.canAdmitPeer(key, ip, tcpOnly = true): return false
  var count = 0
  for pk in client.peerKeysCached:
    if peerIpFromKey(pk) == ip:
      inc count
      if count >= MaxPerIp: return false
  var extensions = client.localExtensions
  # These endpoints are ICE candidates, not BitTorrent listen ports.
  extensions.unregisterExtension(UtHolepunchName)
  extensions.unregisterExtension(UtPexName)
  let peer = newPeerConn(ip, port, client.swarmHash(session.route.swarm),
    client.peerId, client.peerEvents, extensions)
  inc client.nextConnGeneration
  peer.connGeneration = client.nextConnGeneration
  peer.source = srcTracker
  peer.transport = ptWebRtc
  peer.inbound = p.incoming
  peer.priority = client.endpointPriority(ip, port, srcTracker)
  peer.localMetadataSize = client.rawInfoDict.len
  peer.bandwidthLimiter = client.bandwidthLimiter
  peer.torrentWireDownloaded = addr client.wireDownloaded
  peer.torrentWireUploaded = addr client.wireUploaded
  client.setPeer(key, peer)
  inc client.halfOpenCount
  client.webHandshakes[key] = (p.remote, peer.connGeneration)
  peer.timeline.channelAt = epochTime()
  client.appendPeerEvent(peer.webEvent(true))
  p.phase = wpTransferred
  discard peer.runWebTorrent(stream.AsyncStream, p.remote)
  true

proc eligibleWebSetup(client: TorrentClient, session: WebSession, p: WebPending): bool =
  client.webLive(session) and (not p.incoming or not client.config.disableIncomingPeers)

proc awaitWebPeer(client: TorrentClient, session: WebSession,
                  pending: WebPending): CpsVoidFuture {.cps.} =
  # This is the sole owner of the setup slot. The tracker may interrupt
  # gathering, the answer write, ICE or lock acquisition. Never close a
  # channel after ownership passed to the BitTorrent peer.
  defer:
    dec client.webTorrentPending
    if pending.phase != wpTransferred:
      pending.phase = wpRetired
      pending.stream.close()
  try:
    if pending.incoming:
      let sdp = await pending.stream.localDescription()
      if not client.eligibleWebSetup(session, pending): return
      let params = client.webParams(session, teNone)
      await session.socket.sendText(webTorrentAnswer(params, pending.remote, pending.id, sdp))
      inc client.webCounters.answersSent
      if not client.eligibleWebSetup(session, pending): return
      pending.phase = wpNegotiating
    await pending.stream.waitOpen()
    if not client.webLive(session): return
    if pending.phase != wpNegotiating:
      inc client.webCounters.failed
      return
    pending.phase = wpOpen
    inc client.webCounters.channelsOpened
    await lock(client.mtx)
    try:
      if not client.adoptWebPeer(session, pending) and client.webLive(session):
        inc client.webCounters.skipped
    finally:
      unlock(client.mtx)
  except CatchableError:
    # Failed ICE pairs are routine. Never log SDP, candidates or credentials.
    # A stop, route edit or incoming-policy change is not a network failure.
    if pending.phase != wpRetired and client.eligibleWebSetup(session, pending):
      inc client.webCounters.failed
      # Only matched signaling concerns a peer. An unclaimed outgoing
      # offer expiring is routine. Never expose candidate addresses, SDP,
      # offer IDs, tracker URLs or exception text from failed negotiations.
      if pending.phase in {wpAnswering, wpNegotiating}:
        let failure = PeerRecord(timestamp: epochTime(), transport: "WebRTC",
          source: (if pending.incoming: "Incoming" else: "Outgoing"),
          phase: (if pending.phase == wpAnswering: "Signaling" else: "Data channel setup"),
          detail: (if pending.phase == wpAnswering: "Could not answer WebTorrent offer"
                   else: "WebRTC connection failed"))
        await lock(client.mtx)
        try:
          if client.eligibleWebSetup(session, pending):
            client.appendPeerEvent(failure)
        finally:
          unlock(client.mtx)

proc pruneWeb(session: WebSession) =
  for i in countdown(session.pending.high, 0):
    let p = session.pending[i]
    if p.task != nil and p.task.finished: session.pending.del(i)

proc startWebPeer(client: TorrentClient, session: WebSession, incoming: bool,
                  signal = WebTorrentSignal()): WebPending =
  session.pruneWeb()
  if not client.webLive(session) or client.freePeerSlots <= 0 or
      client.webTorrentPending >= min(MaxWebTorrentPending, client.freePeerSlots + 1):
    return
  let local = session.localBind
  let servers = if local.len == 0: client.config.webTorrentIceServers else: @[]
  let filter = client.webCandidateFilter(local)
  try:
    if incoming:
      if client.config.disableIncomingPeers or client.webPeerPresent(signal.peerId) or
          signal.offerId in session.recent: return
      for peer in session.pending:
        if peer.phase in {wpAnswering, wpNegotiating, wpOpen} and
            peer.remote == signal.peerId: return
      if session.recent.len >= WebSignalRate: session.recent.delete(0)
      session.recent.add(signal.offerId)
      let stream = rtc_server.acceptWebRtcOffer(signal.sdp, servers, local, local.len == 0,
        filter, WebOfferLifetimeMs)
      result = WebPending(id: signal.offerId, incoming: true, phase: wpAnswering,
                          stream: stream, remote: signal.peerId)
    else:
      let id = newWebTorrentOfferId()
      let stream = rtc_client.newWebRtcClient(servers, local, publicOnly = local.len == 0,
        candidateFilter = filter, timeoutMs = WebOfferLifetimeMs)
      result = WebPending(id: id, stream: stream)
  except CatchableError:
    inc client.webCounters.failed
    return nil
  inc client.webTorrentPending
  session.pending.add(result)
  result.task = client.awaitWebPeer(session, result)

proc acceptWebAnswer(client: TorrentClient, session: WebSession, signal: WebTorrentSignal) =
  # A response belongs to a single advertised offer in this tracker
  # session. Never reapply SDP to a negotiating or transferred channel.
  if not client.webLive(session): return
  session.pruneWeb()
  for p in session.pending:
    if p.phase != wpOffered or p.id != signal.offerId: continue
    if client.webPeerPresent(signal.peerId):
      inc client.webCounters.skipped
      p.phase = wpRetired
      p.stream.close()
      return
    p.remote = signal.peerId
    p.phase = wpNegotiating
    try: p.stream.setRemoteDescription(signal.sdp)
    except CatchableError: p.stream.close()
    return
  inc client.webCounters.skipped

proc webNow(): int64 {.inline.} = getMonoTime().ticks div 1_000_000

proc webOfferCapacity(client: TorrentClient): int =
  let reserve = if client.config.disableIncomingPeers: 0 else: 2
  min(client.freePeerSlots, MaxWebTorrentPending - reserve)

proc webOfferCount(client: TorrentClient): int =
  # A non-trickle tracker consumes one offer per peer. Give the first
  # download four chances to find a viable route, then use the regular
  # budget. Leave capacity for peers that send offers to us.
  let pending = client.webTorrentPending
  let open = client.webOfferCapacity - pending
  let cold = client.state == csDownloading and pending == 0 and client.connectedPeerCount == 0
  min(max(0, open), if cold: 4 else: 2)

proc webOfferCount(client: TorrentClient, session: WebSession): int =
  # Divide the bounded offer budget across resident trackers instead of
  # letting the fastest upgrade take all the offers. Do not reserve slots
  # in the actual peer table: admission is checked again after ICE opens.
  result = client.webOfferCount()
  let group = client.trackers
  if result == 0 or group == nil: return
  var residents, index, waiting: int
  for url in group.urls:
    if not url.isWebSocketTracker: continue
    if url == session.route.url: index = residents
    inc residents
    let route = group.routes[session.route.swarm].getOrDefault(url)
    if route != nil and route.awaitingOffer and not route.interrupted.finished: inc waiting
  if residents <= 1: return
  let capacity = client.webOfferCapacity
  var quota = capacity div residents + ord(index < capacity mod residents)
  # Retain the full cold-start batch when two offers still fit on each
  # other route, including an outbound-only download with three trackers.
  if client.webTorrentPending == 0:
    quota = max(quota, capacity - 2 * (residents - 1))
  result = min(result, max(1, quota))
  # If there were fewer offers than trackers, let an empty route use the
  # next free slot before an already-served tracker takes a second turn.
  if not session.route.awaitingOffer:
    result = min(result, max(0, capacity - client.webTorrentPending - waiting))

proc webTransportBusy(client: TorrentClient, session: WebSession): bool =
  # Ordinary peers and unanswered offers are not a path to a browser.
  # Defer while negotiating or connected; the last peer can still leave.
  if client.webHandshakes.len > 0: return true
  for pending in session.pending:
    if pending.phase in {wpAnswering, wpNegotiating, wpOpen}: return true
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer == nil or peer.transport != ptWebRtc or peer.state == psDisconnected: continue
    # An idle confirmed seed cannot consume our uploads. It can coexist
    # with the single spare offer batch after the tracker's minimum.
    if client.state == csSeeding and peer.wasConnected and peer.state == psActive and
        not peer.peerInterested and (peer.peerUploadOnly or peer.markedSeedAt > 0) and
        not peer.hasPendingUpload: continue
    return true

proc takeWebRetry(client: TorrentClient, session: WebSession, now, due: int64): bool =
  if session.retryAt == 0 or now < session.retryAt: return false
  # The scheduled announce takes precedence when a gather could overlap
  # it. Every other deferral must move the local wakeup into the future.
  session.retryAt = 0
  if now + WebGatherTimeoutMs >= due or not client.webTorrentEnabled or
      client.state notin {csDownloading, csSeeding}: return false
  if client.webTransportBusy(session):
    session.route.awaitingOffer = false
    session.retryAt = min(due, now + 10_000)
  elif client.webOfferCount(session) == 0:
    # ICE offers can outlive the tracker minimum. Wait for a free slot
    # without sending an empty announce or spending the one retry.
    session.retryAt = min(due, now + 2000)
  else:
    result = true

proc gatherWebOffers(descriptions: seq[CpsFuture[string]],
                     interrupted: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # Each offer uses a separate ICE socket. A failed gather must not
  # win the race or force a usable description to wait for a silent one.
  let deadline = webNow() + WebGatherTimeoutMs
  while not interrupted.finished:
    var pending: seq[CpsFuture[string]]
    var ready = false
    for desc in descriptions:
      if not desc.finished: pending.add(desc)
      elif not desc.hasError: ready = true
    let left = int(deadline - webNow())
    if pending.len == 0 or left <= 0: return
    if ready or pending.len == 1:
      let delay = if ready: min(WebOfferGraceMs, left) else: left
      await waitAllOrSignal(pending, delay, interrupted)
      return
    let first = race(pending)
    await waitAllOrSignal([first], left, interrupted)

proc webOffers(client: TorrentClient, session: WebSession, count: int): CpsFuture[seq[WebTorrentOffer]] {.cps.} =
  # Gather concurrently, without holding the torrent mutex or an announce
  # semaphore for the lifetime of a WebSocket. The tracker consumes offers
  # one-for-one. An unanswered offer is never reused on another announce.
  var peers: seq[WebPending]
  var descriptions: seq[CpsFuture[string]]
  for i in 0..<count:
    let pending = client.startWebPeer(session, false)
    if pending == nil: break
    peers.add(pending)
    descriptions.add(pending.stream.localDescription())
  if descriptions.len > 0:
    await gatherWebOffers(descriptions, session.route.interrupted)
  var offers: seq[WebTorrentOffer]
  for i in 0..<descriptions.len:
    let f = descriptions[i]
    if f.finished and not f.hasError and not peers[i].task.finished and
        peers[i].phase == wpGathering:
      peers[i].phase = wpOffered
      offers.add(WebTorrentOffer(id: peers[i].id, sdp: f.read()))
    else:
      peers[i].stream.close()
  return offers

proc sendWebAnnounce(client: TorrentClient, session: WebSession,
                     event: TrackerEvent, retry = false): CpsVoidFuture {.cps.} =
  var offers: seq[WebTorrentOffer]
  if event notin {teStopped, teCompleted}:
    var budget = client.webOfferCount(session)
    if retry: budget = min(2, budget)
    offers = await client.webOffers(session, budget)
    session.route.awaitingOffer = budget == 0 or (event == teStarted and offers.len == 0)
  if not client.webLive(session): return
  let body = webTorrentAnnounce(client.webParams(session, event), offers)
  let send = session.socket.sendText(body)
  await waitAllOrSignal([send], WebAnnounceTimeoutMs, session.route.interrupted)
  if not send.finished:
    session.socket.close()
    raise newException(TrackerWebSocketError, "WebTorrent announce interrupted")
  send.read()
  client.webCounters.offersSent += offers.len

proc readWebSignal(session: WebSession): CpsFuture[string] =
  # A long-lived read can span many capacity checks. Attach one waker to
  # the read rather than retaining a new timeout callback on every check.
  result = session.socket.receiveText()
  if not result.finished:
    result.addCallback(proc() =
      let wake = session.route.delay
      if not session.closing and wake != nil and not wake.finished: wake.complete())

proc webDialog(client: TorrentClient, session: WebSession, group: TrackerGroup): CpsVoidFuture {.cps.} =
  let route = session.route
  let swarm = route.swarm
  let url = route.url
  let acquired = await group.acquireAnnounce(route)
  if not acquired: return
  try:
    if not client.webLive(session): raise newException(TrackerWebSocketError, "Tracker stopped")
    let opening = session.socket.open(url, client.config.route, client.config.peerFilter,
      publicEndpointsOnly = session.localBind.len == 0,
      allowPublicWs = not client.metainfo.sourceTrackerOnly(url))
    await waitAllOrSignal([opening], TrackerTimeoutMs, route.interrupted)
    if not client.webLive(session): raise newException(TrackerWebSocketError, "Tracker stopped")
    if not opening.finished: raise newException(TrackerWebSocketError, "WebSocket connection timed out")
    opening.read()
    session.open = true
    session.completed = client.state == csSeeding
    await client.sendWebAnnounce(session, teStarted)
  finally:
    group.announceSlots.release()
  var reading: CpsFuture[string]
  var due = webNow() + WebAnnounceTimeoutMs
  var earliest = due
  var retry = false
  var awaitingReply = true
  var event = teStarted
  while client.webLive(session):
    let now = webNow()
    let completed = not session.completed and client.trackerCompleted != nil and
      client.trackerCompleted.finished
    if awaitingReply and now >= due:
      raise newException(TrackerWebSocketError, "WebTorrent announce timed out")
    let regular = completed or now >= due or (route.forced and now >= earliest)
    if not awaitingReply:
      retry = not regular and client.takeWebRetry(session, now, due)
    if not awaitingReply and (regular or retry):
      event = if completed: teCompleted else: teNone
      if completed: session.completed = true
      route.forced = false
      client.beginTracker(url, swarm, false)
      await client.sendWebAnnounce(session, event, retry)
      awaitingReply = true
      due = webNow() + WebAnnounceTimeoutMs
      continue
    var limit = due
    if not awaitingReply:
      if route.forced: limit = min(limit, earliest)
      if session.retryAt != 0: limit = min(limit, session.retryAt)
    if reading == nil: reading = session.readWebSignal()
    route.delay = newCpsVoidFuture()
    route.delay.ensureShared()
    if not reading.finished:
      await sleepOrSignal(int(clamp(limit - now, 1, 3_600_000)), route.delay)
    route.delay = nil
    # The read waker also exists during an in-flight announce. A manual
    # refresh at that point is satisfied by the pending reply.
    if awaitingReply: route.forced = false
    if not client.webLive(session): return
    if not reading.finished: continue
    let text = reading.read()
    reading = nil
    if (getMonoTime() - session.window).inSeconds >= 1:
      session.received = 0
      session.window = getMonoTime()
    inc session.received
    if session.received > WebSignalRate:
      raise newException(TrackerWebSocketError, "WebTorrent signaling limit reached")
    let signal = decodeWebTorrentSignal(text, client.swarmHash(swarm), client.peerId)
    case signal.kind
    of wtAnnounce:
      if not awaitingReply: continue
      awaitingReply = false
      session.announced = true
      inc client.webCounters.announces
      let response = signal.response
      if response.trackerId.len > 0: session.trackerId = response.trackerId
      # A completion event may have interrupted a longer minimum. Keep
      # that deadline, even when the new response has a shorter one.
      let received = webNow()
      earliest = max(earliest, received + response.minInterval.int64 * 1000)
      let delay = max(response.interval, int((earliest - received + 999) div 1000))
      due = received + delay.int64 * 1000
      # One extra batch per normal announce, including completion and
      # periodic announces. Its own reply must never re-arm the timer.
      session.retryAt = if retry or earliest >= due: 0'i64 else: earliest
      client.noteAnnounce(url, event, response, epochTime(), delay, swarm)
      client.reportTrackerResult(0, true)
    of wtFailure: raise newException(TrackerWebSocketError, "WebSocket tracker declined the announce")
    of wtAnswer:
      inc client.webCounters.answersReceived
      client.acceptWebAnswer(session, signal)
    of wtOffer:
      inc client.webCounters.offersReceived
      let failures = client.webCounters.failed
      if client.startWebPeer(session, true, signal) == nil and client.webCounters.failed == failures:
        inc client.webCounters.skipped
    of wtIgnore: discard

proc closeWebSession(client: TorrentClient, session: WebSession): CpsVoidFuture {.cps.} =
  session.closing = true
  session.route.awaitingOffer = false
  var pending: seq[CpsVoidFuture]
  for p in session.pending:
    if p.phase notin {wpTransferred, wpRetired}: p.stream.close()
    if p.task != nil and not p.task.finished: pending.add(p.task)
  if session.open and session.announced and not client.shutdownSignal.finished:
    # Completion can arrive while a regular announce awaits its reply.
    # The socket serializes whole frames. Queue both in order under the
    # same bounded close deadline, without waiting for another response.
    var finalWrites: seq[CpsVoidFuture]
    if not session.completed and client.trackerCompleted != nil and client.trackerCompleted.finished:
      session.completed = true
      finalWrites.add(session.socket.sendText(webTorrentAnnounce(client.webParams(session, teCompleted), [])))
    finalWrites.add(session.socket.sendText(webTorrentAnnounce(client.webParams(session, teStopped), [])))
    await waitAllOrSignal(finalWrites, 200, client.shutdownSignal)
  session.socket.close()
  if pending.len > 0: await waitAll(pending)
  session.pending.setLen(0)

proc webTorrentTracker(client: TorrentClient, route: TrackerRoute,
                       group: TrackerGroup): CpsVoidFuture {.cps.} =
  var failures = 0
  while client.activeRoute(route) and client.webTorrentEnabled():
    let session = WebSession(socket: newTrackerWebSocket(), route: route, window: getMonoTime(),
      localBind: client.webLocalBind(route.url))
    client.beginTracker(route.url, route.swarm, false)
    var reason = "WebSocket tracker disconnected"
    try:
      await client.webDialog(session, group)
    except TrackerWebSocketError as err:
      reason = err.msg
    except CatchableError: discard
    await client.closeWebSession(session)
    if not client.activeRoute(route) or not client.webTorrentEnabled(): break
    if session.announced: failures = 0
    let delay = min(900, 15 shl min(failures, 6))
    inc failures
    client.noteAnnounce(route.url, teNone, TrackerResponse(failureReason: reason,
      complete: -1, incomplete: -1), epochTime(), delay, route.swarm)
    client.reportTrackerResult(0, false)
    await client.waitAnnounce(route, delay, 10, false)
