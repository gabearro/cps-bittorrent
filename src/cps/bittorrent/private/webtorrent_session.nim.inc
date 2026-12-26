## A WebSocket carries tracker messages only. Established data channels
## belong to PeerConn, independently of tracker reconnections or edits.
const
  MaxWebTorrentPending = 8
  WebOfferLifetimeMs = 50_000
  WebAnnounceTimeoutMs = 15_000
  WebSignalRate = 64

type
  WebPending = ref object
    id, remote: WebTorrentId
    stream: WebRtcStream
    incoming, answered, transferred: bool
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
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer != nil and peer.state == psActive and peer.remotePeerId == id: return true

proc adoptWebPeer(client: TorrentClient, session: WebSession, p: WebPending): bool =
  # Called while holding mtx. Do not equate SCTP or DTLS setup with a
  # BitTorrent connection. The wire greeting must match the advertised ID.
  if not client.webLive(session) or not p.answered or client.webPeerPresent(p.remote) or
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
  p.transferred = true
  discard peer.runWebTorrent(stream.AsyncStream, p.remote)
  true

proc awaitWebPeer(client: TorrentClient, session: WebSession,
                  pending: WebPending): CpsVoidFuture {.cps.} =
  defer:
    if not pending.transferred: pending.stream.close()
    dec client.webTorrentPending
  try:
    if pending.incoming:
      let sdp = await pending.stream.localDescription()
      if not client.webLive(session): return
      let params = client.webParams(session, teNone)
      await session.socket.sendText(webTorrentAnswer(params, pending.remote, pending.id, sdp))
    await pending.stream.waitOpen()
    if not client.webLive(session): return
    await lock(client.mtx)
    try: discard client.adoptWebPeer(session, pending)
    finally: unlock(client.mtx)
  except CatchableError:
    # Failed ICE pairs are routine. Never log SDP, candidates or credentials.
    discard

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
        if peer.answered and peer.remote == signal.peerId: return
      if session.recent.len >= WebSignalRate: session.recent.delete(0)
      session.recent.add(signal.offerId)
      let stream = rtc_server.acceptWebRtcOffer(signal.sdp, servers, local, local.len == 0,
        filter, WebOfferLifetimeMs)
      result = WebPending(id: signal.offerId, incoming: true, answered: true,
                          stream: stream, remote: signal.peerId)
    else:
      let id = newWebTorrentOfferId()
      let stream = rtc_client.newWebRtcClient(servers, local, publicOnly = local.len == 0,
        candidateFilter = filter, timeoutMs = WebOfferLifetimeMs)
      result = WebPending(id: id, stream: stream)
  except CatchableError: return nil
  inc client.webTorrentPending
  session.pending.add(result)
  result.task = client.awaitWebPeer(session, result)

proc acceptWebAnswer(client: TorrentClient, session: WebSession, signal: WebTorrentSignal) =
  if client.webPeerPresent(signal.peerId): return
  session.pruneWeb()
  for p in session.pending:
    if p.incoming or p.answered or p.id != signal.offerId: continue
    p.answered = true
    p.remote = signal.peerId
    try: p.stream.setRemoteDescription(signal.sdp)
    except CatchableError: p.stream.close()
    return

proc webOffers(client: TorrentClient, session: WebSession): CpsFuture[seq[WebTorrentOffer]] {.cps.} =
  # Gather concurrently, without holding the torrent mutex or an announce
  # semaphore for the lifetime of a WebSocket. The tracker consumes offers
  # one-for-one. An unanswered offer is never reused on another announce.
  var peers: seq[WebPending]
  var descriptions: seq[CpsFuture[string]]
  let count = min(2, max(0, client.freePeerSlots - client.webTorrentPending))
  for i in 0..<count:
    let pending = client.startWebPeer(session, false)
    if pending == nil: break
    peers.add(pending)
    descriptions.add(pending.stream.localDescription())
  if descriptions.len > 0:
    await waitAllOrSignal(descriptions, 6500, session.route.interrupted)
  var offers: seq[WebTorrentOffer]
  for i in 0..<descriptions.len:
    let f = descriptions[i]
    if f.finished and not f.hasError and not peers[i].task.finished:
      offers.add(WebTorrentOffer(id: peers[i].id, sdp: f.read()))
    else:
      peers[i].stream.close()
  return offers

proc sendWebAnnounce(client: TorrentClient, session: WebSession,
                     event: TrackerEvent): CpsVoidFuture {.cps.} =
  var offers: seq[WebTorrentOffer]
  if event notin {teStopped, teCompleted}:
    offers = await client.webOffers(session)
  if not client.webLive(session): return
  let body = webTorrentAnnounce(client.webParams(session, event), offers)
  let send = session.socket.sendText(body)
  await waitAllOrSignal([send], WebAnnounceTimeoutMs, session.route.interrupted)
  if not send.finished:
    session.socket.close()
    raise newException(TrackerWebSocketError, "WebTorrent announce interrupted")
  send.read()

proc webNow(): int64 {.inline.} = getMonoTime().ticks div 1_000_000

proc webDialog(client: TorrentClient, session: WebSession, permits: AsyncSemaphore): CpsVoidFuture {.cps.} =
  let route = session.route
  let swarm = route.swarm
  let url = route.url
  await permits.acquire()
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
    permits.release()
  var reading: CpsFuture[string]
  var due = webNow() + WebAnnounceTimeoutMs
  var earliest = due
  var awaitingReply = true
  var event = teStarted
  while client.webLive(session):
    let now = webNow()
    let completed = not session.completed and client.trackerCompleted != nil and
      client.trackerCompleted.finished
    if awaitingReply and now >= due:
      raise newException(TrackerWebSocketError, "WebTorrent announce timed out")
    if not awaitingReply and (completed or now >= due or (route.forced and now >= earliest)):
      event = if completed: teCompleted else: teNone
      if completed: session.completed = true
      route.forced = false
      client.beginTracker(url, swarm, false)
      await client.sendWebAnnounce(session, event)
      awaitingReply = true
      due = webNow() + WebAnnounceTimeoutMs
      continue
    let limit = if route.forced and not awaitingReply: earliest else: due
    if reading == nil: reading = session.socket.receiveText()
    route.delay = newCpsVoidFuture()
    route.delay.ensureShared()
    await waitAllOrSignal([reading], int(clamp(limit - now, 1, 3_600_000)), route.delay)
    route.delay = nil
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
      let response = signal.response
      if response.trackerId.len > 0: session.trackerId = response.trackerId
      let delay = max(response.interval, response.minInterval)
      due = webNow() + delay.int64 * 1000
      earliest = webNow() + response.minInterval.int64 * 1000
      client.noteAnnounce(url, event, response, epochTime(), delay, swarm)
      client.reportTrackerResult(0, true)
    of wtFailure: raise newException(TrackerWebSocketError, "WebSocket tracker declined the announce")
    of wtAnswer: client.acceptWebAnswer(session, signal)
    of wtOffer: discard client.startWebPeer(session, true, signal)
    of wtIgnore: discard

proc closeWebSession(client: TorrentClient, session: WebSession): CpsVoidFuture {.cps.} =
  session.closing = true
  var pending: seq[CpsVoidFuture]
  for p in session.pending:
    if not p.transferred: p.stream.close()
    if p.task != nil and not p.task.finished: pending.add(p.task)
  if session.open and session.announced and not client.shutdownSignal.finished:
    let msg = webTorrentAnnounce(client.webParams(session, teStopped), [])
    let stopping = session.socket.sendText(msg)
    await waitAllOrSignal([stopping], 200, client.shutdownSignal)
  session.socket.close()
  if pending.len > 0: await waitAll(pending)
  session.pending.setLen(0)

proc webTorrentTracker(client: TorrentClient, route: TrackerRoute,
                       permits: AsyncSemaphore): CpsVoidFuture {.cps.} =
  var failures = 0
  while client.activeRoute(route) and client.webTorrentEnabled():
    let session = WebSession(socket: newTrackerWebSocket(), route: route, window: getMonoTime(),
      localBind: client.webLocalBind(route.url))
    client.beginTracker(route.url, route.swarm, false)
    var reason = "WebSocket tracker disconnected"
    try:
      await client.webDialog(session, permits)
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
