## Peer policy, shared by discovery, dial and inbound admission.
## Only the client's executor mutates policy or the bounded history.
from std/unicode import validateUtf8

const
  MaxPeerBans* = 4096
  MaxPeerHistory* = 64
  WebHistoryReserve = 6
  WebChannelOpened = "WebRTC data channel opened"
  WebPeerConnected = "WebTorrent peer connected"
  ManualDisconnectSeconds* = 60.0

proc setPeerBans*(config: var ClientConfig, ips: openArray[string]) =
  ## Install a full validated snapshot atomically, including after restore.
  var bans: HashSet[string]
  for ip in ips:
    bans.incl(canonicalPeerIp(ip))
    if bans.len > MaxPeerBans:
      raise newException(ValueError, "Too many individual bans. Use a blocklist for larger ranges.")
  config.peerBans = move(bans)

proc bannedPeerIps*(config: ClientConfig): seq[string] =
  for ip in config.peerBans: result.add(ip)
  result.sort()

proc peerIpBlocked*(client: TorrentClient, ip: string): bool {.inline.} =
  if client.config.peerFilter.blocks(ip): return true
  if client.config.peerBans.len == 0 and client.disconnectedUntil.len == 0: return false
  try:
    let host = canonicalPeerIp(ip)
    if host in client.config.peerBans: return true
    let until = client.disconnectedUntil.getOrDefault(host)
    return until != 0 and until > epochTime()
  except ValueError:
    return true

proc peerDiagnostic(text: string): string =
  ## Keep only the first line of local transport errors, never URLs, headers
  ## or an unbounded wire payload. The inspector only receives valid UTF-8.
  for c in text:
    if result.len >= 180 or c < ' ' or c == '\x7f': break
    result.add(c)
  if result.len == 0 or result.validateUtf8 >= 0 or "://" in result or
      "authorization" in result.toLowerAscii():
    return "Connection failed"

proc appendPeerEvent(client: TorrentClient, entry: sink PeerRecord) =
  if client.peerHistory.len >= MaxPeerHistory:
    var oldest = client.peerHistory.popFirst()
    if oldest.transport == "WebRTC":
      if client.olderWebEvents.len >= WebHistoryReserve: discard client.olderWebEvents.popFirst()
      client.olderWebEvents.addLast(move(oldest))
  client.peerHistory.addLast(move(entry))

proc webEvent(peer: PeerConn, channel: bool): PeerRecord =
  let direction = if peer.inbound: "Incoming" else: "Outgoing"
  PeerRecord(timestamp: (if channel: peer.timeline.channelAt else: peer.timeline.establishedAt),
    endpoint: peer.cachedAddr, generation: peer.connGeneration, source: direction,
    transport: "WebRTC", phase: (if channel: "ICE · DTLS · SCTP" else: "BitTorrent handshake"),
    detail: (if channel: WebChannelOpened else: WebPeerConnected))

proc recordPeer(client: TorrentClient, key, detail: string, generation: uint32,
                via = "", peer: PeerConn = nil, phase = "") =
  var entry = PeerRecord(timestamp: epochTime(), endpoint: key,
    detail: detail, generation: generation, via: via, phase: phase)
  if peer != nil:
    entry.source = case peer.source
      of srcDht: "DHT"
      of srcTracker: "Tracker"
      of srcPex: "PEX"
      of srcLsd: "Local discovery"
      of srcIncoming: "Incoming"
      of srcHolepunch: "Holepunch"
      of srcManual: "Manual"
      of srcMagnet: "Magnet"
      of srcUnknown: ""
    # During fallback a failed TCP connect still has the previous uTP
    # carrier in peer.transport. Use the actual operation for failed dials.
    entry.transport = case peer.connectionStep
      of stepTcpConnect: "TCP"
      of stepUtpConnect: "uTP"
      else:
        case peer.transport
        of ptTcp: "TCP"
        of ptUtp: "uTP"
        of ptWebRtc: "WebRTC"
    entry.phase = case peer.connectionStep
      of stepTcpConnect, stepUtpConnect: "Connecting"
      of stepNegotiation: "Encryption negotiation"
      of stepHandshake: "BitTorrent handshake"
      of stepExtensions: "Extension handshake"
      of stepSession: "Established session"
      of stepUnknown: ""
    if peer.transport == ptWebRtc:
      entry.source = if peer.inbound: "Incoming" else: "Outgoing"
  client.appendPeerEvent(move(entry))

proc recordClosure(client: TorrentClient, peer: PeerConn) =
  if client.state in {csStopping, csStopped} or
     (peer.wasConnected and peer.cachedAddr in client.utpReconnectInProgress): return
  var reason = peer.closeReason
  if reason.len == 0:
    reason = if peer.wasConnected or peer.handshakeComplete: "Connection closed"
             else: "Disconnected before handshake"
  client.recordPeer(peer.cachedAddr, reason, peer.connGeneration, peer.introducedBy, peer)

proc recentPeerEvents*(client: TorrentClient, limit = MaxPeerHistory): seq[PeerRecord] =
  ## Newest first, under client.mtx. Only read this for an open inspector.
  let count = clamp(limit, 0, client.peerHistory.len)
  for i in countdown(client.peerHistory.len - 1, client.peerHistory.len - count):
    result.add(client.peerHistory[i])

proc olderWebRtcEvents*(client: TorrentClient): seq[PeerRecord] =
  ## Snapshot the small overflow under client.mtx. Merge after unlocking.
  for i in countdown(client.olderWebEvents.len - 1, 0):
    result.add(client.olderWebEvents[i])

proc includeWebHistory*(events: var seq[PeerRecord], older: openArray[PeerRecord]) =
  ## The connection panel reserves up to six of its 64 rows for WebRTC.
  ## Count DHT errors against the original chronological window first.
  if older.len == 0: return
  var remaining = WebHistoryReserve
  for entry in events:
    if entry.transport == "WebRTC":
      dec remaining
      if remaining == 0: return
  remaining = min(remaining, older.len)
  # Never discard a newer WebRTC record near the tail in favor of an older one.
  var drop = events.len + remaining - MaxPeerHistory
  for i in countdown(events.high, 0):
    if drop <= 0: break
    if events[i].transport != "WebRTC":
      events.delete(i)
      dec drop
  for i in 0 ..< remaining: events.add(older[i])

proc peerUploadSnapshot*(client: TorrentClient, peer: PeerConn): PeerUploadSnapshot =
  ## Called with client.mtx held. The selected peer owns one bounded disk
  ## FIFO. Never walk other connections or attribute a previous socket's work.
  result = peer.uploadStatus()
  if client.disk == nil: return
  let turn = client.disk.uploads.peers.getOrDefault(cast[pointer](peer))
  if turn == nil: return
  for request in turn.value:
    if not request.cancelled:
      result.pending.add(PeerUploadBlock(piece: request.index, offset: request.offset,
        length: request.length, requestedAt: request.requestedAt, stage: "Reading"))

proc peerEventsFor*(client: TorrentClient, peer: PeerConn,
                    uploads: PeerUploadSnapshot): seq[PeerRecord] =
  ## Build live milestones on demand. A torrent's shared, bounded failure log
  ## can wrap within seconds. Keep connection activity independent of it.
  let transport = case peer.transport
    of ptTcp: "TCP"
    of ptUtp: "uTP"
    of ptWebRtc: "WebRTC"
  template addEvent(at: float, description: string) =
    if at > 0:
      result.add(PeerRecord(timestamp: at, endpoint: peer.cachedAddr,
        generation: peer.connGeneration, transport: transport, detail: description))
  if peer.transport == ptWebRtc:
    if peer.timeline.channelAt > 0: result.add(peer.webEvent(true))
    if peer.timeline.establishedAt > 0: result.add(peer.webEvent(false))
  else:
    addEvent(peer.timeline.establishedAt,
      if peer.inbound: "Incoming connection established" else: "Outgoing connection established")
  addEvent(uploads.firstRequestAt, "Peer requested its first block")
  addEvent(uploads.firstSentAt, "First block sent")
  addEvent(peer.firstReceivedAt, "First block received")
  if uploads.recent.len > 0 and uploads.sent > 1:
    addEvent(uploads.recent[0].sentAt, "Last block sent · Piece " & $(uploads.recent[0].piece + 1))
  for change in peer.timeline.changes:
    let detail = case change.state
      of ptUploadOpen: "Upload opened"
      of ptUploadChoked: "Upload choked"
      of ptDownloadOpen: "Peer opened download"
      of ptDownloadChoked: "Peer choked download"
      of ptInterested: "Peer interested"
      of ptNotInterested: "Peer no longer interested"
    addEvent(change.at, detail)
  # Include previous connections and introductions involving this peer, as
  # before. Reserve room for the current connection even during heavy churn.
  for i in countdown(client.peerHistory.len - 1, 0):
    if result.len >= MaxPeerHistory: break
    let entry = client.peerHistory[i]
    if peer.cachedAddr notin [entry.endpoint, entry.via]: continue
    # WebRTC channel and handshake milestones live in both scopes. A short
    # connection may have opened and closed between two UI samples.
    if peer.transport == ptWebRtc and entry.generation == peer.connGeneration and
        entry.endpoint == peer.cachedAddr and entry.transport == "WebRTC" and
        ((entry.timestamp == peer.timeline.channelAt and entry.detail == WebChannelOpened) or
         (entry.timestamp == peer.timeline.establishedAt and entry.detail == WebPeerConnected)):
      continue
    result.add(entry)
  result.sort(proc(a, b: PeerRecord): int = cmp(b.timestamp, a.timestamp))

proc peerEventsFor*(client: TorrentClient, peer: PeerConn): seq[PeerRecord] =
  client.peerEventsFor(peer, client.peerUploadSnapshot(peer))
