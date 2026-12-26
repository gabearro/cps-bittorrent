## Peer policy, shared by discovery, dial and inbound admission.
## Only the client's executor mutates policy or the bounded history.
from std/unicode import validateUtf8

const
  MaxPeerBans* = 4096
  MaxPeerHistory* = 64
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

proc recordPeer(client: TorrentClient, key, detail: string, generation: uint32,
                via = "", peer: PeerConn = nil, phase = "") =
  if client.peerHistory.len >= MaxPeerHistory: discard client.peerHistory.popFirst()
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
  client.peerHistory.addLast(move(entry))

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
  for i in countdown(client.peerHistory.len-1, max(0, client.peerHistory.len-max(limit, 0))):
    result.add(client.peerHistory[i])
