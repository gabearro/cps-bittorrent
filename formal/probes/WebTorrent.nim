## All WebSocket frames stay in memory. An established ordinary peer fills the
## only slot, so the real signaling loop needs no ICE gather or WebRTC sockets.
when not defined(cpsWebTorrent):
  {.error: "Compile with -d:cpsWebTorrent".}
import std/[json, strutils, times, monotimes]
import cps/runtime
import cps/bittorrent/[websocket_tracker, peer_filter, network_route]

var clockNow = monotimes.getMonoTime()
var incoming: CpsFuture[string]
var sent: seq[JsonNode]
proc getMonoTime(): MonoTime = clockNow
proc getLocalIpv6(): string = ""
proc open(socket: TrackerWebSocket, url: string, route: NetworkRoute,
          filter: PeerIpFilter, publicEndpointsOnly, allowPublicWs: bool): CpsVoidFuture =
  completedVoidFuture()
proc sendText(socket: TrackerWebSocket, value: string): CpsVoidFuture =
  sent.add(parseJson(value))
  completedVoidFuture()
proc receiveText(socket: TrackerWebSocket): CpsFuture[string] =
  doAssert incoming == nil or incoming.finished
  incoming = newCpsFuture[string]()
  incoming
proc close(socket: TrackerWebSocket) =
  if incoming != nil and not incoming.finished: incoming.cancel()

include cps/bittorrent/client

const url = "wss://tracker.invalid/announce"

proc fixture(profile: string): TorrentClient =
  var info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4, isPrivate: profile == "private",
    pieces: repeat('x', 20), files: @[FileEntry(path: "data", length: 4)])
  info.infoHash[0] = 1
  info.infoHashV1 = info.infoHash
  if profile in ["hybrid", "hybrid2", "v2"]: info.infoHashV2[0] = 2
  if profile in ["hybrid2", "v2"]: info.infoHash[0] = 2
  if profile == "v2": info.infoHashV1 = default(WebTorrentId)
  var cfg = ClientConfig(maxPeers: 1, enableWebTorrent: profile != "off",
    disableIncomingPeers: profile == "outbound")
  case profile
  of "filtered": cfg.peerFilter = parsePeerIpFilter("203.0.113.0/24")
  of "forced": cfg.encryptionMode = emForceRc4
  of "proxy": cfg.route = NetworkRoute(proxyKind: pkSocks5, proxyHost: "127.0.0.1", proxyPort: 1080)
  of "bound": cfg.route = NetworkRoute(bindAddress: "127.0.0.1")
  else: discard
  result = newTorrentClient(TorrentMetainfo(info: info, announce: url), cfg)
  result.state = csDownloading
  let peer = newPeerConn("192.0.2.1", 6881, info.infoHash, result.peerId, result.peerEvents)
  peer.state = psActive
  peer.wasConnected = true
  peer.remotePeerId[0] = 9
  result.setPeer(peer.cachedAddr, peer)
  result.connectedPeerCount = 1
  doAssert result.webOfferCount() == 0

proc checked(f: CpsVoidFuture) =
  runCps(f)
  f.read()

proc runTrace(words: seq[string]): string =
  let client = fixture(words[0])
  let running = client.startAnnounces(@[url], "")
  let group = client.trackers
  for i in 1 ..< words.len:
    case words[i]
    of "force":
      discard client.forceReannounce()
    of "tick":
      clockNow = clockNow + initDuration(seconds = 30)
      for swarm in SwarmRoute:
        for route in group.routes[swarm].values: route.wakeRoute()
    of "ack":
      let msg = %*{"action":"announce", "complete":1, "incomplete":1,
                   "interval":60, "min interval":30, "info_hash":binaryString(client.metainfo.info.infoHashV1)}
      let pending = incoming
      if pending != nil and not pending.finished: pending.complete($msg)
    of "finish":
      checked(lock(client.mtx))
      try:
        client.pieceMgr.restoreVerifiedPiece(0)
        checked(client.onPieceVerified(0, ""))
      finally:
        unlock(client.mtx)
    of "stop":
      client.stop()
      checked(running)
    else: raise newException(ValueError, "unexpected input")

  var events: seq[string]
  for frame in sent:
    let kind = frame{"event"}.getStr("update")
    let swarm = if frame["info_hash"].getStr() == binaryString(client.metainfo.info.infoHashV1): "v1" else: "other"
    events.add(swarm & "/" & kind & "/" & $frame["left"].getInt())
  result = if events.len == 0: "-" else: events.join(" ")
  if not running.finished:
    client.stop()
    checked(running)
  client.releaseTransfers()
  incoming = nil
  sent.setLen(0)

proc members(profile, stage: string): string =
  let client = fixture(profile)
  let key = client.peerKeysCached[0]
  let peer = client.peers[key]
  let remote = peer.remotePeerId
  case stage
  of "tcp": peer.transport = ptTcp
  of "utp": peer.transport = ptUtp
  else:
    peer.transport = ptWebRtc
    peer.state = psHandshaking
    peer.connGeneration = 1
    peer.remotePeerId = default(WebTorrentId)
    client.webHandshakes[key] = (remote, 1'u32)
    if stage != "claim":
      peer.state = psActive
      peer.remotePeerId = remote
      peer.handshakeComplete = true
      client.finishWebHandshake(peer, key)
      if stage == "gone": client.delPeer(key)
  var active = false
  for p in client.activePeers:
    if p.remotePeerId == remote: active = true
  result = $client.webPeerPresent(remote) & "/" & $active & "/" & $(client.webTorrentStats.pending > 0)
  client.stop()
  client.releaseTransfers()

for line in stdin.lines:
  let words = line.splitWhitespace()
  if words[0] == "members": echo members(words[1], words[2])
  else: echo runTrace(words)
