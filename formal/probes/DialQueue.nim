## Exercise connectLoop through actual admission. Only the transport entry
## point is local. No sockets, tracker workers, listeners or live transfers.
import cps/runtime
import cps/bittorrent/peer
import std/[monotimes, tempfiles]

var started: seq[(string, uint16)]
proc run(peer: PeerConn): CpsVoidFuture =
  started.add((peer.ip, peer.port))
  completedVoidFuture()

# A short scripted batch runs within one scheduler slice.
let tickTime = monotimes.getMonoTime()
proc getMonoTime(): MonoTime = tickTime

include cps/bittorrent/client

const
  Shared = "192.0.2.1"
  First = 6100'u16
  Other = 6101'u16
  Free = "192.0.2.2"
  Reserved = "192.0.2.3"
  Exact = 6300'u16
  Relay = "192.0.2.4"

proc check(f: CpsVoidFuture) =
  runCps(f)
  f.read()

proc fixture(root: string, seed: bool, cap: int): TorrentClient =
  let info = bDict()
  info["length"] = bInt(4)
  info["piece length"] = bInt(4)
  info["pieces"] = bStr(repeat('x', 20))
  info["name"] = bStr("sample")
  let torrent = bDict()
  torrent["info"] = info
  let config = ClientConfig(downloadDir: root / "files", peerCacheDir: root / "cache",
    maxPeers: cap, enablePex: true, enableUtp: true, enableHolepunch: true)
  result = newTorrentClient(parseTorrent(encode(torrent)), config)
  result.state = if seed: csSeeding else: csDownloading
  result.restoreVerifiedPieces(@[seed])
  doAssert result.metadataWindow == nil and result.layerExchange == nil

proc restore(tc: TorrentClient, pair: bool) =
  let now = getTime().toUnix
  var hints: seq[PeerHint]
  if pair: hints.add(PeerHint(address: (Shared, First), seen: now, confirmed: 6))
  hints.add(PeerHint(address: (Shared, Other), seen: now, confirmed: 5))
  writePeerHistory(tc.config.peerCacheDir, tc.metainfo.info.peerCacheKey(), hints)
  check(tc.restorePeerHistory())
  doAssert tc.peerHints.len == hints.len and tc.historyDialAllowed(Shared, Other)

proc event(tc: TorrentClient, p: PeerConn, kind: PeerEventKind) =
  check(tc.handlePeerEvent(PeerEvent(kind: kind, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration)))

proc occupy(tc: TorrentClient, host: string, connected: bool): PeerConn =
  doAssert runCps(tc.addPeer(host, First, srcTracker))
  doAssert started == @[(host, First)]
  started.setLen(0) # Initial conditions precede the observation.
  result = tc.peers[peerKey(host, First)]
  if connected:
    result.state = psActive
    tc.event(result, pekConnected)

proc reserve(tc: TorrentClient) =
  let p = tc.occupy(Relay, true)
  p.peerSupportsExtensions = true
  p.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  tc.utpMgr = UtpManager()  # Capability marker only.
  let now = epochTime()
  tc.hp.recordRelay(peerKey(Reserved, Exact), p.cachedAddr, now)
  tc.scheduleHolepunches(now)
  doAssert tc.rendezvousSlots.len == 1

proc launches(): string =
  var names: seq[string]
  for (ip, port) in started:
    let label = if ip == Shared and port == First: "first"
                elif ip == Shared and port == Other: "other"
                elif ip == Free and port == Other: "free"
                elif ip == Reserved and port == Exact: "target"
                elif ip == Reserved and port == Exact + 1: "sibling"
                else: peerKey(ip, port)
    names.add(label)
  started.setLen(0)
  names.sort()
  if names.len > 0: names.join("+") else: "-"

proc observe(root, line: string): string =
  let tokens = line.splitWhitespace()
  let tc = fixture(root, tokens[0] == "seed", parseInt(tokens[1]))
  var worker: CpsVoidFuture
  var answers: seq[string]
  check(lock(tc.mtx))
  try:
    for token in tokens[2..^1]:
      case token
      of "trying", "active", "closing":
        let p = tc.occupy(Shared, token != "trying")
        if token == "closing": p.closeStream()
      of "batch": discard tc.queuePeerIfNeeded(Shared, First, srcTracker)
      of "pair", "cache": tc.restore(token == "pair")
      of "next": discard tc.queuePeerIfNeeded(Shared, Other, srcTracker)
      of "mapped": discard tc.queuePeerIfNeeded("::ffff:" & Shared, Other, srcTracker)
      of "same": discard tc.queuePeerIfNeeded("::ffff:" & Shared, First, srcTracker)
      of "free": discard tc.queuePeerIfNeeded(Free, Other, srcTracker)
      of "reserve": tc.reserve()
      of "target": discard tc.queuePeerIfNeeded(Reserved, Exact, srcTracker)
      of "sibling": discard tc.queuePeerIfNeeded(Reserved, Exact + 1, srcTracker)
      of "expire": tc.refreshRendezvous(epochTime() + RendezvousSlotSec + 1)
      of "three", "four":
        tc.failedIps[Shared] = ((if token == "three": 3 else: 4), epochTime())
      of "forget": tc.forgetCachedPeer(Shared, Other)
      of "ban": tc.updatePeerPolicy(nil, @[Shared])
      of "drop":
        let p = tc.peers[peerKey(Shared, First)]
        p.closeStream()
        tc.event(p, pekDisconnected)
      of "fill":
        for i in 0 ..< MaxPendingPeers:
          discard tc.queuePeerIfNeeded(Shared, uint16(7000 + i), srcTracker)
      of "manual": discard tc.addManualPeer(peerKey(Free, Other))
      of "poll":
        unlock(tc.mtx)
        if worker == nil: worker = tc.connectLoop()
        else: tc.wakeDials()
        while getEventLoop().poll(): discard
        check(lock(tc.mtx))
        doAssert tc.dialWake != nil and not worker.finished
        answers.add(launches())
      else: raise newException(ValueError, token)
      doAssert tc.pendingPeers.len == tc.pendingPeerKeys.len and tc.pendingPeers.len <= MaxPendingPeers
  finally:
    unlock(tc.mtx)
    tc.stop()
    if worker != nil: check(worker)
    tc.utpMgr = nil
    tc.releaseNetwork()
    tc.releaseTransfers()
  answers.join("/")

discard getEventLoop()
let root = createTempDir("dial-queue-", "")
try:
  for line in stdin.lines: echo observe(root, line)
finally: removeDir(root)
