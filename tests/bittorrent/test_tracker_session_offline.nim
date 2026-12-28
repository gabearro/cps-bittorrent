## Deterministic tracker session regressions. Replace only transport, address
## discovery and monotonic time. No listener, DNS, ICE gather or actual sleep.
import std/[monotimes, times, strutils, tempfiles]
import cps/runtime
import cps/bittorrent/tracker
import cps/bittorrent/sha1 as fixtureHash

var instant = monotimes.getMonoTime()
proc getMonoTime(): MonoTime = instant
proc getLocalIpv6(): string = ""

var starts: seq[string]
var reply: CpsFuture[TrackerResponse]
const RecoveryRoute = "https://recovery.invalid/announce"
var recoveryEvents: seq[string]
proc announce(url: string, params: AnnounceParams): CpsFuture[TrackerResponse] =
  if url == RecoveryRoute:
    let event = if params.event == teNone: "update" else: $params.event
    recoveryEvents.add(event & "/" & $params.left)
    result = newCpsFuture[TrackerResponse]()
    if params.event in {teStarted, teNone}: reply = result
    else: result.complete(TrackerResponse(interval: 120))
    return
  doAssert params.event == teStarted
  doAssert reply == nil or reply.finished
  starts.add(url)
  reply = newCpsFuture[TrackerResponse]()
  reply

when defined(cpsWebTorrent):
  import std/json
  import cps/bittorrent/[websocket_tracker, peer_filter, network_route]
  var frames: seq[string]
  var reading: CpsFuture[string]
  proc open(socket: TrackerWebSocket, url: string, route: NetworkRoute,
            filter: PeerIpFilter, publicEndpointsOnly, allowPublicWs: bool): CpsVoidFuture =
    completedVoidFuture()
  proc sendText(socket: TrackerWebSocket, value: string): CpsVoidFuture =
    let msg = parseJson(value)
    frames.add(msg{"event"}.getStr("update") & "/" & $msg["left"].getInt())
    completedVoidFuture()
  proc receiveText(socket: TrackerWebSocket): CpsFuture[string] =
    doAssert reading == nil or reading.finished
    reading = newCpsFuture[string]()
    reading
  proc close(socket: TrackerWebSocket) =
    if reading != nil and not reading.finished: reading.cancel()

include cps/bittorrent/client

const
  A = "https://a.example.org/announce"
  B = "https://b.example.org/announce"
  C = "https://c.example.org/announce"

proc fixture(legacy: string, tiers: seq[seq[string]], private = false): TorrentClient =
  var info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4, isPrivate: private,
    files: @[FileEntry(path: "data", length: 4)])
  for b in fixtureHash.sha1("good"): info.pieces.add(char(b))
  info.infoHash[0] = 1
  info.infoHashV1 = info.infoHash
  result = newTorrentClient(TorrentMetainfo(info: info, announce: legacy, announceList: tiers),
    ClientConfig(maxPeers: 1, enableWebTorrent: true, enableTrackerExchange: true))
  result.state = csDownloading

proc checked(f: CpsVoidFuture) =
  runCps(f)
  f.read()

proc finish(client: TorrentClient, running: CpsVoidFuture) =
  client.stop()
  checked(running)
  checked(client.finishAnnouncements(true))
  client.releaseTransfers()

block tierSelection:
  for tiers in [newSeq[seq[string]](), @[@[B], @[C]], @[@[B], @[A]]]:
    let client = fixture(A, tiers)
    let selected = if tiers.len == 0: @[@[A]] else: tiers
    doAssert client.trackerTiers == selected
    doAssert client.texPublic == collectTrackerUrls(client.metainfo)
    doAssert client.replaceTrackers(@[@[C]])
    doAssert client.originalTrackerTiers == selected
    doAssert client.restoreTrackers() and client.trackerTiers == selected
    client.stop()
    client.releaseTransfers()

proc refuse(minimum = 0) =
  let pending = reply
  pending.complete(TrackerResponse(failureReason: "wait", minInterval: minimum))

block minimumExpiry:
  let client = fixture(C, @[@[A], @[B]], private = true)
  let running = client.trackerLoop()
  doAssert starts == @[A]
  let first = instant
  refuse(3600)
  doAssert starts == @[A, B]
  refuse()
  for elapsed in [0, 3599, 3600]:
    instant = first + initDuration(seconds = elapsed)
    let before = starts.len
    doAssert client.forceReannounce() and starts[^1] == B
    refuse()
    if elapsed < 3600: doAssert starts.len == before + 1 and starts[^1] == B
    else: doAssert starts.len == before + 2 and starts[^1] == A
  client.finish(running)

block availableBackup:
  starts.setLen(0)
  let client = fixture(A, @[@[A], @[B], @[C]], private = true)
  let running = client.trackerLoop()
  refuse(high(int))
  refuse()
  refuse()
  doAssert client.forceReannounce()
  refuse()
  doAssert starts == @[A, B, C, C, B]
  client.finish(running)

block concurrentCounts:
  let client = fixture(A, @[])
  client.noteAnnounce(A, teStarted, TrackerResponse(complete: 2, incomplete: 3), 10, 120)
  client.noteAnnounce(A, teNone, TrackerResponse(complete: 0, incomplete: -1), 131, 120)
  client.noteScrape(A, ScrapeInfo(complete: 5, incomplete: 6), "", 130, 132)
  doAssert client.trackerRuntime[A].seeders == 0 and client.trackerRuntime[A].leechers == 6
  client.noteAnnounce(A, teNone, TrackerResponse(failureReason: "wait"), 253, 120)
  client.noteScrape(A, ScrapeInfo(complete: 4, incomplete: 0), "", 252, 254)
  doAssert client.trackerRuntime[A].seeders == 4 and client.trackerRuntime[A].leechers == 0
  doAssert client.trackerRuntime[A].errorText == "wait"
  client.stop()
  client.releaseTransfers()

echo "PASS: tracker tier precedence, minimum expiry, available backups and overlapping counts"

proc finishDownload(client: TorrentClient) =
  checked(lock(client.mtx))
  try:
    if client.storageMgr != nil: client.storageMgr.writePiece(0, "good")
    client.pieceMgr.restoreVerifiedPiece(0)
    checked(client.onPieceVerified(0, ""))
  finally:
    unlock(client.mtx)

block recheckBeforeReply:
  for (intact, promote) in [(false, false), (true, false), (false, true), (true, true)]:
    let dir = createTempDir("cps-tracker-recheck-", "")
    defer: removeDir(dir)
    recoveryEvents.setLen(0)
    let client = fixture(RecoveryRoute, @[])
    client.storageMgr = newStorageManager(client.metainfo.info, dir)
    client.restoreVerifiedPieces(client.storageMgr.openAndVerify())
    let running = client.trackerLoop()
    client.finishDownload()
    if promote: checked(client.setFilePriority(0, "skip"))
    if not intact: removeFile(dir / "data")
    if promote: checked(client.setFilePriority(0, "normal"))
    else: checked(client.recheckAllPieces())
    doAssert client.pieceMgr.isComplete == intact
    reply.complete(TrackerResponse(interval: 120))
    if not intact:
      doAssert recoveryEvents == @["started/4"]
      client.finishDownload()
    doAssert recoveryEvents == @["started/4", "completed/0"]
    # A route already told of completion cannot spend the notice twice.
    client.applyRecheck(@[false])
    client.finishDownload()
    client.finish(running)
    doAssert recoveryEvents == @["started/4", "completed/0", "stopped/0"]

block recheckBeforeStop:
  recoveryEvents.setLen(0)
  let client = fixture(RecoveryRoute, @[])
  let running = client.trackerLoop()
  reply.complete(TrackerResponse(interval: 120))
  doAssert client.forceReannounce()
  client.finishDownload()
  client.applyRecheck(@[false])
  client.finish(running)
  doAssert recoveryEvents == @["started/4", "update/4", "stopped/4"]
echo "PASS: a failed recheck withdraws pending tracker completion until repair"

when defined(cpsWebTorrent):
  for (pending, lost) in [(true, false), (false, false), (true, true)]:
    frames.setLen(0)
    const web = "wss://tracker.invalid/announce"
    let client = fixture(web, @[])
    client.connectedPeerCount = 1
    doAssert client.webOfferCount() == 0
    let running = client.startAnnounces(@[web], "")
    let route = client.trackers.routes[srPrimary][web]
    let ack = %*{"action":"announce", "interval":60, "min interval":30,
                 "info_hash":binaryString(client.metainfo.info.infoHashV1)}
    doAssert client.forceReannounce()
    let started = reading
    started.complete($ack)
    instant = instant + initDuration(seconds = 30)
    route.wakeRoute()
    doAssert frames == @["started/4"]
    doAssert client.forceReannounce()
    doAssert frames == @["started/4", "update/4"]
    if not pending:
      let update = reading
      update.complete($ack)
    client.finishDownload()
    if lost: client.applyRecheck(@[false])
    client.finish(running)
    if lost:
      doAssert frames == @["started/4", "update/4", "stopped/4"]
    else:
      doAssert frames == @["started/4", "update/4", "completed/0", "stopped/0"]
  echo "PASS: WebTorrent coalesces in-flight refreshes and finishes once before stop"
