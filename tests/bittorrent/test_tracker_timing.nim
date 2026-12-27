## Tracker scheduling, concurrent updates and terminal events.
## All transport tests use literal loopback addresses with no discovery.
proc getLocalIpv6(): string = ""  # Skip even the public IPv6 route-selection probe.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/[importutils, tempfiles]
include v2_fixture

proc fixture(): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "data", length: 4)], pieces: repeat('x', 20))
  result = newTorrentClient(TorrentMetainfo(info: info), ClientConfig(listenPort: 6881))
  result.state = csDownloading

block intervals:
  let long = parseTrackerResponse("d8:intervali7200e12:min intervali120ee")
  doAssert long.announceDelaySeconds(20) == 7200
  let minimum = parseTrackerResponse("d8:intervali120e12:min intervali5400ee")
  doAssert minimum.announceDelaySeconds(20) == 5400
  let failure = parseTrackerResponse("d14:failure reason4:slow12:min intervali3600ee")
  doAssert failure.failureReason == "slow" and failure.announceDelaySeconds(20) == 3600
  doAssert TrackerResponse(interval: -10).announceDelaySeconds(120) == 120
  doAssert TrackerResponse(interval: high(int)).announceDelaySeconds(20) == high(int)

block publicSeedRefill:
  let tc = fixture()
  tc.state = csSeeding
  tc.config.maxPeers = 8
  let now = getMonoTime()
  doAssert seedRefillDelay(1800, 0) == 1800
  doAssert seedRefillDelay(1800, 120) == 300
  doAssert seedRefillDelay(1800, 600) == 600
  doAssert seedRefillDelay(640, 600) == 640
  tc.isPrivate = true
  doAssert not tc.takeSeedRefill(srPrimary, now, 1800)
  tc.isPrivate = false
  let peer = newPeerConn("127.0.0.1", 7111, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  peer.state = psActive
  peer.wasConnected = true
  peer.peerInterested = true
  tc.setPeer(peer.cachedAddr, peer)
  doAssert not tc.takeSeedRefill(srPrimary, now, 1800)
  peer.peerInterested = false
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 7112, srcLsd)
  doAssert not tc.takeSeedRefill(srPrimary, now, 1800)
  discard tc.popPendingPeer()
  doAssert tc.takeSeedRefill(srPrimary, now, 1800)
  doAssert not tc.takeSeedRefill(srPrimary, now + initDuration(seconds = 1799), 1800)
  doAssert tc.takeSeedRefill(srPrimary, now + initDuration(seconds = 1800), 1800)
  tc.releaseTransfers()
  echo "PASS: starved public seeds share a bounded tracker refresh after an explicit minimum"

block interleaving:
  let tc = fixture()
  let url = "test"
  tc.noteAnnounce(url, teStarted, TrackerResponse(complete: 2), 80, 600)
  tc.noteScrape(url, ScrapeInfo(complete: 5, downloaded: 11), "", 70, 90)
  let after = tc.trackerRuntime[url]
  doAssert after.status == "working" and after.seeders == 2 and after.completed == 11
  doAssert after.lastAnnounce == 80 and after.nextAnnounce == 680
  doAssert after.lastScrape == 90 and after.nextScrape == 210
  tc.noteAnnounce(url, teNone, TrackerResponse(failureReason: "refused"), 700, 40)
  tc.noteScrape(url, ScrapeInfo(complete: 1), "", 710, 720)
  doAssert tc.trackerRuntime[url].errorText == "refused"
  doAssert tc.trackerRuntime[url].status == "error"
  tc.noteScrape(url, ScrapeInfo(), "no scrape", 840, 841)
  tc.noteAnnounce(url, teNone, TrackerResponse(complete: 3), 850, 3600)
  let final = tc.trackerRuntime[url]
  doAssert final.status == "working" and final.errorText == ""
  doAssert final.scrapeError == "no scrape" and final.lastScrape == 720
  doAssert final.nextScrape == 961 and final.nextAnnounce == 4450

block missingCounts:
  let tc = fixture()
  let url = "test"
  let unknown = parseTrackerResponse("d8:intervali120ee")
  doAssert unknown.complete == -1 and unknown.incomplete == -1
  tc.noteAnnounce(url, teStarted, unknown, 10, 120)
  let initial = tc.trackerRuntime[url]
  doAssert initial.seeders == -1 and initial.leechers == -1 and initial.completed == -1
  let partial = parseScrapeResponse("d5:filesd20:" & newString(20) &
    "d8:completei0e10:incompletei7eeee", default(array[20, byte]))
  doAssert partial.complete == 0 and partial.incomplete == 7 and partial.downloaded == -1
  tc.noteScrape(url, partial, "", 9, 12)
  tc.noteAnnounce(url, teNone, unknown, 130, 120)
  let known = tc.trackerRuntime[url]
  doAssert known.seeders == 0 and known.leechers == 7 and known.completed == -1

echo "PASS: tracker intervals and interleaved announce/scrape updates"

type
  MockTracker = ref object
    listener: TcpListener
    url, response: string
    requests: seq[string]
    gate, waiting: CpsVoidFuture
    blockFrom: int

proc mockTracker(interval, minimum: int, blocked = false): MockTracker =
  result = MockTracker(listener: tcpListen("127.0.0.1", 0))
  result.url = "http://127.0.0.1:" & $result.listener.localPort & "/announce"
  result.response = "d8:intervali" & $interval & "e12:min intervali" & $minimum & "e5:peers0:e"
  if blocked:
    result.gate = newCpsVoidFuture()
    result.waiting = newCpsVoidFuture()
    result.blockFrom = 1

proc hybridReply(tc: TorrentClient, request: string, refusePrimary: bool): string =
  let first = tc.swarmHash(srPrimary)
  let second = tc.swarmHash(srAlternate)
  let primary = "info_hash=" & TorrentInfo(infoHash: first).infoHashUrlEncoded in request
  let alternate = "info_hash=" & TorrentInfo(infoHash: second).infoHashUrlEncoded in request
  doAssert primary != alternate
  let reply = bDict()
  if request.startsWith("GET /scrape?"):
    let hash = if primary: first else: second
    let stats = bDict()
    stats["downloaded"] = bInt(if primary: 4 else: 7)
    reply["files"] = bDict()
    reply["files"][nodeIdToStr(hash)] = stats
  elif primary and refusePrimary:
    doAssert "&event=started" in request
    reply["failure reason"] = bStr("unregistered")
  else:
    let label = if primary: "legacy" else: "other"
    if "&event=started" in request:
      doAssert "&trackerid=" notin request
    elif "&event=stopped" in request and "&left=0" in request:
      doAssert "&trackerid=" & label & "-done%2B%26" in request
    else:
      doAssert "&trackerid=" & label & "%2B%26" in request
    let suffix = if "&event=completed" in request: "-done+&" else: "+&"
    reply["tracker id"] = bStr(label & suffix)
    reply["interval"] = bInt(if primary: 120 else: 3600)
    reply["complete"] = bInt(if primary: 0 else: 2)
    reply["peers"] = bStr(if primary: "" else: parseHexStr("cb0071081ae1"))
  encode(reply)

proc serve(tr: MockTracker, count: int, hybrid: TorrentClient = nil,
           refusePrimary: bool = false): CpsVoidFuture {.cps.} =
  while tr.requests.len < count:
    let conn = await tr.listener.accept()
    let stream = conn.AsyncStream
    let reader = newBufferedReader(stream, 4096)
    let request = await reader.readLine("\r\n")
    tr.requests.add(request)
    while true:
      let header = await reader.readLine("\r\n")
      if header.len == 0: break
    if tr.gate != nil and tr.requests.len >= tr.blockFrom:
      if not tr.waiting.finished: tr.waiting.complete()
      await tr.gate
    let response = if hybrid == nil: tr.response else: hybrid.hybridReply(request, refusePrimary)
    await stream.write("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " &
      $response.len & "\r\n\r\n" & response)
    stream.close()
  tr.listener.close()

proc snapshot(tc: TorrentClient, url: string): TrackerRuntime =
  withSpinLock(tc.trackerLock):
    result = tc.trackerRuntime.getOrDefault(url, pendingTracker(url))

proc atRoute(tc: TorrentClient, url: string, swarm: SwarmRoute): TrackerRuntime =
  withSpinLock(tc.trackerLock):
    result = tc.trackerSwarms[swarm].getOrDefault(url)

proc hybridLifecycle(refusePrimary: bool, stopOnCompletion: bool = false): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  tc.metainfo.info.infoHashV2[0] = 7
  tc.config.enableTrackerScrape = true
  let tr = mockTracker(120, 60)
  tc.metainfo.announce = tr.url
  let count = if refusePrimary: 1 else: 2
  let serving = tr.serve(4 + 2 * count, tc, refusePrimary)
  let workers = tc.startAnnounces(@[tr.url], "")
  let scrapes = tc.trackerScrapeLoop()
  var responses = 0
  while responses < count:
    let event = await tc.events.recv()
    doAssert event.kind != cekError
    if event.kind == cekTrackerResponse: inc responses
  while tc.atRoute(tr.url, srPrimary).lastScrape == 0 or
      tc.atRoute(tr.url, srAlternate).lastScrape == 0 or
      tc.atRoute(tr.url, srPrimary).lastAnnounce == 0: await cpsSleep(5)
  let first = tc.atRoute(tr.url, srPrimary)
  let other = tc.atRoute(tr.url, srAlternate)
  doAssert first.completed == 4 and other.completed == 7
  doAssert first.announced != refusePrimary and other.announced
  if not refusePrimary: doAssert first.nextAnnounce - first.lastAnnounce == 120
  doAssert other.nextAnnounce - other.lastAnnounce == 3600
  let summary = tc.snapshot(tr.url)
  doAssert summary.status == "working" and summary.seeders == 2 and summary.completed == 7
  doAssert tc.trackerRuntime.len == 1 and tc.pendingPeers.len == 1
  doAssert tc.pendingPeers[0].swarm == srAlternate and tc.pendingPeers[0].source == srcTracker
  tc.pieceMgr.restoreVerifiedPiece(0)
  tc.trackerCompleted.complete()
  while not stopOnCompletion and responses < 2 * count:
    let event = await tc.events.recv()
    doAssert event.kind != cekError
    if event.kind == cekTrackerResponse: inc responses
  tc.stop()
  await workers
  await scrapes
  await tc.finishAnnouncements(true)
  await serving
  for swarm in SwarmRoute:
    let key = "info_hash=" & TorrentInfo(infoHash: tc.swarmHash(swarm)).infoHashUrlEncoded
    var events: seq[string]
    for request in tr.requests:
      if key in request and request.startsWith("GET /announce?"):
        events.add(request.split("&event=")[1].split({'&', ' '})[0])
    if swarm == srPrimary and refusePrimary: doAssert events == @["started"]
    else: doAssert events == @["started", "completed", "stopped"]

proc lateHybrid(): CpsVoidFuture {.cps.} =
  # A BTMH-only magnet learns its BTIH when the info dictionary arrives.
  # No payload is touched while the remaining piece layers are outstanding.
  let meta = parseTorrent(encode(v2Fixture(true)))
  let uri = "magnet:?xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex
  let tc = newMagnetClient(parseMagnet(uri), ClientConfig(metadataOnly: true, listenPort: 6881))
  tc.state = csDownloading
  let oracle = fixture()
  oracle.metainfo.info = meta.info
  oracle.metainfo.info.infoHash = meta.info.infoHashV2.truncated
  let tr = mockTracker(120, 60)
  let serving = tr.serve(4, oracle)
  let workers = tc.startAnnounces(@[tr.url], "")
  while not tc.atRoute(tr.url, srPrimary).announced: await cpsSleep(5)
  doAssert tr.requests.len == 1 and not tc.hasAlternate
  await lock(tc.mtx)
  try:
    await tc.receiveMetainfo(meta.rawInfoDict, epochTime())
  finally:
    unlock(tc.mtx)
  while not tc.atRoute(tr.url, srAlternate).announced: await cpsSleep(5)
  doAssert tc.layerExchange != nil and tc.storageMgr == nil
  doAssert tc.swarmHash(srPrimary) == meta.info.infoHashV2.truncated
  doAssert tc.swarmHash(srAlternate) == meta.info.infoHashV1
  tc.stop()
  await workers
  await tc.finishAnnouncements(true)
  await serving
  doAssert tr.requests.len == 4
  doAssert "event=started" in tr.requests[0] and "event=started" in tr.requests[1]
  doAssert "event=stopped" in tr.requests[2] and "event=stopped" in tr.requests[3]
  tc.releaseTransfers()

proc nextResponse(tc: TorrentClient): CpsVoidFuture {.cps.} =
  while true:
    let sample = await tc.events.recv()
    if sample.kind == cekTrackerResponse:
      doAssert sample.seeders == -1 and sample.leechers == -1
      return
    doAssert sample.kind != cekError

proc checkLifecycle(tr: MockTracker) =
  for request in tr.requests:
    doAssert "&port=6881&" in request  # Loopback uses the bound listener throughout.
  doAssert "&event=started" in tr.requests[0] and "&left=4" in tr.requests[0]
  doAssert "&event=completed" in tr.requests[^2] and "&left=0" in tr.requests[^2]
  doAssert "&event=stopped" in tr.requests[^1]

proc concurrent(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.natMgr = NatManager()
  tc.config.sharedNatMgr = tc.natMgr
  let slow = mockTracker(1, 1, true)
  let fast = mockTracker(1800, 3600, true)
  fast.blockFrom = 2
  let servingSlow = slow.serve(4)
  let servingFast = fast.serve(3)
  let workers = tc.startAnnounces(@[slow.url, fast.url], "")
  # The first tracker cannot reply until the second has already succeeded.
  await tc.nextResponse()
  doAssert fast.requests.len == 1
  let working = tc.snapshot(fast.url)
  doAssert working.status == "working"
  doAssert working.nextAnnounce - working.lastAnnounce == 3600.0
  await slow.waiting
  # A late mapping must not shorten either tracker's requested interval.
  tc.natMgr.mappings.add(NatMapping(proto: mpTcp, internalPort: 6881, externalPort: 16881,
    natProto: npNatPmp, createdAt: epochTime(), lifetime: 7200))
  slow.gate.complete()
  await tc.nextResponse()
  await tc.nextResponse()
  doAssert slow.requests.len == 2 and "&event=" notin slow.requests[1]
  doAssert fast.requests.len == 1
  await lock(tc.mtx)
  tc.pieceMgr.pieces[0].state = psVerified
  tc.pieceMgr.verifiedCount = 1
  await tc.onPieceVerified(0, "")
  unlock(tc.mtx)
  await fast.waiting
  let updating = tc.snapshot(fast.url)
  doAssert updating.status == "updating" and updating.nextAnnounce == 0
  doAssert updating.lastAnnounce == working.lastAnnounce and updating.completed == -1
  fast.gate.complete()
  await tc.nextResponse()
  await tc.nextResponse()
  tc.stop()
  await workers
  await tc.finishAnnouncements(true)
  await servingSlow
  await servingFast
  checkLifecycle(slow)
  checkLifecycle(fast)

proc pendingDiscovery(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.natMgr = NatManager()
  let probe = newCpsVoidFuture()
  tc.natDiscovery = tc.mapPorts(probe)
  doAssert not tc.natDiscovery.finished
  let tr = mockTracker(120, 60)
  let serving = tr.serve(2)
  let workers = tc.startAnnounces(@[tr.url], "")
  await tc.nextResponse()
  doAssert not probe.finished
  tc.stop()
  await workers
  let closing = tc.finishAnnouncements(true)
  await serving
  probe.complete()
  await closing
  doAssert tc.natDiscovery == nil and tc.natMgr.mappings.len == 0
  when declared(isShuttingDown): doAssert tc.natMgr.isShuttingDown

# Override only the gateway port, so the real mapping and shutdown paths
# exchange NAT-PMP datagrams with an ephemeral loopback socket. Runtimes
# without a configurable port cannot safely run this fixture.
privateAccess(NatManager)
when compiles(NatManager(gatewayPort: 1)):
  proc gateway(server: UdpSocket, bound: uint16): CpsVoidFuture {.cps.} =
    var removed = 0
    for i in 0 .. 3:
      let req = await server.recvFrom()
      doAssert req.data.len == 12 and req.data[0] == '\0'
      let op = ord(req.data[1])
      doAssert op in [1, 2]
      let internal = if op == 2: bound else: 6882'u16
      doAssert req.data.readUint16BE(4) == internal
      let port = req.data.readUint16BE(6)
      let lifetime = req.data.readUint32BE(8)
      if i < 2:
        doAssert lifetime > 0
        if i == 0: doAssert op == 2 and port == bound
        else: doAssert op == 1 and port == 16881
      else:
        doAssert lifetime == 0 and port == 0
        removed = removed or op
      var reply = "\0" & char(128 + op) & "\0\0\0\0\0\1"
      reply.writeUint16BE(internal)
      reply.writeUint16BE(if lifetime == 0: 0'u16 else: 16881'u16)
      reply.writeUint32BE(lifetime)
      await server.sendToAddr(reply, req.address, req.port)
    doAssert removed == 3

  proc standaloneMappings(): CpsVoidFuture {.cps.} =
    let server = newUdpSocket(AF_INET)
    server.bindAddr("127.0.0.1", 0)
    let tc = fixture()
    tc.listener = tcpListen("127.0.0.1", 0)
    tc.config.listenPort = tc.listener.localPort.uint16
    tc.utpMgr = UtpManager(port: 6882)
    tc.natMgr = newNatManager("127.0.0.1")
    tc.natMgr.gatewayPort = server.localPort
    tc.natMgr.protocol = npNatPmp
    let serving = gateway(server, tc.config.listenPort)
    let params = tc.trackerParams()
    let probe = newCpsVoidFuture()
    tc.natDiscovery = tc.mapPorts(probe)
    doAssert params.resolvePort("203.0.113.1") == tc.config.listenPort
    probe.complete()
    await tc.natDiscovery
    doAssert params.resolvePort("203.0.113.1") == 16881
    doAssert params.resolvePort("2001:db8::1") == tc.config.listenPort
    tc.stop()
    await tc.finishAnnouncements(false)
    await serving
    doAssert tc.natMgr.mappings.len == 0
    tc.listener.close()
    server.close()
    echo "PASS: standalone UDP follows the TCP grant and shutdown releases both mappings"

proc seedAtStart(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.pieceMgr.verifiedCount = 1
  tc.pieceMgr.downloaded = 4 # Already on disk before startup.
  tc.state = csSeeding
  let tr = mockTracker(3600, 1800)
  let serving = tr.serve(2)
  let workers = tc.startAnnounces(@[tr.url], "")
  await tc.nextResponse()
  tc.stop()
  await workers
  await tc.finishAnnouncements(true)
  await serving
  doAssert "&event=started" in tr.requests[0] and "&left=0" in tr.requests[0]
  doAssert "&event=stopped" in tr.requests[1]
  doAssert "&downloaded=0&left=0" in tr.requests[0]
  doAssert "&downloaded=0&left=0" in tr.requests[1]

proc immediateStop(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  let tr = mockTracker(60, 30)
  tr.response = "d8:intervali60e5:peers0:10:tracker id6:done+&e"
  let serving = tr.serve(2)
  tc.noteAnnounce(tr.url, teStarted, TrackerResponse(), 10, 60)
  tc.trackerCompleted = completedVoidFuture()
  tc.pieceMgr.verifiedCount = 1
  tc.stop()
  await tc.finishAnnouncements(true)
  await serving
  doAssert "&event=completed" in tr.requests[0] and "&left=0" in tr.requests[0]
  doAssert "&event=stopped" in tr.requests[1] and "&trackerid=done%2B%26" in tr.requests[1]

proc stopHybridSession(shutdown = false): CpsVoidFuture {.cps.} =
  # Exercise the actual session teardown with completion workers queued on
  # the transfer mutex. The mock never returns any peer addresses.
  let root = createTempDir("cps-hybrid-stop-", "")
  let listener = tcpListen("127.0.0.1", 0)
  let tr = mockTracker(600, 60)
  let tc = newTorrentClient(parseTorrent(encode(v2Fixture(true))),
    ClientConfig(downloadDir: root, sharedListener: listener, maxPeers: 1,
      sharedNatMgr: NatManager(protocol: npNone)))
  tc.metainfo.announce = tr.url
  tc.metainfo.announceList = @[]
  let serving = tr.serve(6)
  let running = tc.start()
  try:
    while not tc.atRoute(tr.url, srPrimary).announced or
        not tc.atRoute(tr.url, srAlternate).announced: await cpsSleep(5)
    await lock(tc.mtx)
    try:
      for i in 0 ..< tc.pieceMgr.pieces.len: tc.pieceMgr.restoreVerifiedPiece(i)
      await tc.onPieceVerified(0, "")
      doAssert tc.state == csSeeding
      if shutdown: tc.stopForShutdown()
      else: tc.stop()
    finally:
      unlock(tc.mtx)
    await running
    await serving
    doAssert tc.state == csStopped
    for route in SwarmRoute:
      let key = "info_hash=" & TorrentInfo(infoHash: tc.swarmHash(route)).infoHashUrlEncoded
      var received: seq[string]
      for request in tr.requests:
        if key in request: received.add(request.split("&event=")[1].split({'&', ' '})[0])
      doAssert received == @["started", "completed", "stopped"]
  finally:
    tc.stop()
    listener.close()
    tr.listener.close()
    removeDir(root)

proc checked(test: CpsVoidFuture) =
  let timed = withTimeout(test, 5000)
  runCps(timed)
  timed.read()

block anchoredProgress:
  # Splitting a second of steady traffic a millisecond before a heartbeat
  # must give the same smoothed rate as one full interval.
  var regular, split: TransferRate
  regular.sample(1_000_000, 1, progressWeight(1))
  split.sample(999_000, 0.999, progressWeight(0.999))
  split.sample(1_000_000, 0.001, progressWeight(0.001))
  doAssert abs(split.smoothed - regular.smoothed) < 0.0001
  var short: TransferRate
  short.sample(16_384, 0.001, progressWeight(0.001))
  doAssert abs(short.smoothed - 8192.0) < 3.0
  let start = getMonoTime()
  var beat = start + ProgressTick
  doAssert nextProgressDelay(beat, start) == 500
  let first = takeProgressBeat(beat, start + initDuration(milliseconds = 516))
  doAssert first == start + ProgressTick
  doAssert nextProgressDelay(beat, start + initDuration(milliseconds = 528)) == 472
  # A peer change at 1.0 s used to move the 1.5 s heartbeat to 2.0 s.
  doAssert takeProgressBeat(beat, start + initDuration(seconds = 1)).ticks == 0
  doAssert beat == first + ProgressInterval
  doAssert nextProgressDelay(beat, beat - initDuration(nanoseconds = 1)) == 1
  doAssert takeProgressBeat(beat, first + ProgressInterval) == first + ProgressInterval
  let late = first + initDuration(milliseconds = 2354)
  doAssert takeProgressBeat(beat, late) == first + initDuration(seconds = 2)
  doAssert beat == late + MinProgressInterval
  let stalled = late + initDuration(seconds = 9)
  doAssert nextProgressDelay(beat, stalled) == 0
  doAssert takeProgressBeat(beat, stalled) == late + MinProgressInterval
  doAssert takeProgressBeat(beat, stalled).ticks == 0
  doAssert nextProgressDelay(beat, stalled) == 450

proc busyProgress(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.state = csSeeding
  let cancelled = tc.captureProgress(getMonoTime() + ProgressTick)
  cancelled.cancel()
  doAssert cancelled.isCancelled
  await lock(tc.mtx)
  tc.havesPending = true
  let progress = tc.progressLoop()
  try:
    let first = await withTimeout(tc.events.recv(), 1800)
    doAssert first.kind == cekProgress and first.progressDueAt.ticks != 0
    doAssert first.progressSampledAt >= first.progressDueAt
    doAssert tc.havesPending
    tc.connectedPeerCount = 1
    let changed = await withTimeout(tc.events.recv(), 1800)
    doAssert changed.kind == cekProgress and changed.peerCount == 1
    # A worker delayed across the half-second tick may deliver the change
    # on the very next heartbeat instead.
    var beat = changed
    if changed.progressDueAt.ticks == 0:
      beat = await withTimeout(tc.events.recv(), 1800)
    doAssert beat.kind == cekProgress and beat.peerCount == 1
    doAssert beat.progressDueAt == max(first.progressDueAt + ProgressInterval,
                                      first.progressSampledAt + MinProgressInterval)
    doAssert tc.havesPending
  finally:
    unlock(tc.mtx)
  discard await withTimeout(tc.events.recv(), 1800)
  doAssert not tc.havesPending
  doAssert cancelled.isCancelled
  tc.stop()
  await progress
  echo "PASS: seeding progress keeps independent deadlines across peer and mutex changes"

proc magnetAtStart(): CpsVoidFuture {.cps.} =
  let tr = mockTracker(120, 120)
  let tc = newMagnetClient(default(array[20, byte]), @[tr.url])
  tc.state = csDownloading
  let serving = tr.serve(2)
  let workers = tc.startAnnounces(@[tr.url], "")
  await tc.nextResponse()
  let started = getMonoTime()
  let progress = tc.progressLoop()
  let sample = await withTimeout(tc.events.recv(), 2000)
  doAssert sample.kind == cekProgress and sample.totalPieces == 0
  doAssert sample.progressSampledAt > started and sample.progressSampledAt <= getMonoTime()
  doAssert sample.completedPieces == 0 and sample.payloadUploadRate == 0
  # An idle transfer still produces a fresh reading with its own capture time.
  let next = await withTimeout(tc.events.recv(), 2500)
  doAssert next.kind == cekProgress
  doAssert sample.progressDueAt > started
  doAssert next.progressDueAt == max(sample.progressDueAt + ProgressInterval,
                                    sample.progressSampledAt + MinProgressInterval)
  doAssert next.progressSampledAt >= next.progressDueAt
  tc.stop()
  await progress
  await workers
  await tc.finishAnnouncements(true)
  await serving
  doAssert "&event=started" in tr.requests[0] and "&left=1" in tr.requests[0]
  doAssert "&event=stopped" in tr.requests[1] and "&left=1" in tr.requests[1]

proc refusal(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  let tr = mockTracker(120, 60)
  tr.response = "d14:failure reason7:refused12:min intervali3600ee"
  let serving = tr.serve(1)
  let workers = tc.startAnnounces(@[tr.url], "")
  let failure = await tc.events.recv()
  doAssert failure.kind == cekError and failure.retrying
  tc.stop()
  await workers
  await serving
  let runtime = tc.trackerRuntime[tr.url]
  doAssert not runtime.announced and runtime.errorText == "refused"
  doAssert runtime.nextAnnounce - runtime.lastAnnounce == 3600.0
  await tc.finishAnnouncements(true)

proc mergedIntervals(): CpsVoidFuture {.cps.} =
  let first = mockTracker(300, 2400)
  let second = mockTracker(1800, 60)
  let servingFirst = first.serve(1)
  let servingSecond = second.serve(1)
  let response = await announceToAllMerge(@[first.url, second.url], AnnounceParams())
  doAssert response.interval == 1800 and response.minInterval == 2400
  doAssert response.complete == -1 and response.incomplete == -1
  await servingFirst
  await servingSecond

proc malformedAnnounce(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  let tr = mockTracker(120, 60)
  tr.response = "4:oops"
  let serving = tr.serve(1)
  let workers = tc.startAnnounces(@[tr.url], "")
  let error = await tc.events.recv()
  doAssert error.kind == cekError and error.retrying
  let failed = tc.snapshot(tr.url)
  doAssert "not a dictionary" in failed.errorText and failed.seeders == -1
  doAssert failed.nextAnnounce - failed.lastAnnounce == ReannounceIntervalMs.float / 1000
  tc.stop()
  await workers
  await serving

proc mockScrape(): MockTracker =
  result = mockTracker(120, 120, true)
  result.response = "d5:filesd20:" & newString(20) &
    "d8:completei9e10:downloadedi13e10:incompletei2eeee"

proc independentScrapes(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  let slow = mockScrape()
  let fast = mockScrape()
  fast.blockFrom = 2
  tc.metainfo.announce = slow.url
  tc.metainfo.announceList = @[@[slow.url, fast.url]]
  doAssert tc.trackerScrapeLoop().finished  # disabled
  tc.config.enableTrackerScrape = true
  let servingSlow = slow.serve(1)
  let servingFast = fast.serve(2)
  # Accelerate the private worker timer. Fast must scrape twice even while
  # the first URL is still waiting for its initial HTTP response.
  let workers = tc.trackerScrapeLoop(1)
  await slow.waiting
  tc.noteAnnounce(slow.url, teStarted, TrackerResponse(complete: 3, incomplete: 4),
                  epochTime(), 3600)
  await fast.waiting
  doAssert fast.requests.len == 2 and slow.requests.len == 1
  let updating = tc.snapshot(fast.url)
  doAssert updating.completed == 13 and updating.nextScrape == 0
  doAssert epochTime() - updating.lastScrape >= 0.95
  doAssert tc.snapshot(slow.url).nextScrape == 0
  fast.response = "d14:failure reason7:refusede"
  fast.gate.complete()
  slow.gate.complete()
  await servingSlow
  await servingFast
  while tc.snapshot(fast.url).scrapeError.len == 0 or tc.snapshot(slow.url).lastScrape == 0:
    await cpsSleep(5)
  tc.stop()
  await workers
  let failed = tc.snapshot(fast.url)
  doAssert "refused" in failed.scrapeError and failed.completed == 13
  doAssert failed.lastScrape == updating.lastScrape and failed.nextScrape > failed.lastScrape + 1
  let merged = tc.snapshot(slow.url)
  doAssert merged.status == "working" and merged.completed == 13
  doAssert merged.seeders == 3 and merged.leechers == 4
  doAssert merged.nextScrape - merged.lastScrape == 1

proc boundedScrapes(): CpsVoidFuture {.cps.} =
  let tc = fixture()
  tc.config.enableTrackerScrape = true
  var trackers: seq[MockTracker] = @[]
  var serving: seq[CpsVoidFuture] = @[]
  var waiting: seq[CpsVoidFuture] = @[]
  for i in 0..MaxScrapeRequests:
    let tr = mockScrape()
    trackers.add(tr)
    serving.add(tr.serve(1))
    if i < MaxScrapeRequests: waiting.add(tr.waiting)
    tc.metainfo.announceList.add(@[tr.url])
  tc.metainfo.announce = trackers[0].url  # duplicate must not consume a slot
  let workers = tc.trackerScrapeLoop()
  await waitAll(waiting)
  let queued = trackers[^1]
  doAssert not queued.waiting.finished and tc.snapshot(queued.url).nextScrape == 0
  trackers[0].gate.complete()
  await queued.waiting
  for i in 1..MaxScrapeRequests: trackers[i].gate.complete()
  await waitAll(serving)
  while tc.snapshot(queued.url).lastScrape == 0: await cpsSleep(5)
  let done = tc.snapshot(queued.url)
  doAssert done.nextScrape - done.lastScrape == 120
  tc.stop()
  await workers

proc shutdownCheckpoint(helperFailure = false, finishing = false): CpsVoidFuture {.cps.} =
  # Hold a stopped response on loopback. A real fast shutdown must still
  # wait for the announce and both durable snapshots before reporting done.
  let root = createTempDir("cps-fast-quit-", "")
  let listener = tcpListen("127.0.0.1", 0)
  let tr = mockTracker(600, 60, blocked = true)
  tr.blockFrom = 2
  var info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    infoHash: sha1mod.sha1("shutdown-fixture"), files: @[FileEntry(path: "data", length: 4)])
  for b in sha1mod.sha1("good"): info.pieces.add(char(b))
  createDir(root / "demo")
  writeFile(root / "demo" / "data", if finishing: "wait" else: "good")
  let config = ClientConfig(downloadDir: root, resumeDir: root / "resume",
    peerCacheDir: root / "history", enableDiskPipeline: true,
    sharedListener: listener, sharedNatMgr: NatManager(protocol: npNone))
  if helperFailure: writeFile(config.peerCacheDir, "occupied")
  let tc = newTorrentClient(TorrentMetainfo(info: info, announce: tr.url), config)
  let serving = tr.serve(2)
  let running = tc.start()
  try:
    await tc.nextResponse()
    await lock(tc.mtx)
    try:
      doAssert tc.initialCheckComplete
      if finishing:
        # Stop after a real write but before the disk worker can publish
        # the verified piece. The final announce must include its bytes.
        doAssert tc.state == csDownloading and "&left=4" in tr.requests[0]
        discard tc.pieceMgr.receiveBlock(0, 0, "good")
        tc.peerBlockBytes = 4
        discard tc.queueDiskPiece(0, "127.0.0.1:5001")
        tc.disk.issueHashes()
        await waitAll([tc.disk.jobs[0].hash])
        await tc.diskTurn()
        await waitAll([tc.disk.writing])
        doAssert tc.pieceMgr.verifiedCount == 0
      else:
        doAssert tc.state == csSeeding
      # An inert history record, never scheduled for a dial.
      let hint = PeerHint(address: ("203.0.113.1", 6881'u16), seen: getTime().toUnix, confirmed: 1)
      tc.peerHints[hint.address] = hint
      tc.historyDirty = true
      tc.stopForShutdown()
      tc.stopForShutdown()
    finally:
      unlock(tc.mtx)
    await tr.waiting
    doAssert not running.finished and tc.state == csStopping
    doAssert "&event=stopped" in tr.requests[1] and "&left=0" in tr.requests[1]
    if finishing:
      doAssert "&downloaded=4" in tr.requests[1] and tc.pieceMgr.verifiedCount == 1
    if helperFailure: tr.response = "malformed"
    tr.gate.complete()
    await running
    await serving
    doAssert tc.state == csStopped and tc.storageMgr.resumeStats().checkpointSaved
    if helperFailure:
      doAssert readFile(config.peerCacheDir) == "occupied"
    else:
      let history = readPeerHistory(config.peerCacheDir, info.peerCacheKey())
      doAssert history.found and history.peers.len == 1
    doAssert readFile(root / "demo" / "data") == "good"
  finally:
    if not tr.gate.finished: tr.gate.complete()
    tc.stopForShutdown()
    await waitAll(running)
    listener.close()
    tr.listener.close()
    removeDir(root)

proc stalledTracker(stopping, scraping: bool, shutdown = false,
                    escalate = false): CpsVoidFuture {.cps.} =
  # Hold the HTTP reply indefinitely. Cancellation must interrupt the
  # underlying read and close the socket, including during final shutdown.
  let tr = mockTracker(120, 120)
  let tc = fixture()
  var task: CpsVoidFuture
  let started = getMonoTime()
  if stopping:
    tc.noteAnnounce(tr.url, teStarted, TrackerResponse(), 10, 60)
    if shutdown and not escalate: tc.stopForShutdown()
    else: tc.stop()
    task = tc.finishAnnouncements(true)
  elif scraping:
    tc.metainfo.announce = tr.url
    tc.config.enableTrackerScrape = true
    task = tc.trackerScrapeLoop()
  else:
    task = tc.startAnnounces(@[tr.url], "")
  let socket = await tr.listener.accept()
  let stream = socket.AsyncStream
  try:
    let reader = newBufferedReader(stream, 4096)
    let request = await reader.readLine("\r\n")
    if scraping:
      doAssert request.startsWith("GET /scrape?")
    elif stopping:
      doAssert "&event=stopped" in request
    else:
      doAssert "&event=started" in request
    while true:
      let header = await reader.readLine("\r\n")
      if header.len == 0: break
    if not stopping: tc.stop()
    if escalate:
      # Already past the quit budget. Escalating a pause must wake the
      # active request immediately, not start a fresh grace period.
      await cpsSleep(800)
      doAssert not task.finished
      tc.stopForShutdown()
    await withTimeout(task, 2200)
    if stopping:
      let elapsed = (getMonoTime() - started).inMilliseconds
      echo "silent tracker shutdown=", shutdown, " escalate=", escalate, " ms=", elapsed
      if shutdown: doAssert elapsed in 400'i64..<1150'i64
      else: doAssert elapsed >= 1200
    let eof = await withTimeout(stream.read(1), 700)
    doAssert eof.len == 0
  finally:
    stream.close()
    tr.listener.close()

when defined(testTrackerMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  checked(concurrent())
  checked(pendingDiscovery())
  when declared(standaloneMappings): checked(standaloneMappings())
  checked(seedAtStart())
  checked(immediateStop())
  checked(busyProgress())
  checked(magnetAtStart())
  checked(refusal())
  checked(malformedAnnounce())
  checked(mergedIntervals())
  checked(independentScrapes())
  checked(boundedScrapes())
  checked(hybridLifecycle(false))
  checked(hybridLifecycle(true))
  checked(hybridLifecycle(false, stopOnCompletion = true))
  checked(stopHybridSession())
  checked(stopHybridSession(shutdown = true))
  checked(shutdownCheckpoint())
  checked(shutdownCheckpoint(finishing = true))
  checked(shutdownCheckpoint(helperFailure = true))
  echo "PASS: quit drains committed writes, preserves resume and survives an optional history failure"
  checked(lateHybrid())
  echo "PASS: independent primary/alternate tracker clocks, IDs, peer routes, completion and stop"
  echo "PASS: bounded independent scrape timers, stale deadlines and unknown counts"
  checked(stalledTracker(false, false))
  checked(stalledTracker(false, true))
  checked(stalledTracker(true, false))
  checked(stalledTracker(true, false, shutdown = true))
  checked(stalledTracker(true, false, shutdown = true, escalate = true))
  echo "PASS: bounded stopped announce and mid-pause quit wake-up close the tracker socket"
  echo "PASS: independent tracker schedules, completion, startup seeds, magnets and stop"
finally:
  when defined(testTrackerMt): shutdownMtRuntime(loop)
