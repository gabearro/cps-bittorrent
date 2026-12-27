## Exercise edits, force, privacy and shutdown using only loopback trackers.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import cps/io/buffered

type TestTracker = ref object
  listener: TcpListener
  url: string
  requests: seq[string]
  minimum: int
  refuse: bool
  gateAt: int
  gate: CpsVoidFuture

proc localTracker(): TestTracker =
  result = TestTracker(listener: tcpListen("127.0.0.1", 0))
  result.url = "http://127.0.0.1:" & $result.listener.localPort & "/announce"

proc answer(tr: TestTracker, count: int): CpsVoidFuture {.cps.} =
  while tr.requests.len < count:
    let socket = await tr.listener.accept()
    let stream = socket.AsyncStream
    let reader = newBufferedReader(stream, 4096)
    let line = await reader.readLine("\r\n")
    tr.requests.add(line)
    while true:
      let header = await reader.readLine("\r\n")
      if header.len == 0: break
    if tr.requests.len == tr.gateAt: await tr.gate
    let label = if "info_hash=%07" in line: "alt" else: "one"
    let response = if tr.refuse: "d14:failure reason7:refusede"
                   else: "d8:intervali3600e12:min intervali" & $tr.minimum &
                     "e5:peers0:10:tracker id3:" & label & "e"
    await stream.write("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " &
      $response.len & "\r\n\r\n" & response)
    stream.close()
  tr.listener.close()

proc fixture(tiers: seq[seq[string]] = @[], private = false,
             cfg = ClientConfig(listenPort: 6881)): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4, isPrivate: private,
    pieces: repeat('x', 20), files: @[FileEntry(path: "data", length: 4)])
  let meta = TorrentMetainfo(info: info, announceList: tiers,
    announce: if tiers.len > 0: tiers[0][0] else: "")
  newTorrentClient(meta, cfg)

proc live(tc: TorrentClient): CpsVoidFuture =
  tc.state = csDownloading
  tc.trackerLoop()

proc idle(tc: TorrentClient, tr: TestTracker, n: int): CpsVoidFuture {.cps.} =
  while tr.requests.len < n or
      tc.trackerRuntime.getOrDefault(tr.url).status != "working" or
      tc.trackers.routes[srPrimary].getOrDefault(tr.url) == nil or
      tc.trackers.routes[srPrimary][tr.url].delay == nil:
    await cpsSleep(3)

proc endSession(tc: TorrentClient, workers: CpsVoidFuture): CpsVoidFuture {.cps.} =
  tc.stop()
  await workers
  await tc.finishAnnouncements(true)

proc events(tr: TestTracker, label = "one"): seq[string] =
  for req in tr.requests:
    if ("info_hash=%07" in req) != (label == "alt"): continue
    if "&event=started" in req:
      doAssert "&trackerid=" notin req
      result.add("start")
    else:
      doAssert "&trackerid=" & label in req, req
      if "&event=completed" in req: result.add("complete")
      elif "&event=stopped" in req: result.add("stop")
      else: result.add("update")

proc checked(task: CpsVoidFuture) =
  let deadline = withTimeout(task, 6000)
  runCps(deadline)
  deadline.read()

block edits:
  let tiers = @[@["https://a.example/announce", "udp://b.example:6881/announce"],
                @["http://[::1]:65535/announce"]]
  doAssert validateTrackerTiers(tiers) and validateTrackerTiers(@[])
  for bad in ["http://", "ftp://example.com", "http://host:0", "http://host:65536",
              "http://host/a\r\nb", "http://host/%", "udp://tracker.example",
              "http://user:pass@tracker.example/announce"]:
    doAssert not validateTrackerTiers(@[@[bad]]), bad
  let config = ClientConfig(overrideTrackers: true, trackerTiers: tiers)
  let public = fixture(cfg = config)
  doAssert public.trackerTiers == tiers and not public.forceReannounce()
  doAssert not public.replaceTrackers(@[@["bad"]]) and public.trackerTiers == tiers
  doAssert public.replaceTrackers(@[]) and public.trackerTiers.len == 0
  let original = @[@["http://private.example/announce?token=redacted"]]
  let locked = fixture(original, true, config)
  doAssert not locked.replaceTrackers(tiers) and locked.trackerTiers == original
  doAssert not locked.restoreTrackers()
  let pending = newMagnetClient(default(array[20, byte]), @[original[0][0]], config = config)
  doAssert not pending.replaceTrackers(tiers) and pending.trackerTiers == original
  doAssert not pending.restoreTrackers()
  pending.metadataExchange = nil
  pending.configureTrackerList(embedded = false)
  doAssert pending.trackerTiers == tiers
  doAssert pending.replaceTrackers(@[])
  doAssert pending.restoreTrackers() and pending.trackerTiers == original
  doAssert not pending.config.overrideTrackers and pending.config.trackerTiers.len == 0
  let edited = fixture(tiers)
  doAssert edited.replaceTrackers(original)
  doAssert edited.replaceTrackers(@[])
  doAssert edited.restoreTrackers() and edited.trackerTiers == tiers
  doAssert edited.restoreTrackers() and not edited.config.overrideTrackers
  echo "PASS: tracker tier validation, empty overrides, private and unresolved gating"

proc editLive(): CpsVoidFuture {.cps.} =
  let a = localTracker()
  let b = localTracker()
  let servingA = a.answer(4)
  let servingB = b.answer(3)
  let tc = fixture()
  let running = tc.live()
  doAssert not tc.forceReannounce()
  doAssert tc.replaceTrackers(@[@[a.url, a.url], @[b.url]])
  doAssert tc.trackerTiers == @[@[a.url], @[b.url]]
  await tc.idle(a, 1)
  await tc.idle(b, 1)
  let original = tc.trackers.routes[srPrimary][a.url]
  doAssert tc.replaceTrackers(@[@[b.url, a.url]])
  for _ in 1 .. 5: doAssert tc.forceReannounce()
  await tc.idle(a, 2)
  await tc.idle(b, 2)
  doAssert tc.trackers.routes[srPrimary][a.url] == original
  doAssert tc.replaceTrackers(@[@[a.url]])
  await servingB
  while b.url in tc.trackers.routes[srPrimary]: await cpsSleep(5)
  doAssert b.url notin tc.trackerRuntime
  tc.pieceMgr.restoreVerifiedPiece(0)
  tc.trackerCompleted.complete()
  await tc.idle(a, 3)
  await tc.endSession(running)
  await servingA
  doAssert a.events == @["start", "update", "complete", "stop"]
  doAssert b.events == @["start", "update", "stop"]
  doAssert not tc.forceReannounce() and not tc.replaceTrackers(@[])

proc removeDuringStart(): CpsVoidFuture {.cps.} =
  let tr = localTracker()
  tr.gate = newCpsVoidFuture()
  tr.gateAt = 1
  let serving = tr.answer(2)
  let tc = fixture(@[@[tr.url]])
  let running = tc.live()
  while tr.requests.len < 1: await cpsSleep(5)
  doAssert tc.forceReannounce()  # Coalesced with the active start.
  doAssert tc.replaceTrackers(@[])
  await cpsSleep(10)
  tr.gate.complete()
  await serving
  await tc.endSession(running)
  doAssert tr.events == @["start", "stop"]

proc readd(): CpsVoidFuture {.cps.} =
  let tr = localTracker()
  tr.gate = newCpsVoidFuture()
  tr.gateAt = 2
  let serving = tr.answer(4)
  let tc = fixture(@[@[tr.url]])
  let running = tc.live()
  await tc.idle(tr, 1)
  let old = tc.trackers.routes[srPrimary][tr.url]
  doAssert tc.replaceTrackers(@[])
  while tr.requests.len < 2: await cpsSleep(5)
  doAssert tc.replaceTrackers(@[@[tr.url]])
  await cpsSleep(20)
  doAssert tc.trackers.routes[srPrimary][tr.url] == old and not old.closing.finished
  doAssert not tc.forceReannounce()  # Only the closing route exists.
  tr.gate.complete()
  await tc.idle(tr, 3)
  await tc.endSession(running)
  await serving
  doAssert tr.events == @["start", "stop", "start", "stop"]

proc hybrid(): CpsVoidFuture {.cps.} =
  let tr = localTracker()
  let serving = tr.answer(6)
  let tc = fixture(@[@[tr.url]])
  tc.metainfo.info.infoHashV2[0] = 7
  let running = tc.live()
  while not tc.trackerSwarms[srPrimary].getOrDefault(tr.url).announced or
        not tc.trackerSwarms[srAlternate].getOrDefault(tr.url).announced: await cpsSleep(5)
  tc.pieceMgr.restoreVerifiedPiece(0)
  tc.trackerCompleted.complete()
  doAssert tc.replaceTrackers(@[])
  await serving
  await tc.endSession(running)
  for label in ["one", "alt"]:
    doAssert tr.events(label) == @["start", "complete", "stop"]

proc privateFallback(): CpsVoidFuture {.cps.} =
  let a = localTracker()
  let b = localTracker()
  a.refuse = true
  a.gateAt = 1
  a.gate = newCpsVoidFuture()
  let servingA = a.answer(1)
  let servingB = b.answer(3)
  let tc = fixture(@[@[a.url], @[b.url]], private = true)
  let running = tc.live()
  while a.requests.len == 0: await cpsSleep(5)
  doAssert b.requests.len == 0 and not tc.replaceTrackers(@[@[b.url]])
  doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcTracker)
  let peer = newPeerConn("127.0.0.1", 5001, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  peer.state = psActive
  tc.setPeer(peer.cachedAddr, peer)
  a.gate.complete()
  await servingA
  await tc.idle(b, 1)
  doAssert tc.pendingPeers.len == 0 and tc.peers.len == 0 and peer.commands.isClosed
  doAssert tc.forceReannounce()
  await tc.idle(b, 2)
  await tc.endSession(running)
  await servingB
  doAssert a.events == @["start"] and b.events == @["start", "update", "stop"]

proc minimumDelay(): CpsVoidFuture {.cps.} =
  let tr = localTracker()
  tr.minimum = 1
  let serving = tr.answer(3)
  let tc = fixture(@[@[tr.url]])
  let running = tc.live()
  await tc.idle(tr, 1)
  doAssert tc.forceReannounce()
  await cpsSleep(80)
  doAssert tr.requests.len == 1
  let pending = tc.trackerRuntime[tr.url]
  doAssert pending.nextAnnounce - pending.lastAnnounce == tr.minimum.float
  await tc.idle(tr, 2)
  await tc.endSession(running)
  await serving
  doAssert tr.events == @["start", "update", "stop"]

proc endpointGuard(): CpsVoidFuture {.cps.} =
  let tr = localTracker()
  let job = announce(tr.url, AnnounceParams(publicEndpointsOnly: true))
  await waitAll(job)
  let http = scrape(tr.url, default(array[20, byte]), publicEndpointsOnly = true)
  let udp = scrape("udp://127.0.0.1:49651", default(array[20, byte]), publicEndpointsOnly = true)
  await waitAll([http, udp])
  tr.listener.close()
  doAssert job.hasError and "public address" in job.getError().msg
  doAssert http.hasError and "public address" in http.getError().msg
  doAssert udp.hasError and "public address" in udp.getError().msg

checked(editLive())
checked(removeDuringStart())
checked(readd())
checked(hybrid())
echo "PASS: live edits, re-add serialization, force coalescing, independent hybrid IDs"
checked(privateFallback())
checked(minimumDelay())
checked(endpointGuard())
echo "PASS: private fallback isolation, forced minimum interval and TEX address restrictions"
