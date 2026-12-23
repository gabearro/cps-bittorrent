## Protocol preferences apply to runtime sources, leaving metainfo intact.
## All traffic stays on loopback. DNS is stubbed for explicit magnet peers.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import cps/io/buffered

proc sample(private = false): TorrentMetainfo =
  result.info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    isPrivate: private, pieces: repeat('x', 20), files: @[FileEntry(path: "data", length: 4)])

proc check(f: CpsVoidFuture) =
  let timed = withTimeout(f, 5000)
  runCps(timed)
  timed.read()

proc fakeDns(client: TorrentClient, host: string, family: Domain): CpsFuture[seq[string]] =
  doAssert false, "disabled x.pe must not start DNS"

block magnetSources:
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('a', 40) &
    "&x.pe=peer.invalid:4000&x.pe=127.0.0.1:4001&x.pe=[::1]:4002")
  let cfg = ClientConfig(maxPeers: 2, allowLocalMagnetPeers: true, disableMagnetPeers: true)
  let cold = newMagnetClient(link, cfg)
  let cached = newTorrentClient(sample(), cfg)
  cached.setMagnetPeers(link.peerHints)
  doAssert not cold.metadataWindow.hasExplicitPeers
  let listener = tcpListen("127.0.0.1", 0)
  for tc in [cold, cached]:
    doAssert tc.magnetPeers.len == 0
    tc.state = csDownloading
    doAssert tc.startMagnetPeers(fakeDns).len == 0
    doAssert not tc.queuePeerIfNeeded("127.0.0.1", 4001, srcMagnet)
    doAssert not runCps(tc.addPeer("127.0.0.1", listener.localPort.uint16, srcMagnet))
    doAssert tc.pendingPeers.len == 0
    doAssert tc.queuePeerIfNeeded("127.0.0.1", 4001, srcManual)
    tc.stop()
  listener.close()
  let enabled = newMagnetClient(link)
  doAssert enabled.magnetPeers.len == 3 and enabled.metadataWindow.hasExplicitPeers
  echo "PASS: disabling x.pe covers cached and uncached magnets without affecting manual peers"

block webSources:
  let listener = tcpListen("127.0.0.1", 0)
  var meta = sample()
  let url = "http://127.0.0.1:" & $listener.localPort & "/source"
  meta.urlList = @[url]
  meta.httpSeeds = @[url]
  let originals = webSeedSources(meta)
  doAssert originals.len == 2
  for mask in 0 .. 3:
    let cfg = ClientConfig(enableWebSeed: true, disableHttpSeeds: (mask and 1) != 0,
      disableUrlSeeds: (mask and 2) != 0)
    let tc = newTorrentClient(meta, cfg)
    tc.state = csDownloading
    var kinds: set[WebSeedKind]
    for seed in tc.webSeeds: kinds.incl(seed.kind)
    doAssert (wskHttpSeed in kinds) == not cfg.disableHttpSeeds
    doAssert (wskUrlList in kinds) == not cfg.disableUrlSeeds
    doAssert tc.metainfo.httpSeeds == @[url] and tc.metainfo.urlList == @[url]
    # Even a manually retained reference cannot reserve work or open HTTP.
    for seed in originals:
      if seed.kind in kinds: continue
      doAssert not runCps(withTimeout(tc.downloadWebPiece(seed), 1000))
      doAssert tc.webSeedPiece == 0 and tc.webSeedConn == nil and tc.webSeedFailures == 0
    tc.stop()
  listener.close()
  echo "PASS: BEP 17 and BEP 19 can be disabled independently, even for the same URL"

proc reportAddress(listener: TcpListener): CpsVoidFuture {.cps.} =
  let socket = await listener.accept()
  let stream = socket.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  let request = await reader.readLine("\r\n")
  doAssert request.startsWith("GET /announce?key=fixture&info_hash=")
  while true:
    let header = await reader.readLine("\r\n")
    if header.len == 0: break
  let body = "d11:external ip4:\x7f\0\0\x018:intervali300e5:peers0:10:tracker id2:oke"
  await stream.write("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " &
    $body.len & "\r\n\r\n" & body)
  stream.close()

block trackerObservations:
  let listener = tcpListen("127.0.0.1", 0)
  let url = "http://127.0.0.1:" & $listener.localPort & "/announce?key=fixture"
  for disabled in [false, true]:
    let cfg = ClientConfig(disableTrackerIpHints: disabled, disableTrackerUrlData: true)
    let tc = newTorrentClient(sample(), cfg)
    let serving = listener.reportAddress()
    let reply = runCps(withTimeout(announce(url, tc.trackerParams()), 5000))
    check(serving)
    doAssert reply.interval == 300 and reply.trackerId == "ok"
    let expected = if disabled: "" else: "127.0.0.1"
    doAssert reply.externalIp == expected
    tc.noteAnnounce(url, teStarted, reply, 10, 300)
    doAssert tc.trackerRuntime[url].externalIp == expected
  listener.close()
  echo "PASS: BEP 24 observations are optional and HTTP tracker paths are preserved"

proc bareAnnounce(server: UdpSocket): CpsVoidFuture {.cps.} =
  let connect = await server.recvFrom()
  doAssert connect.data.len == 16 and readUint32BE(connect.data, 8) == 0
  var response = newString(4) & connect.data[12..15]
  response.writeUint64BE(123'u64)
  await server.sendToAddr(response, connect.address, connect.port)
  let req = await server.recvFrom()
  doAssert req.data.len == 98 and readUint32BE(req.data, 8) == 1
  var reply = req.data[8..15]
  reply.writeUint32BE(120'u32)
  reply.writeUint32BE(1'u32)
  reply.writeUint32BE(2'u32)
  await server.sendToAddr(reply, req.address, req.port)

block trackerExchange:
  # In-memory registry only. No tracker task or connection is started.
  var meta = sample()
  let allowed = "https://tracker.invalid/announce"
  meta.announceList = @[@["udp://tracker.invalid:80/announce", allowed]]
  let tc = newTorrentClient(meta,
    ClientConfig(enableTrackerExchange: true, disableTrackerUrlData: true))
  doAssert tc.texPublic == @[allowed]
  let peer = newPeerConn("127.0.0.1", 4200, meta.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  peer.extensions.decodeExtHandshake("d1:md6:lt_texi31eee")
  let other = "udp://other.invalid:80"
  tc.receiveTex(peer, encodeTrackerExchange([other & "/announce", other]), 10)
  doAssert tc.texCandidates == @[other]
  echo "PASS: tracker exchange cannot reintroduce a disabled UDP route"

block trackerRoutes:
  let server = newUdpSocket()
  server.bindAddr("127.0.0.1", 0)
  let bare = "udp://127.0.0.1:" & $server.localPort
  let path = bare & "/announce"
  let query = bare & "?key=fixture"
  let cfg = ClientConfig(disableTrackerUrlData: true, enableTrackerScrape: true)
  var meta = sample()
  meta.announceList = @[@[path], @[query]]
  let tc = newTorrentClient(meta, cfg)
  doAssert newTorrentClient(meta).permittedTrackers(@[path, query]) == @[path, query]
  doAssert not requiresTrackerUrlData(bare & "#ignored")
  doAssert requiresTrackerUrlData("UDP://[::1]:6969/a%2Fb")
  var datagrams = 0
  server.onRecv(1024, proc(data: string, address: Sockaddr_storage, length: SockLen) =
    inc datagrams)
  let rejected = announce(query, tc.trackerParams())
  runCps(waitAllOrTimeout([rejected], 1000))
  doAssert rejected.finished and rejected.hasError and "BEP 41" in rejected.getError().msg
  tc.state = csDownloading
  let workers = tc.trackerLoop()
  discard tc.trackerScrapeLoop()
  doAssert tc.trackers.urls.len == 0 and not tc.forceReannounce()
  doAssert tc.replaceTrackers(@[@[path]]) and tc.trackers.urls.len == 0
  doAssert tc.restoreTrackers() and tc.trackerTiers == meta.announceList
  runCps(cpsSleep(20))
  doAssert datagrams == 0 and tc.trackerRuntime.len == 0
  tc.stop()
  check(workers)
  server.close()

  # A disabled first tier cannot strand private failover. A bare UDP tracker
  # still receives a normal 98-byte BEP 15 announce, without URLData.
  let backup = newUdpSocket()
  backup.bindAddr("127.0.0.1", 0)
  let url = "udp://127.0.0.1:" & $backup.localPort
  var privateMeta = sample(true)
  privateMeta.announceList = @[@[path], @[url]]
  let privateClient = newTorrentClient(privateMeta, cfg)
  let group = privateClient.trackerGroup(collectTrackerUrls(privateMeta))
  doAssert group.urls == @[url] and privateClient.trackerTiers == privateMeta.announceList
  let serving = backup.bareAnnounce()
  let reply = runCps(withTimeout(announce(url, privateClient.trackerParams()), 5000))
  check(serving)
  doAssert reply.interval == 120
  backup.close()
  echo "PASS: disabling BEP 41 skips path and query routes before DNS, including scrapes and edits"
