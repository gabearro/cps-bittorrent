## Two real BitTorrent sessions with only a local WebSocket tracker.
## No external DNS, STUN, DHT, web seed or conventional peer dial.
when not defined(cpsWebTorrent):
  {.error: "Compile with -d:cpsWebTorrent".}
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import std/[json, tempfiles]
import cps/io/buffered
import cps/http/shared/ws
import cps/bittorrent/sha1

const Local = "127.0.0.1"

proc connectTracker(listener: TcpListener): CpsFuture[WebSocket] {.cps.} =
  let carrier = await listener.accept()
  let reader = newBufferedReader(carrier)
  let req = await reader.readUntilHeaderEnd(4096)
  doAssert req.startsWith("GET /announce HTTP/1.1")
  doAssert ("User-Agent: " & ClientIdentification) in req.split("\r\n")
  var key: string
  for line in req.split("\r\n"):
    if line.startsWith("Sec-WebSocket-Key: "): key = line[19..^1]
  doAssert key.len == 24
  let headers = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n" &
    "Upgrade: websocket\r\nSec-WebSocket-Accept: " & computeAcceptKey(key) & "\r\n\r\n"
  await carrier.write(headers)
  return WebSocket(stream: carrier, reader: reader, requireMaskedIncoming: true,
    maxFrameBytes: 65536, maxMessageBytes: 65536)

proc request(socket: WebSocket): CpsFuture[JsonNode] {.cps.} =
  let msg = await socket.recvMessage()
  doAssert msg.kind == opText
  let value = parseJson(msg.data)
  doAssert value["action"].getStr == "announce"
  return value

proc ack(socket: WebSocket, req: JsonNode): CpsVoidFuture =
  let seeds = if req["event"].getStr == "completed": 2 else: 1
  let message = %*{"action":"announce", "complete":seeds, "incomplete":1,
                   "interval": 120, "info_hash":req["info_hash"]}
  socket.sendText($message)

proc completionRecorded(client: TorrentClient, url: string): bool =
  withSpinLock(client.trackerLock):
    let row = client.trackerRuntime.getOrDefault(url)
    if row.seeders == 2:
      doAssert row.status == "working" and row.lastScrape == 0
      result = true

proc metainfo(data, tracker: string): TorrentMetainfo =
  let info = bDict()
  info["name"] = bStr("sample.dat")
  info["length"] = bInt(data.len)
  info["piece length"] = bInt(32768)
  var hashes = ""
  for pos in countup(0, data.high, 32768):
    for value in sha1(data[pos ..< min(data.len, pos + 32768)]): hashes.add(char(value))
  info["pieces"] = bStr(hashes)
  let root = bDict()
  root["info"] = info
  root["announce"] = bStr(tracker)
  parseTorrent(encode(root))

proc policy() =
  let url = "wss://tracker.example.org/announce"
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('b', 40) & "&tr=" & url)
  var config = ClientConfig(enableWebTorrent: true, maxPeers: 1)
  let active = newMagnetClient(link, config)
  doAssert active.webTorrentEnabled and active.trackerAllowed(url)
  doAssert active.trackerAllowed("udp://tracker.example.org:80")
  var urls: seq[string]
  for i in 0..MaxWebTrackerSessions:
    urls.add(url & "/" & $i)
  let ordinary = "https://tracker.example.org/announce"
  let group = active.trackerGroup(urls & @[ordinary])
  doAssert group.urls.len == MaxWebTrackerSessions + 1 and group.urls[^1] == ordinary
  doAssert active.webTrackerStandby(urls[^1]) and not active.webTrackerStandby(urls[0])
  let browser = PeerConn(ip: Local, port: 49152, transport: ptWebRtc, remoteListenPort: 6881)
  doAssert browser.holepunchPort == 0 and not browser.matchesEndpoint(6881)
  doAssert not browser.canUseTransportPort and not browser.matchesEndpoint(49152)
  doAssert not browser.queueHolepunch(rendezvousMsg(Local, 6881))
  var meta = metainfo("sample", url)
  meta.info.isPrivate = true
  let privateClient = newTorrentClient(meta, config)
  doAssert not privateClient.webTorrentEnabled and not privateClient.trackerAllowed(url)
  config.disableIncomingPeers = true
  let outbound = newMagnetClient(link, config)
  doAssert outbound.webTorrentEnabled
  config.enableWebTorrent = false
  doAssert not newMagnetClient(link, config).webTorrentEnabled
  config.enableWebTorrent = true
  config.route = NetworkRoute(proxyKind: pkSocks5, proxyHost: Local, proxyPort: 1080)
  doAssert not newMagnetClient(link, config).webTorrentEnabled
  config.route = NetworkRoute(bindAddress: Local)
  doAssert not newMagnetClient(link, config).webTorrentEnabled
  config.route = NetworkRoute()
  config.peerFilter = parsePeerIpFilter("192.0.2.0/24")
  doAssert not newMagnetClient(link, config).webTorrentEnabled
  config.peerFilter = nil
  config.encryptionMode = emForceRc4
  doAssert not newMagnetClient(link, config).webTorrentEnabled
  config.encryptionMode = emPreferEncrypted
  let v2 = parseMagnet("magnet:?xt=urn:btmh:1220" & repeat('c', 64) & "&tr=" & url)
  doAssert not newMagnetClient(v2, config).webTorrentEnabled
  echo "PASS: public v1, private, proxy, binding, blocklist, RC4 and v2 policy"

proc transfer(root: string): CpsVoidFuture {.cps.} =
  let tracker = tcpListen(Local, 0)
  let listener = tcpListen(Local, 0)
  let trackerUrl = "ws://127.0.0.1:" & $tracker.localPort() & "/announce"
  let data = repeat("Swell test\0\xff", 46_301)
  createDir(root / "seed" / "sample.dat")
  writeFile(root / "seed" / "sample.dat" / "sample.dat", data)
  let meta = metainfo(data, trackerUrl)
  var cfg = ClientConfig(downloadDir: root / "seed", maxPeers: 3, sharedListener: listener,
    enableWebTorrent: true, allowLocalWebTorrent: true, enableTrackerScrape: true,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferEncrypted)
  let seed = newTorrentClient(meta, cfg)
  cfg.downloadDir = root / "download"
  cfg.disableIncomingPeers = true
  let link = parseMagnet("magnet:?xt=urn:btih:" & meta.info.infoHashHex & "&tr=" & trackerUrl)
  let target = newMagnetClient(link, cfg)
  let seeding = seed.start()
  let first = await tracker.connectTracker()
  let started = await first.request()
  doAssert started["event"].getStr == "started" and started["left"].getInt == 0
  doAssert started["peer_id"].getStr == binaryString(seed.peerId)
  await first.ack(started)
  let downloading = target.start()
  let second = await tracker.connectTracker()
  let requested = await second.request()
  doAssert requested["event"].getStr == "started" and requested["left"].getInt > 0
  doAssert requested["peer_id"].getStr == binaryString(target.peerId)
  doAssert target.peerId != seed.peerId
  doAssert requested["offers"].len in 1..MaxWebOffers
  doAssert requested["info_hash"] == started["info_hash"]
  await second.ack(requested)
  let offer = requested["offers"][0]
  let forward = %*{"action":"announce", "info_hash":requested["info_hash"],
    "peer_id":requested["peer_id"],"offer":offer["offer"],"offer_id":offer["offer_id"]}
  # A replay must not consume a second RTC slot or send two answers.
  await first.sendText($forward)
  await first.sendText($forward)
  let response = await first.request()
  doAssert response["to_peer_id"] == requested["peer_id"]
  doAssert response["offer_id"] == offer["offer_id"] and response["peer_id"] == started["peer_id"]
  let mismatched = response.copy()
  mismatched["offer_id"] = %repeat('x', 20)
  await second.sendText($mismatched)
  await second.sendText($response)
  await second.sendText($response)
  echo "WebTorrent tracker forwarded the offer and answer to the announced peer IDs"
  let completed = await second.request()
  doAssert completed["event"].getStr == "completed" and completed["left"].getInt == 0
  await second.ack(completed)
  doAssert target.metainfo.rawInfoDict == meta.rawInfoDict and target.pieceMgr.isComplete
  doAssert target.payloadBytesReceived == int64(data.len)
  echo "WebTorrent verified metadata and ", target.payloadBytesReceived, " payload bytes"
  # Writing a reply to the socket does not mean the client has processed it.
  while not target.completionRecorded(trackerUrl):
    await cpsSleep(5)
  doAssert target.listener == nil and target.nextConnGeneration == 1
  doAssert seed.nextConnGeneration == 1
  for peer in target.activePeers:
    doAssert peer.transport == ptWebRtc and not peer.inbound and peer.ip == Local
    doAssert peer.extensions.clientName == ClientIdentification
    doAssert not peer.canUseTransportPort
  doAssert target.replaceTrackers(@[])
  let stopped = await second.request()
  doAssert stopped["event"].getStr == "stopped"
  echo "WebTorrent tracker received the stopped announce"
  target.stop()
  seed.stop()
  await downloading
  await seeding
  doAssert readFile(root / "download" / "sample.dat" / "sample.dat") == data
  doAssert target.webTorrentPending == 0 and seed.webTorrentPending == 0
  first.stream.close()
  second.stream.close()
  tracker.close()
  listener.close()
  echo "PASS: WS announce, real WebRTC, duplicate signaling, BEP 9, verified payload and route shutdown"

proc stopOpening(): CpsVoidFuture {.cps.} =
  let listener = tcpListen(Local, 0)
  let url = "ws://127.0.0.1:" & $listener.localPort & "/announce"
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('c', 40) & "&tr=" & url)
  let client = newMagnetClient(link, ClientConfig(maxPeers: 1, allowLocalWebTorrent: true,
    disableIncomingPeers: true, enableWebTorrent: true, sharedNatMgr: NatManager(protocol: npNone)))
  let run = client.start()
  let socket = await listener.accept()
  client.stop()
  await withTimeout(run, 2000)
  doAssert client.state == csStopped and client.webTorrentPending == 0
  socket.close()
  listener.close()
  echo "PASS: stopping during the WebSocket upgrade interrupts stalled I/O"

when defined(testWebRtcMt):
  let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
let root = createTempDir("cps-webtorrent-", "")
try:
  policy()
  let task = withTimeout(transfer(root), 25_000)
  runCps(task)
  task.read()
  let stop = withTimeout(stopOpening(), 5000)
  runCps(stop)
  stop.read()
finally:
  when defined(testWebRtcMt): shutdownMtRuntime(mt)
  removeDir(root)
