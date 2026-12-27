## Two real BitTorrent sessions with only a local WebSocket tracker.
## No external DNS, STUN, DHT, web seed or conventional peer dial.
## Add -d:testWebRtcRetry for a full tracker interval with a failed handshake.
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

proc ack(socket: WebSocket, req: JsonNode, minimum = 16): CpsVoidFuture =
  let seeds = if req{"event"}.getStr == "completed": 2 else: 1
  let message = %*{"action":"announce", "complete":seeds, "incomplete":1,
                   "interval": 120, "min interval": minimum, "info_hash":req["info_hash"]}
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

type
  HeldAnnounces = ref object
    listener: TcpListener
    sockets: seq[TcpStream]

proc holdAnnounces(): HeldAnnounces =
  HeldAnnounces(listener: tcpListen(Local, 0))

proc acceptUntil(held: HeldAnnounces, count: int): CpsVoidFuture {.cps.} =
  # Keep the mutable fixture on the test executor, including in MT mode.
  while held.sockets.len < count:
    let socket = await held.listener.accept()
    held.sockets.add(socket)

proc close(held: HeldAnnounces) =
  held.listener.close()
  for socket in held.sockets: socket.close()

proc ordinaryUrls(held: HeldAnnounces, count: int): seq[string] =
  for index in 0..<count:
    result.add("http://127.0.0.1:" & $held.listener.localPort & "/announce/" & $index)

proc wsUrl(listener: TcpListener): string =
  "ws://127.0.0.1:" & $listener.localPort & "/announce"

proc routeClient(url: string, seed, outbound: bool): TorrentClient =
  let config = ClientConfig(maxPeers: 200, allowLocalWebTorrent: true, enableWebTorrent: true,
    disableIncomingPeers: outbound, sharedNatMgr: NatManager(protocol: npNone))
  result = newTorrentClient(metainfo("one", url), config)
  if seed:
    result.restoreVerifiedPieces(@[true])
    result.state = csSeeding
  else:
    result.state = csDownloading

proc manyRoutes(seed: bool): CpsVoidFuture {.cps.} =
  # Hold 178 regular trackers ahead of the WebSocket trackers. While all
  # three upgrades are stalled, exactly five regular requests can start.
  let held = holdAnnounces()
  var urls = held.ordinaryUrls(178)
  var listeners: seq[TcpListener]
  var sockets: seq[WebSocket]
  for i in 0..2:
    let listener = tcpListen(Local, 0)
    listeners.add(listener)
    urls.add(listener.wsUrl)
  let client = routeClient(urls[0], seed, false)
  let task = client.startAnnounces(urls, "")
  let group = client.trackers
  await held.acceptUntil(MaxTrackerRequests - 3)
  doAssert held.sockets.len == MaxTrackerRequests - 3
  doAssert group.announceSlots.availablePermits == 0
  for i in 0..2:
    let socket = await listeners[i].connectTracker()
    sockets.add(socket)
    let req = await socket.request()
    doAssert req["event"].getStr == "started"
    doAssert req["offers"].len == 2 and req["numwant"].getInt == 2
    await socket.ack(req)
  await held.acceptUntil(MaxTrackerRequests)
  doAssert held.sockets.len == MaxTrackerRequests and client.webTorrentPending == 6
  client.stop()
  await task
  doAssert client.webTorrentPending == 0 and group.announceSlots.availablePermits == MaxTrackerRequests
  for socket in sockets: socket.stream.close()
  for listener in listeners: listener.close()
  held.close()
  echo "PASS: 178 stalled HTTP + 3 WS trackers, shared cap and balanced offers, seed=", seed

proc routeEdit(): CpsVoidFuture {.cps.} =
  let held = holdAnnounces()
  let urls = held.ordinaryUrls(40)
  let listener = tcpListen(Local, 0)
  let client = routeClient(urls[0], false, false)
  let task = client.startAnnounces(urls, "")
  let group = client.trackers
  await held.acceptUntil(MaxTrackerRequests)
  let url = listener.wsUrl
  doAssert client.replaceTrackers(@[urls & @[url]])
  while url notin group.routes[srPrimary]: await cpsSleep(2)
  # Remove a queued route without requiring any permit to become available.
  doAssert client.replaceTrackers(@[urls])
  while url in group.routes[srPrimary]: await cpsSleep(2)
  doAssert client.replaceTrackers(@[urls & @[url]])
  while url notin group.routes[srPrimary] or group.routes[srPrimary][url].queued == nil:
    await cpsSleep(2)
  # The first turn belongs to HTTP. The new WS takes the next permit
  # without waiting for all 32 earlier HTTP requests to finish.
  held.sockets[0].close()
  held.sockets[1].close()
  let socket = await listener.connectTracker()
  let req = await socket.request()
  doAssert req["offers"].len == 4
  await socket.ack(req)
  await held.acceptUntil(MaxTrackerRequests + 2)
  doAssert client.replaceTrackers(@[])
  while group.routes[srPrimary].len > 0: await cpsSleep(2)
  doAssert client.webTorrentPending == 0 and group.announceSlots.availablePermits == MaxTrackerRequests
  client.stop()
  await task
  socket.stream.close()
  listener.close()
  held.close()
  echo "PASS: queued WebSocket removal and re-add during saturated HTTP announces"

proc lastRoute(seed: bool, busy = false): CpsVoidFuture {.cps.} =
  # Five silent UDP trackers and two stalled WS handshakes must leave
  # room for the final functioning WebSocket. Nothing may leave loopback.
  let udp = newUdpSocket()
  udp.bindAddr(Local, 0)
  var urls: seq[string]
  for i in 0..4:
    urls.add("udp://127.0.0.1:" & $udp.localPort & "/announce/" & $i)
  let first = tcpListen(Local, 0)
  let second = tcpListen(Local, 0)
  let third = tcpListen(Local, 0)
  urls.add([first.wsUrl, second.wsUrl, third.wsUrl])
  let client = routeClient(urls[0], seed, true)
  if busy: client.halfOpenCount = MaxHalfOpen
  let started = webNow()
  let task = client.startAnnounces(urls, "")
  let socket = await third.connectTracker()
  let initial = await socket.request()
  let received = webNow()
  doAssert initial["event"].getStr == "started" and (initial["left"].getInt == 0) == seed
  let expected = if busy: 0 elif seed: 2 else: 4
  doAssert initial["offers"].len == expected
  await socket.ack(initial)
  echo "Third WS reached after ", received - started, " ms, seed=", seed, " offers=", initial["offers"].len
  when defined(testWebRtcRetry):
    # A late slot must not be lost at the tracker's minimum interval.
    if busy:
      await cpsSleep(16500)
      client.halfOpenCount = 0
    let retry = await socket.request()
    let elapsed = webNow() - received
    doAssert elapsed >= 16000 and not retry.hasKey("event") and retry["offers"].len > 0
    for offer in retry["offers"]:
      for old in initial["offers"]: doAssert old["offer_id"] != offer["offer_id"]
    await socket.ack(retry)
    echo "PASS: fresh retry after ", elapsed, " ms, seed=", seed, " busy=", busy
  client.stop()
  await task
  doAssert client.webTorrentPending == 0
  socket.stream.close()
  first.close()
  second.close()
  third.close()
  udp.close()

when defined(testWebRtcRetry):
  proc seedRefresh(completing: bool): CpsVoidFuture {.cps.} =
    # Ordinary activity must not consume WebRTC recovery, including
    # completion while the started announce is still awaiting its reply.
    let listener = tcpListen(Local, 0)
    let url = listener.wsUrl
    let client = routeClient(url, not completing, false)
    client.connectedPeerCount = 1
    client.halfOpenCount = 1
    let task = client.startAnnounces(@[url], "")
    let socket = await listener.connectTracker()
    let started = await socket.request()
    doAssert started["event"].getStr == "started" and started["offers"].len == 2
    if completing:
      client.restoreVerifiedPieces(@[true])
      client.state = csSeeding
      client.trackerCompleted.complete()
    let sent = webNow()
    await socket.ack(started)
    if completing:
      let done = await socket.request()
      doAssert done["event"].getStr == "completed" and not done.hasKey("offers")
      await socket.ack(done, 15)
    let retry = await socket.request()
    let elapsed = webNow() - sent
    doAssert elapsed >= 16_000 and retry["left"].getInt == 0
    doAssert not retry.hasKey("event") and retry["offers"].len == 2
    await socket.ack(retry)
    let extra = socket.request()
    await cpsSleep(16_500)
    doAssert not extra.finished
    client.stop()
    await task
    doAssert client.webTorrentPending == 0
    socket.stream.close()
    listener.close()
    echo "PASS: one seed refresh after ", elapsed, " ms with incoming enabled, completion=", completing

proc runProfileTests(): CpsVoidFuture {.cps.} =
  await manyRoutes(false)
  await manyRoutes(true)
  await routeEdit()
  let download = lastRoute(false)
  let seed = lastRoute(true)
  let busy = lastRoute(false, true)
  when defined(testWebRtcRetry):
    let incoming = seedRefresh(false)
    let transition = seedRefresh(true)
    await incoming
    await transition
  await download
  await seed
  await busy
  echo "PASS: final WS after 5 UDP and 2 silent WS trackers"

proc policy() =
  let url = "wss://tracker.example.org/announce"
  let link = parseMagnet("magnet:?xt=urn:btih:" & repeat('b', 40) & "&tr=" & url)
  var config = ClientConfig(enableWebTorrent: true, maxPeers: 1)
  let active = newMagnetClient(link, config)
  doAssert active.webTorrentEnabled and active.trackerAllowed(url)
  let cold = newMagnetClient(link, config)
  cold.state = csDownloading
  doAssert cold.webOfferCount == 1
  cold.config.maxPeers = 10
  doAssert cold.webOfferCount == 4
  cold.state = csSeeding
  doAssert cold.webOfferCount == 2
  cold.webTorrentPending = 5
  doAssert cold.webOfferCount == 1
  cold.webTorrentPending = 6
  doAssert cold.webOfferCount == 0
  cold.config.disableIncomingPeers = true
  doAssert cold.webOfferCount == 2
  cold.config.maxPeers = 7
  cold.halfOpenCount = 1
  doAssert cold.webOfferCount == 0
  let session = WebSession(route: TrackerRoute(url: url), retryAt: 15_000)
  const due = 120_000
  doAssert not cold.takeWebRetry(session, 14_999, due) and session.retryAt == 15_000
  doAssert not cold.takeWebRetry(session, 15_000, due) and session.retryAt > 15_000
  cold.state = csDownloading
  cold.webTorrentPending = 0
  cold.connectedPeerCount = 1
  cold.setPeer("ordinary", PeerConn(state: psActive, transport: ptTcp, amChoking: true))
  doAssert cold.takeWebRetry(session, session.retryAt, due)
  doAssert not cold.takeWebRetry(session, 30_000, due)
  cold.state = csSeeding
  session.retryAt = 15_000
  doAssert cold.takeWebRetry(session, 15_000, due)
  cold.config.disableIncomingPeers = false
  session.retryAt = 15_000
  let pending = WebPending(phase: wpNegotiating)
  session.pending = @[pending]
  doAssert not cold.takeWebRetry(session, 15_000, due) and session.retryAt > 15_000
  pending.phase = wpTransferred
  cold.setPeer("rtc", PeerConn(state: psActive, transport: ptWebRtc, amChoking: true))
  let checkAt = session.retryAt
  doAssert not cold.takeWebRetry(session, checkAt, due) and session.retryAt > checkAt
  cold.peers["rtc"].wasConnected = true
  cold.peers["rtc"].markedSeedAt = 1
  doAssert cold.takeWebRetry(session, session.retryAt, due)
  session.retryAt = 35_000
  cold.peers["rtc"].peerInterested = true
  doAssert not cold.takeWebRetry(session, session.retryAt, due)
  cold.delPeer("rtc")
  doAssert cold.takeWebRetry(session, session.retryAt, due)
  doAssert not cold.takeWebRetry(session, 90_000, due)
  session.retryAt = due - 1
  doAssert not cold.takeWebRetry(session, due - 1, due) and session.retryAt == 0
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
  privateClient.state = csSeeding
  session.retryAt = 15_000
  doAssert not privateClient.takeWebRetry(session, 15_000, due) and session.retryAt == 0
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

proc staleSignals() =
  let client = routeClient("ws://127.0.0.1:12345/announce", false, false)
  let route = TrackerRoute(interrupted: newCpsVoidFuture())
  let offerId = newWebTorrentOfferId()
  let remote = newWebTorrentOfferId()
  let pending = WebPending(id: offerId)
  let session = WebSession(route: route, pending: @[pending])
  let answer = WebTorrentSignal(kind: wtAnswer, peerId: remote, offerId: offerId)
  # No SDP should ever be applied to a gathering, already-answered,
  # transferred or retired channel. The fixture has no stream on purpose.
  for phase in [wpGathering, wpAnswering, wpNegotiating, wpOpen, wpTransferred, wpRetired]:
    pending.phase = phase
    client.acceptWebAnswer(session, answer)
    doAssert pending.phase == phase
  doAssert client.webTorrentStats.skipped == 6
  pending.phase = wpOffered
  route.interrupt()
  client.acceptWebAnswer(session, answer)
  doAssert pending.phase == wpOffered and client.webTorrentStats.skipped == 6
  # The expected peer is claimed even between an ICE handoff and a wire
  # greeting. Replacing the endpoint retires only that generation.
  let key = "127.0.0.1:10001"
  let first = PeerConn(state: psHandshaking, transport: ptWebRtc, connGeneration: 1,
                       amChoking: true)
  client.setPeer(key, first)
  client.webHandshakes[key] = (remote, 1'u32)
  doAssert client.webPeerPresent(remote) and client.webTorrentStats.pending == 1
  let next = PeerConn(state: psHandshaking, transport: ptWebRtc, connGeneration: 2,
                      amChoking: true)
  client.setPeer(key, next)
  doAssert not client.webPeerPresent(remote)
  client.webHandshakes[key] = (remote, 2'u32)
  client.finishWebHandshake(first, key)
  doAssert client.webTorrentStats.pending == 1 and client.webTorrentStats.failed == 0
  next.handshakeComplete = true
  client.finishWebHandshake(next, key)
  client.finishWebHandshake(next, key)
  doAssert client.webTorrentStats.pending == 0 and client.webTorrentStats.handshakes == 1
  doAssert client.recentPeerEvents.len == 1
  doAssert client.recentPeerEvents[0].detail == WebPeerConnected
  doAssert client.recentPeerEvents[0].generation == 2
  client.delPeer(key)
  echo "PASS: stale answers, exact-once identity handoff and late disconnect protection"

proc checkWebHistory(client: TorrentClient, generation: uint32, direction: string) =
  var channels, connected: int
  for entry in client.recentPeerEvents():
    if entry.transport == "WebRTC" and entry.generation == generation:
      doAssert entry.source == direction and entry.endpoint.startsWith(Local & ":")
      doAssert entry.via.len == 0
      if entry.detail == WebChannelOpened: inc channels
      if entry.detail == WebPeerConnected: inc connected
  doAssert channels == 1 and connected == 1
  for p in client.activePeers:
    if p.connGeneration != generation: continue
    var milestones = 0
    for entry in client.peerEventsFor(p):
      if entry.generation == generation and entry.detail in [WebChannelOpened, WebPeerConnected]:
        inc milestones
    doAssert milestones == 2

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
  # Only the third peer can answer. A three-slot client should send
  # three distinct initial offers without waiting for a reannounce.
  doAssert requested["offers"].len == 3
  doAssert requested["info_hash"] == started["info_hash"]
  when defined(testWebRtcRetry):
    let sent = webNow()
  await second.ack(requested)
  let offer = requested["offers"][2]
  for i in 0..1: doAssert requested["offers"][i]["offer_id"] != offer["offer_id"]
  let forward = %*{"action":"announce", "info_hash":requested["info_hash"],
    "peer_id":requested["peer_id"],"offer":offer["offer"],"offer_id":offer["offer_id"]}
  # A replay must not consume a second RTC slot or send two answers.
  await first.sendText($forward)
  await first.sendText($forward)
  var response = await first.request()
  doAssert response["to_peer_id"] == requested["peer_id"]
  doAssert response["offer_id"] == offer["offer_id"] and response["peer_id"] == started["peer_id"]
  when defined(testWebRtcRetry):
    # A usable channel with the wrong wire identity must never deliver
    # metadata. The other two offers still occupy two of the three slots.
    let wrong = response.copy()
    wrong["peer_id"] = %repeat('x', 20)
    await second.sendText($wrong)
    let retry = await second.request()
    let elapsed = webNow() - sent
    doAssert elapsed >= 16_000
    doAssert target.connectedPeerCount == 0 and target.nextConnGeneration == 1
    doAssert target.payloadBytesReceived == 0 and target.rawInfoDict.len == 0
    doAssert retry["offers"].len == 1 and not retry.hasKey("event")
    doAssert retry["info_hash"] == requested["info_hash"]
    let replacement = retry["offers"][0]
    for entry in requested["offers"]:
      doAssert entry["offer_id"] != replacement["offer_id"]
    await second.ack(retry)
    let other = %*{"action":"announce", "info_hash":retry["info_hash"],
      "peer_id":retry["peer_id"],"offer":replacement["offer"],"offer_id":replacement["offer_id"]}
    await first.sendText($other)
    var answer = await first.request()
    if answer.hasKey("offers"):
      # The seed can retry too after the bad handshake. A real tracker
      # acknowledges this announce independently of the forwarded answer.
      doAssert not answer.hasKey("event") and answer["offers"].len == 1
      await first.ack(answer)
      answer = await first.request()
    doAssert answer["offer_id"] == replacement["offer_id"]
    doAssert answer["peer_id"] == started["peer_id"]
    response = answer
    echo "PASS: rejected wrong peer ID and retried in one free slot after ", elapsed, " ms"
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
  let expected = if defined(testWebRtcRetry): 2'u32 else: 1'u32
  doAssert target.listener == nil and target.nextConnGeneration == expected
  doAssert seed.nextConnGeneration == expected
  for peer in target.activePeers:
    doAssert peer.transport == ptWebRtc and not peer.inbound and peer.ip == Local
    doAssert peer.extensions.clientName == ClientIdentification
    doAssert not peer.canUseTransportPort
  let stats = target.webTorrentStats()
  let uploaded = seed.webTorrentStats()
  doAssert stats.announces >= 2 and stats.offersSent >= 3 and stats.answersReceived >= 3
  doAssert stats.channelsOpened == expected.int and stats.handshakes == 1
  doAssert stats.skipped >= 2 and stats.failed == expected.int - 1
  doAssert uploaded.offersReceived >= 2 and uploaded.answersSent == expected.int
  doAssert uploaded.skipped >= 1
  target.checkWebHistory(expected, "Outgoing")
  seed.checkWebHistory(expected, "Incoming")
  echo "PASS: channel and BitTorrent handshake appear once in both directions and both histories"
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
  doAssert target.webTorrentStats.pending == 0 and seed.webTorrentStats.pending == 0
  doAssert target.webTorrentStats.failed == expected.int - 1
  doAssert target.webTorrentStats.handshakes == 1
  first.stream.close()
  second.stream.close()
  tracker.close()
  listener.close()
  echo "PASS: WS announce, real WebRTC, duplicate signaling, BEP 9, verified payload and route shutdown"

proc offerTiming(): CpsVoidFuture {.cps.} =
  let stop = newCpsVoidFuture()
  let failed = newCpsFuture[string]()
  let ready = newCpsFuture[string]()
  let slow = newCpsFuture[string]()
  let gathering = gatherWebOffers(@[failed, ready, slow], stop)
  failed.fail(newException(AsyncIoError, "No public candidate"))
  await cpsSleep(WebOfferGraceMs + 5)
  doAssert not gathering.finished
  ready.complete("offer")
  await withTimeout(gathering, 1500)
  doAssert ready.read() == "offer" and not slow.finished
  let other = newCpsFuture[string]()
  let cancelled = gatherWebOffers(@[slow, other], stop)
  stop.complete()
  await withTimeout(cancelled, 1000)
  slow.complete("late")
  other.complete("cancelled")
  echo "PASS: failed, usable, slow and interrupted WebRTC offers"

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
  staleSignals()
  let profiles = withTimeout(runProfileTests(), 45_000)
  runCps(profiles)
  profiles.read()
  let gathering = offerTiming()
  runCps(gathering)
  gathering.read()
  let timeout = if defined(testWebRtcRetry): 41_000 else: 25_000
  let task = withTimeout(transfer(root), timeout)
  runCps(task)
  task.read()
  let stop = withTimeout(stopOpening(), 5000)
  runCps(stop)
  stop.read()
finally:
  when defined(testWebRtcMt): shutdownMtRuntime(mt)
  removeDir(root)
