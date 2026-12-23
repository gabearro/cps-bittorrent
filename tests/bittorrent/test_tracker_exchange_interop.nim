## BEP 10/28 on the wire between two separately started clients. Each has
## a distinct listener, storage, peer ID, tracker tier and extension IDs.
## No DNS, multicast, router discovery or public sockets. The production
## tracker transport correctly refuses local addresses learned from peers.
## Use test-only named endpoints with real, gated loopback HTTP services.
import std/[sequtils, tempfiles, strutils, uri]
import cps/[runtime, eventloop, transform]
import cps/io/[tcp, streams, buffered]
import cps/bittorrent/tracker as wire
import cps/bittorrent/sha1 as digests

type
  TrackerFixture = ref object
    url, authority, label: string
    socket: TcpListener
    owner: array[20, byte]
    calls: seq[string]
    gate: CpsVoidFuture
    rejectSuggestion: bool
    seeders: int

var services {.threadvar.}: array[2, TrackerFixture]

proc getLocalIpv6(): string = ""  # No external route-selection probe.

proc localAnnounce(service: TrackerFixture, params: AnnounceParams):
    CpsFuture[TrackerResponse] {.cps.} =
  # The pair passes exactly the same policy for a learned URL on its
  # first and stopped announces. Never alter the production URL/IP policy.
  doAssert params.publicEndpointsOnly == (service.owner != params.peerId)
  let socket = await tcpConnect("127.0.0.1", service.socket.localPort)
  let stream = socket.AsyncStream
  var body: string
  try:
    let request = buildAnnounceUrl("/announce", params)
    await stream.write("GET " & request & " HTTP/1.1\r\nHost: " & service.authority &
                       "\r\nConnection: close\r\n\r\n")
    let reader = newBufferedReader(stream, 4096)
    let status = await reader.readLine()
    doAssert status == "HTTP/1.1 200 OK"
    let header = await reader.readLine()
    doAssert header.startsWith("Content-Length: ")
    let length = parseInt(header[16 .. ^1])
    let blank = await reader.readLine()
    doAssert blank.len == 0
    body = await reader.readExact(length)
  finally:
    socket.close()
  return parseTrackerResponse(body)

# Shadow only the transport in this test compilation. Never pass a fixture
# hostname to a resolver. Unknown URLs are a test failure, with no fallback.
proc announce(url: string, params: AnnounceParams): CpsFuture[TrackerResponse] =
  for service in services:
    if service != nil and service.url == url: return localAnnounce(service, params)
  raise newException(AssertionDefect, "Unexpected tracker route: " & url)

include cps/bittorrent/client

proc raw(bytes: array[20, byte]): string =
  for value in bytes: result.add(char(value))

proc trackerFixture(label: string, seeders: int): TrackerFixture =
  result = TrackerFixture(label: label, socket: tcpListen("127.0.0.1", 0),
                          gate: newCpsVoidFuture(), seeders: seeders)
  result.authority = "tex-" & label & ".invalid:" & $result.socket.localPort
  result.url = "http://" & result.authority & "/announce"
  doAssert validTrackerUrl(result.url, exchange = true)
  doAssert not validTrackerUrl("http://127.0.0.1:" & $result.socket.localPort & "/announce",
                              exchange = true)

proc checkRequest(service: TrackerFixture, line: string, owner, other: TorrentClient): bool =
  let words = line.split(' ')
  doAssert words.len == 3 and words[0] == "GET" and words[1].startsWith("/announce?")
  var fields: Table[string, string]
  for key, value in decodeQuery(words[1].split('?', 1)[1]): fields[key] = value
  let isOwner = owner != nil and fields["peer_id"] == raw(owner.peerId)
  let tc = if isOwner: owner else: other
  doAssert tc != nil and fields["peer_id"] == raw(tc.peerId)
  doAssert fields["info_hash"] == raw(tc.metainfo.info.infoHash)
  doAssert fields["port"] == $tc.config.listenPort
  let event = fields["event"]
  doAssert event in ["started", "stopped"]
  if event == "started": doAssert "trackerid" notin fields
  else: doAssert fields["trackerid"] == service.label
  service.calls.add((if isOwner: "own " else: "learned ") & event)
  result = not isOwner and event == "started"

proc serve(service: TrackerFixture, owner, other: TorrentClient, count: int):
    CpsVoidFuture {.cps.} =
  for i in 0 ..< count:
    let socket = await service.socket.accept()
    let stream = socket.AsyncStream
    try:
      let reader = newBufferedReader(stream, 4096)
      let line = await reader.readLine()
      let host = await reader.readLine()
      doAssert host == "Host: " & service.authority
      while (await reader.readLine()).len > 0: discard
      let learned = service.checkRequest(line, owner, other)
      if learned: await service.gate
      let body = if learned and service.rejectSuggestion:
                   "d14:failure reason7:refusede"
                 else: "d8:completei" & $service.seeders & "e8:intervali3600e5:peers0:10:tracker id1:" &
                       service.label & "e"
      await stream.write("HTTP/1.1 200 OK\r\nContent-Length: " & $body.len & "\r\n\r\n" & body)
    finally:
      socket.close()

proc fixture(root: string, service: TrackerFixture, private, pex: bool,
             enabled = true): TorrentClient =
  # The info dictionaries are identical on both clients. Only their
  # metainfo outside info differs, as for independent tracker sources.
  let info = "d6:lengthi16384e4:name8:clip.dat12:piece lengthi16384e6:pieces20:" &
    raw(digests.sha1(repeat('x', 16384))) & (if private: "7:privatei1e" else: "") & "e"
  let url = $service.url.len & ":" & service.url
  let meta = parseTorrent("d8:announce" & url & "13:announce-listll" & url & "ee4:info" & info & "e")
  let config = ClientConfig(downloadDir: root, maxPeers: 2, enablePex: pex,
    sharedListener: tcpListen("127.0.0.1", 0), sharedNatMgr: NatManager(protocol: npNone),
    encryptionMode: emPreferPlaintext, enableTrackerExchange: enabled)
  result = newTorrentClient(meta, config)
  service.owner = result.peerId

proc connected(tc: TorrentClient): PeerConn =
  for peer in tc.activePeers:
    if peer.handledExtHandshake: return peer

proc working(tc: TorrentClient, service: TrackerFixture): bool =
  let row = tc.trackerRuntime.getOrDefault(service.url)
  row.status == "working" and row.seeders == service.seeders and
    tc.trackerSwarms[srPrimary].getOrDefault(service.url).trackerId == service.label

proc checkStarted(tc: TorrentClient, service: TrackerFixture, running, server: CpsVoidFuture) =
  if server.finished: server.read()
  if running.finished: running.read()
  let row = tc.trackerRuntime.getOrDefault(service.url)
  doAssert row.status != "error", row.errorText
  doAssert not running.finished and not server.finished, service.label & " ended early"

proc sentUpdate(tc: TorrentClient): bool =
  tc.trackerExchangeStats().messagesSent > 0

proc checkExchange(tc: TorrentClient, own, learned: TrackerFixture) =
  let accepted = not learned.rejectSuggestion
  let peer = tc.connected()
  doAssert peer != nil and peer.sentTrackers == @[own.url]
  doAssert peer.extensions.remoteId(ExtLtTrackers) != peer.extensions.localId(ExtLtTrackers)
  doAssert peer.extensions.trackerHash == trackerListHash([learned.url])
  doAssert tc.texCandidates == @[learned.url] and tc.trackerTiers == @[@[own.url]]
  doAssert (learned.url in tc.texPublic) == accepted
  doAssert (learned.url in tc.texVerified) == accepted
  doAssert tc.localExtensions.localTrackerHash == trackerListHash(tc.texPublic)
  if accepted: doAssert tc.working(learned)
  else: doAssert tc.trackerRuntime[learned.url].errorText == "refused"
  let stats = tc.trackerExchangeStats()
  doAssert stats.enabled and stats.available and stats.negotiatedPeers == 1
  doAssert stats.messagesSent == 1 and stats.messagesReceived == 1
  doAssert stats.urlsAccepted == 1 and stats.successfulUrls == ord(accepted)
  doAssert stats.urlsRejected == 0 and stats.activeUrls == 1
  doAssert stats.shareableUrls == 1 + ord(accepted)
  let perPeer = tc.trackerExchangePeerStats(peer)
  doAssert perPeer.negotiated and perPeer.messagesSent == 1 and perPeer.messagesReceived == 1
  doAssert perPeer.urlsSent == 1 and perPeer.urlsAccepted == 1
  doAssert tc.trackerSource(own.url) == "Original"
  doAssert tc.trackerSource(learned.url) == "Peer Exchange"
  doAssert tc.trackerContributor(learned.url) == peer.cachedAddr
  doAssert tc.trackerExchangeVerified(learned.url) == accepted
  let outcome = if accepted: "announced" else: "failed"
  doAssert stats.recent.anyIt(it.action == outcome and it.url == learned.url and it.peer == peer.cachedAddr)

proc session(root: string, private, refuse, disabled: bool): CpsVoidFuture {.cps.} =
  let inactive = private or disabled
  let a = trackerFixture("a", 17)
  let b = trackerFixture("b", 29)
  services = [a, b]
  b.rejectSuggestion = refuse
  let left = fixture(root / "left", a, private, false, not disabled)
  let right = fixture(root / "right", b, private, true, not disabled)
  doAssert left.peerId != right.peerId
  doAssert left.metainfo.info.infoHash == right.metainfo.info.infoHash
  let first = serve(a, left, right, if inactive: 2 else: 4)
  let second = serve(b, right, left, if inactive: 2 elif refuse: 3 else: 4)
  let l = left.start()
  let r = right.start()
  try:
    while not left.working(a) or not right.working(b):
      checkStarted(left, a, l, first)
      checkStarted(right, b, r, second)
      await cpsSleep(5)
    doAssert a.calls == @["own started"] and b.calls == @["own started"]
    let dialed = await left.addPeer("127.0.0.1", right.config.listenPort, srcTracker)
    doAssert dialed
    let incoming = await right.listener.accept()
    let endpoint = incoming.peerEndpoint()
    right.handleIncomingPeer(incoming.AsyncStream, endpoint.ip, endpoint.port)
    while left.connected() == nil or right.connected() == nil: await cpsSleep(5)
    if inactive:
      for tc in [left, right]:
        doAssert tc.connected().extensions.remoteId(ExtLtTrackers) == 0
        doAssert tc.connected().extensions.trackerHash.len == 0
        doAssert tc.texCandidates.len == 0 and tc.texPublic.len == 0
        let stats = tc.trackerExchangeStats()
        doAssert not stats.available and stats.negotiatedPeers == 0
        doAssert stats.messagesSent == 0 and stats.messagesReceived == 0
    else:
      while a.calls.len < 2 or b.calls.len < 2: await cpsSleep(5)
      doAssert a.calls[1] == "learned started" and b.calls[1] == "learned started"
      # Both requests reached the right services, but neither response
      # has arrived. A received URL must not be forwarded yet.
      doAssert left.texPublic == @[a.url] and right.texPublic == @[b.url]
      doAssert left.texCandidates == @[b.url] and right.texCandidates == @[a.url]
      a.gate.complete()
      b.gate.complete()
      while not left.sentUpdate or not right.sentUpdate or not right.working(a) or
          left.trackerRuntime.getOrDefault(b.url).status != (if refuse: "error" else: "working"):
        await cpsSleep(5)
      checkExchange(left, a, b)
      checkExchange(right, b, a)
  finally:
    left.stop()
    right.stop()
    if not a.gate.finished: a.gate.complete()
    if not b.gate.finished: b.gate.complete()
    await waitAll(l, r)
    await waitAllOrTimeout([first, second], 500)
    left.config.sharedListener.close()
    right.config.sharedListener.close()
    a.socket.close()
    b.socket.close()
    services = default(typeof(services))
  l.read()
  r.read()
  doAssert first.finished and second.finished, $a.calls & " / " & $b.calls
  first.read()
  second.read()
  for tr in [a, b]:
    doAssert tr.calls.count("own stopped") == 1
    doAssert tr.calls.count("learned stopped") == ord(not inactive and not tr.rejectSuggestion)

proc checkIndependent(tc: TorrentClient, learned: TrackerFixture) =
  let stats = tc.trackerExchangeStats()
  doAssert stats.messagesReceived == 1 and stats.urlsReceived == 2
  doAssert stats.urlsAccepted == 1 and stats.urlsRejected == 1
  doAssert stats.successfulUrls == 1 and tc.trackerExchangeVerified(learned.url)
  doAssert stats.recent.anyIt(it.action == "rejected" and it.count == 1 and it.url == "")
  doAssert tc.trackerContributor(learned.url) == tc.connected().cachedAddr

proc probe(root: string): CpsVoidFuture {.cps.} =
  # Optional peer is a separate implementation (tests/gui/loopback_tex.py).
  # It knows only the second tracker and learns the first on the wire.
  let a = trackerFixture("a", 17)
  let b = trackerFixture("b", 29)
  services = [a, b]
  let tc = fixture(root, a, false, false)
  let first = serve(a, tc, nil, 2)
  let second = serve(b, nil, tc, 2)
  b.gate.complete()
  let live = tc.start()
  try:
    while not tc.working(a):
      checkStarted(tc, a, live, first)
      await cpsSleep(5)
    echo "CPS_TEX_PROBE ", tc.config.listenPort, " ", tc.metainfo.info.infoHashHex, " ", a.url, " ", b.url
    stdout.flushFile()
    let incoming = await tc.listener.accept()
    let ep = incoming.peerEndpoint()
    tc.handleIncomingPeer(incoming.AsyncStream, ep.ip, ep.port)
    while not tc.working(b):
      checkStarted(tc, b, live, second)
      await cpsSleep(5)
    doAssert tc.texCandidates == @[b.url] and b.url in tc.texVerified
    doAssert tc.trackerTiers == @[@[a.url]]
    checkIndependent(tc, b)
    echo "VERIFIED ", b.url
    stdout.flushFile()
    while tc.connected() != nil: await cpsSleep(5)
  finally:
    tc.stop()
    await live
    await waitAllOrTimeout([first, second], 500)
    tc.config.sharedListener.close()
    a.socket.close()
    b.socket.close()
    services = default(typeof(services))
  doAssert first.finished and second.finished, $a.calls & " / " & $b.calls
  first.read()
  second.read()
  doAssert a.calls == @["own started", "own stopped"]
  doAssert b.calls == @["learned started", "learned stopped"]
  echo "PASS: independent peer supplied a verified tracker"

proc main() =
  let root = createTempDir("cps-tex-", "")
  defer: removeDir(root)
  if paramCount() == 1 and paramStr(1) == "--probe":
    let task = withTimeout(probe(root), 25_000)
    runCps(task)
    task.read()
    return
  for mode in ["success", "refused", "private", "disabled"]:
    let task = withTimeout(session(root / mode, mode == "private", mode == "refused",
                                   mode == "disabled"), 12_000)
    runCps(task)
    task.read()
    echo "PASS: two loopback clients with separate tracker tiers — ", mode

main()
