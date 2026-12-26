## All sockets and destinations stay on loopback. "localhost" must arrive
## at each proxy as a hostname, even when the proxy is bound to an IP.
include cps/bittorrent/client
import cps/io/buffered
import cps/bittorrent/private/verified_https
import std/[base64, importutils]
from std/posix import getsockname

proc runChecked(task: CpsVoidFuture) =
  let timed = withTimeout(task, 6500)
  runCps(timed)
  timed.read()

proc localAddress(sock: UdpSocket): string =
  var sa: Sockaddr_storage
  var length = sizeof(sa).SockLen
  doAssert getsockname(sock.fd, cast[ptr SockAddr](addr sa), addr length) == 0
  extractEndpoint(cast[ptr SockAddr](addr sa), length)[0]

proc testBinding(ip: string): CpsVoidFuture {.cps.} =
  let route = NetworkRoute(bindAddress: ip).prepareRoute()
  doAssert route.bindInterface.len > 0 and route.bindAddress == ip
  let other = if ip == "::1": "127.0.0.1" else: "::1"
  let family = if ip == "::1": AF_INET6 else: AF_INET
  let sibling = if ip == "::1": AF_INET else: AF_INET6
  let literal = await route.resolveRouted(ip, family)
  let mismatched = await route.resolveRouted(other, family)
  let unavailable = await route.resolveRouted(other, sibling)
  doAssert literal == @[ip] and mismatched.len == 0 and unavailable.len == 0
  let byInterface = NetworkRoute(bindInterface: route.bindInterface).prepareRoute()
  doAssert byInterface.bindAddress == "127.0.0.1"
  var cfg = defaultConfig()
  cfg.route = route
  let client = newMagnetClient(default(array[20, byte]), @[], config = cfg)
  doAssert not client.queuePeerIfNeeded(other, 8701, srcManual)
  let queued = await client.addPeer(other, 8701, srcManual)
  doAssert not queued and client.halfOpenCount == 0
  doAssert client.queuePeerIfNeeded(ip, 8701, srcManual)
  let listener = route.openRouteListener(0)
  route.checkListener(listener)
  let outbound = await route.routedTcpConnect(ip, listener.localPort)
  let inbound = await listener.accept()
  doAssert inbound.peerEndpoint().ip == ip
  inbound.close()
  outbound.close()
  listener.close()
  let dht = newDhtService(route = route)
  doAssert dht.setupDhtSocket()
  doAssert dht.dhtSock.localAddress == ip
  dht.dhtSock.close()
  let left = newUtpManager(route = route)
  let right = newUtpManager(route = route)
  doAssert left.udpSock.localAddress == ip
  left.start()
  right.start()
  let dial = await left.utpConnect(ip, right.port)
  let accepted = await right.utpAccept()
  doAssert accepted.remoteIp == ip
  dial.close()
  accepted.close()
  left.close()
  right.close()

proc badRoutes() =
  doAssert announceToScrapeUrl("http://announce.local/announce?key=announce") ==
    "http://announce.local/scrape?key=announce"
  var invalidScrape = false
  try: discard announceToScrapeUrl("http://announce.local/path?key=announce")
  except TrackerError: invalidScrape = true
  doAssert invalidScrape
  for bad in [NetworkRoute(bindInterface: "not-an-interface"),
              NetworkRoute(bindAddress: "0.0.0.0"),
              NetworkRoute(proxyKind: pkSocks5, proxyHost: "127.0.0.1", proxyPort: 1080,
                           proxyUsername: "test"),
              NetworkRoute(proxyKind: pkHttpConnect, proxyHost: "user:pass@localhost", proxyPort: 80)]:
    var rejected = false
    try: bad.validateRoute()
    except RouteError: rejected = true
    doAssert rejected
  let proxy = NetworkRoute(proxyKind: pkHttpConnect, proxyHost: "127.0.0.1", proxyPort: 8080,
                           bindAddress: "127.0.0.1").prepareRoute()
  var cfg = defaultConfig()
  cfg.route = proxy
  let tc = newMagnetClient(default(array[20, byte]), @[], config = cfg)
  doAssert not tc.config.enableUtp and not tc.config.enableLsd and not tc.dhtEnabled
  doAssert tc.queuePeerIfNeeded("::1", 8701, srcManual)
  doAssert not tc.config.enableHolepunch and tc.config.listenPort == 0
  doAssert not tc.dht.setupDhtSocket()
  doAssert tc.trackerParams().route == proxy
  var rejected = false
  try: discard proxy.openRouteListener(0)
  except RouteError: rejected = true
  doAssert rejected
  let bound = NetworkRoute(bindAddress: "127.0.0.1").prepareRoute()
  let loopback = NetworkRoute(bindInterface: bound.bindInterface).prepareRoute()
  doAssert loopback.bindInterface == bound.bindInterface
  let wrong = tcpListen("::1", 0, domain = AF_INET6)
  rejected = false
  try: bound.checkListener(wrong)
  except RouteError: rejected = true
  wrong.close()
  doAssert rejected

proc proxyFor(server: TcpListener, kind: ProxyKind, auth = true): NetworkRoute =
  result = NetworkRoute(proxyKind: kind, proxyHost: "127.0.0.1", proxyPort: server.localPort,
                        bindAddress: "127.0.0.1")
  if auth:
    result.proxyUsername = "fixture"
    result.proxyPassword = "sample"

proc negotiate(server: TcpListener, kind: ProxyKind, target: string,
               port: int, auth: bool, extra: string = "",
               source: string = "127.0.0.1"): CpsFuture[TcpStream] {.cps.} =
  let sock = await server.accept()
  doAssert sock.peerEndpoint().ip == source
  let reader = newBufferedReader(sock.AsyncStream, 2048)
  if kind == pkHttpConnect:
    let authority = (if ':' in target: "[" & target & "]" else: target) & ":" & $port
    let connect = await reader.readLine("\r\n")
    doAssert connect == "CONNECT " & authority & " HTTP/1.1"
    let host = await reader.readLine("\r\n")
    doAssert host == "Host: " & authority
    if auth:
      let header = await reader.readLine("\r\n")
      doAssert header == "Proxy-Authorization: Basic " & base64.encode("fixture:sample")
    let endHeaders = await reader.readLine("\r\n")
    doAssert endHeaders == ""
    await sock.write("HTTP/1.1 200 Connection established\r\n\r\n" & extra)
  else:
    let greeting = await reader.readExact(3)
    let methodByte = if auth: "\x02" else: "\x00"
    doAssert greeting == "\x05\x01" & methodByte
    await sock.write("\x05" & methodByte)
    if auth:
      let credentials = await reader.readExact(16)
      doAssert credentials == "\x01\x07fixture\x06sample"
      await sock.write("\x01\x00")
    let encoded = case target
      of "127.0.0.1": "\x01\x7f\0\0\1"
      of "::1": "\x04" & newString(15) & "\1"
      else: "\x03" & char(target.len) & target
    let connect = await reader.readExact(5 + encoded.len)
    doAssert connect == "\x05\x01\x00" & encoded & char(port shr 8) & char(port and 255)
    await sock.write("\x05\x00\x00\x03\x05local\x12\x34" & extra)
  return sock

proc loopbackAnswers() =
  # Local answers for both families. The service listens only on IPv6.
  privateAccess(DnsCache)
  let cache = getDnsCache()
  type Entry = typeof(cache.entries.getOrDefault(""))
  privateAccess(Entry)
  for family in [AF_INET, AF_INET6]:
    let ip = if family == AF_INET: "127.0.0.1" else: "::1"
    cache.entries["localhost:" & $family.int] =
      Entry(addresses: @[ip], expireTime: epochTime() + 60.0, family: family)

proc testNameFallback(): CpsVoidFuture {.cps.} =
  loopbackAnswers()
  defer: clearDnsCache()
  let server = tcpListen("::1", 0, domain = AF_INET6)
  defer: server.close()
  let bound = NetworkRoute(bindAddress: "127.0.0.1")
  let wrongFamily = bound.routedTcpConnect("::1", server.localPort)
  await waitAll([wrongFamily])
  doAssert wrongFamily.hasError
  let direct = await openWebSeedConn("http://localhost:" & $server.localPort & "/seed")
  let peer = await server.accept()
  doAssert peer.peerEndpoint().ip == "::1"
  peer.close()
  direct.close()
  for kind in [pkHttpConnect, pkSocks5]:
    let route = NetworkRoute(proxyHost: "localhost", proxyPort: server.localPort,
                             proxyKind: kind)
    let negotiation = server.negotiate(kind, "origin.invalid", 4321, false, source = "::1")
    let tunnel = await route.routedTcpConnect("origin.invalid", 4321)
    let remote = await negotiation
    remote.close()
    tunnel.close()

proc testTunnels(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  for host in ["localhost", "127.0.0.1", "::1"]:
    let auth = host != "::1"
    let route = server.proxyFor(kind, auth)
    let exchange = server.negotiate(kind, host, 4321, auth, "greeting")
    let tunnel = await route.routedTcpConnect(host, 4321)
    let peer = await exchange
    let greeting = await readExactRaw(tunnel.AsyncStream, 8)
    doAssert greeting == "greeting"
    tunnel.close()
    peer.close()
  server.close()

proc serveHttp(server: TcpListener, kind: ProxyKind, path: string): CpsVoidFuture {.cps.} =
  let stream = await server.negotiate(kind, "localhost", 81, true)
  let reader = newBufferedReader(stream.AsyncStream, 2048)
  let line = await reader.readLine("\r\n")
  doAssert line.startsWith("GET /" & path)
  if path == "announce":
    doAssert "&port=0&" in line and "&ipv6=" notin line
  var host = false
  while true:
    let header = await reader.readLine("\r\n")
    if header.len == 0: break
    if header == "Host: localhost:81": host = true
    doAssert "Proxy-Authorization" notin header
  doAssert host
  if path == "piece":
    await stream.write("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\n\r\ndata")
  else:
    let body = if path == "announce": "d8:intervali300e5:peers0:e"
               else: "d5:filesd20:" & newString(20) & "d8:completei17eeee"
    await stream.write("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " &
                       $body.len & "\r\n\r\n" & body)
  stream.close()

proc testHttp(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let route = server.proxyFor(kind)
  let url = "http://localhost:81/announce"
  let params = AnnounceParams(port: 4000, ipv6: "::1", route: route)
  let announcing = server.serveHttp(kind, "announce")
  let status = await announce(url, params)
  doAssert status.interval == 300
  await announcing
  let scraping = server.serveHttp(kind, "scrape")
  let stats = await scrape(url, params.infoHash, route)
  doAssert stats.complete == 17
  await scraping
  let webStart = server.serveHttp(kind, "announce")
  let webReply = await httpAnnounce(url, params)
  doAssert webReply.interval == 300
  await webStart
  let webStats = server.serveHttp(kind, "scrape")
  let counts = await httpScrape(url, params.infoHash, route = route)
  doAssert counts.complete == 17
  await webStats
  let seeding = server.serveHttp(kind, "piece")
  let data = await httpRangeRequest("http://localhost:81/piece", 0, 3, route)
  doAssert data == "data"
  await seeding
  let disabled = announce("udp://127.0.0.1:80/announce", params)
  await waitAll([disabled])
  doAssert disabled.hasError and "proxy" in disabled.getError().msg
  server.close()

proc readGet(sock: TcpStream, prefix: string, range: string = ""): CpsVoidFuture {.cps.} =
  let reader = newBufferedReader(sock.AsyncStream, 2048)
  let line = await reader.readLine("\r\n")
  doAssert line.startsWith("GET " & prefix), line
  doAssert line.count("info_hash=") <= 1 and line.count("port=") <= 1
  var foundRange = ""
  var clients: seq[string]
  while true:
    let header = await reader.readLine("\r\n")
    if header.len == 0: break
    doAssert "Proxy-Authorization" notin header
    if header.startsWith("Range: "): foundRange = header[7..^1]
    if header.startsWith("User-Agent: "): clients.add(header[12..^1])
  doAssert foundRange == range
  if "info_hash=" in line:
    doAssert clients == @[ClientIdentification]

proc redirect(sock: TcpStream, location: string): CpsVoidFuture {.cps.} =
  await sock.write("HTTP/1.1 308 Permanent Redirect\r\nLocation: " & location &
                   "\r\nContent-Length: 0\r\n\r\n")
  # A redirect with an empty body must not block waiting for server EOF.
  let eof = await sock.read(1)
  doAssert eof.len == 0
  sock.close()

proc testRedirects(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let target = tcpListen("127.0.0.1", 0)
  let unexpected = target.accept()
  let route = server.proxyFor(kind)
  let url = "http://localhost:81/path/announce"
  let prefix = "http://127.0.0.1:" & $target.localPort
  let params = AnnounceParams(port: 4000, ipv6: "::1", route: route)
  let announcing = announce(url, params)
  let first = await server.negotiate(kind, "localhost", 81, true)
  await first.readGet("/path/announce?")
  await first.redirect("../announce?key=a%2Bb&info_hash=copy&port=4000")
  let second = await server.negotiate(kind, "localhost", 81, true)
  await second.readGet("/announce?key=a%2Bb&info_hash=")
  await second.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nd8:intervali250e5:peers0:e")
  second.close()
  let status = await announcing
  doAssert status.interval == 250
  let scraping = scrape(url, params.infoHash, route)
  let third = await server.negotiate(kind, "localhost", 81, true)
  await third.readGet("/path/scrape?info_hash=")
  await third.redirect(prefix & "/stats?key=announce")
  let fourth = await server.negotiate(kind, "127.0.0.1", target.localPort, true)
  await fourth.readGet("/stats?key=announce&info_hash=")
  await fourth.write("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nd5:filesd20:" &
                     newString(20) & "d8:completei17eeee")
  fourth.close()
  let stats = await scraping
  doAssert stats.complete == 17
  let seeding = httpRangeRequest("http://localhost:81/piece", 3, 5, route)
  let fifth = await server.negotiate(kind, "localhost", 81, true)
  await fifth.readGet("/piece ", "bytes=3-5")
  await fifth.redirect(prefix & "/file?token=abc#ignored")
  let sixth = await server.negotiate(kind, "127.0.0.1", target.localPort, true)
  await sixth.readGet("/file?token=abc ", "bytes=3-5")
  await sixth.write("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-5/6\r\nContent-Length: 3\r\n\r\nabc")
  let data = await seeding
  doAssert data == "abc" and not unexpected.finished
  sixth.close()
  let cycling = announce(url, params)
  for i in 0 .. 5:
    let hop = await server.negotiate(kind, "localhost", 81, true)
    await hop.readGet("/")
    await hop.redirect("/cycle/" & $(i mod 2))
  await waitAll([cycling])
  doAssert cycling.hasError and "Too many HTTP redirects" in cycling.getError().msg
  target.close()
  server.close()

proc testStopRedirect(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let route = server.proxyFor(kind)
  let url = "http://localhost:81/data"
  let opening = openWebSeedConn(url, route)
  let first = await server.negotiate(kind, "localhost", 81, true)
  let conn = await opening
  let request = conn.fetchRange(url, 0, 3)
  await first.readGet("/data ", "bytes=0-3")
  await first.redirect("/alternate")
  let second = await server.accept()
  discard await second.read(1024)
  conn.close()
  let eof = await second.read(1)
  await waitAll([request])
  doAssert request.hasError and eof.len == 0
  second.close()
  let never = server.accept()
  let untrusted = AnnounceParams(route: route, publicEndpointsOnly: true)
  let blocked = announce(url, untrusted)
  await waitAll([blocked])
  doAssert blocked.hasError and "proxy" in blocked.getError().msg and not never.finished
  let wrong = announce("wss://localhost:81/announce", AnnounceParams(route: route))
  await waitAll([wrong])
  doAssert wrong.hasError and "Unsupported" in wrong.getError().msg and not never.finished
  server.close()

proc testNoIncoming(ip: string, utp: bool): CpsVoidFuture {.cps.} =
  let route = NetworkRoute(bindAddress: ip).prepareRoute()
  # A separate owner keeps TCP busy at startup. The client must neither
  # fail this bound route nor silently allocate another TCP port.
  let occupied = route.openRouteListener(0)
  let port = occupied.localPort()
  let cfg = ClientConfig(route: route, listenPort: port.uint16, maxPeers: 4,
    disableIncomingPeers: true, enableUtp: utp, enableHolepunch: utp)
  let transfer = newMagnetClient(default(array[20, byte]), @[], config = cfg)
  let running = transfer.start()
  let started = await transfer.events.recv()
  doAssert started.kind == cekStarted
  await cpsSleep(20)
  doAssert transfer.state == csDownloading and transfer.listener == nil and transfer.natMgr == nil
  doAssert transfer.config.listenPort.int == (if utp: port else: 0)
  doAssert transfer.trackerParams().port == transfer.config.listenPort
  if utp:
    let manager = transfer.utpMgr
    doAssert manager != nil and manager.port == port and manager.udpSock.localAddress == ip
    let other = newUtpManager(route = route)
    other.start()
    let rejected = other.utpConnect(ip, port, timeoutMs = 120)
    await waitAll([rejected])
    doAssert rejected.hasError and manager.connectionCount == 0
    let dial = await manager.utpConnect(ip, other.port)
    let accepted = await other.utpAccept()
    doAssert accepted.remotePort == port
    dial.close()
    accepted.close()
    other.close()
  else:
    doAssert transfer.utpMgr == nil
  transfer.stop()
  await running
  doAssert transfer.state == csStopped and not occupied.closed
  occupied.close()

proc testProxiedStartup(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  var cfg = defaultConfig()
  cfg.route = server.proxyFor(kind)
  cfg.enableTrackerScrape = false
  cfg.enableTrackerExchange = true
  let transfer = newMagnetClient(default(array[20, byte]),
    @["http://localhost:81/announce"], config = cfg)
  let starting = server.serveHttp(kind, "announce")
  let running = transfer.start()
  await starting
  while true:
    let update = await transfer.events.recv()
    doAssert update.kind notin {cekError, cekStopped}
    if update.kind == cekTrackerResponse: break
  doAssert transfer.listener == nil and transfer.utpMgr == nil
  doAssert transfer.natMgr == nil and transfer.lsdSock == nil and transfer.dht.dhtSock == nil
  doAssert transfer.localIpv6.len == 0 and not transfer.canExchangeTrackers()
  let stopping = server.serveHttp(kind, "announce")
  transfer.stop()
  await stopping
  await running
  doAssert transfer.state == csStopped
  server.close()

proc testPeer(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let target = tcpListen("127.0.0.1", 0)
  let unexpected = target.accept()
  var cfg = defaultConfig()
  cfg.route = server.proxyFor(kind)
  cfg.encryptionMode = emPreferPlaintext
  let hash = default(array[20, byte])
  let tc = newMagnetClient(hash, @[], config = cfg)
  tc.state = csDownloading
  let proxy = server.negotiate(kind, "127.0.0.1", target.localPort, true)
  let started = await tc.addPeer("127.0.0.1", target.localPort.uint16, srcTracker)
  doAssert started
  let tunnel = await proxy
  let request = await readExactRaw(tunnel.AsyncStream, HandshakeLength)
  doAssert decodeHandshake(request).infoHash == hash
  await tunnel.write(encodeHandshake(hash, generatePeerId(), supportExtensions = false))
  let hello = await tc.peerEvents.recv()
  doAssert hello.kind == pekHandshake
  let connected = await tc.peerEvents.recv()
  doAssert connected.kind == pekConnected and not unexpected.finished
  tc.stop()
  tc.releaseTransfers()
  tc.releaseNetwork()
  tunnel.close()
  target.close()
  server.close()

proc testRejection(kind: ProxyKind): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let route = server.proxyFor(kind)
  let target = tcpListen("127.0.0.1", 0)
  let unexpected = target.accept()
  for reject in [false, true]:
    let task = route.routedTcpConnect("127.0.0.1", target.localPort)
    let proxy = await server.accept()
    let request = await proxy.read(1024)
    doAssert request.len > 0
    if reject:
      if kind == pkSocks5: await proxy.write("\x05\xff")
      else: await proxy.write("HTTP/1.1 407 Proxy authentication required\r\n\r\n")
    else:
      task.cancel()
    let eof = await proxy.read(1)
    await waitAll([task])
    doAssert task.hasError and not unexpected.finished and eof == ""
    doAssert route.proxyPassword notin task.getError().msg
    proxy.close()
  server.close()
  target.close()

proc testHttps(kind: ProxyKind): CpsVoidFuture {.cps.} =
  # A proxy neither terminates TLS nor sees the GET. Stop after the first
  # TLS record to keep these fixtures independent of OS trust settings.
  let server = tcpListen("127.0.0.1", 0)
  let route = server.proxyFor(kind)
  let tracker = announce("HTTPS://localhost:443/announce", AnnounceParams(route: route))
  if not SupportsVerifiedHttps:
    let unexpected = server.accept()
    let disabled = openWebSeedConn("https://localhost:443/seed", route)
    await waitAll([tracker])
    await waitAll([disabled])
    doAssert tracker.hasError and "Upgrade cps-tls" in tracker.getError().msg
    doAssert disabled.hasError and "Upgrade cps-tls" in disabled.getError().msg
    doAssert not unexpected.finished
    server.close()
    return
  let first = await server.negotiate(kind, "localhost", 443, true)
  let hello = await first.read(1)
  doAssert hello == "\x16"
  first.close()
  await waitAll([tracker])
  doAssert tracker.hasError
  let seed = openWebSeedConn("https://localhost:443/seed", route)
  let second = await server.negotiate(kind, "localhost", 443, true)
  let start = await second.read(1)
  doAssert start == "\x16"
  second.close()
  await waitAll([seed])
  doAssert seed.hasError
  server.close()

proc testUdpTracker(): CpsVoidFuture {.cps.} =
  let server = newUdpSocket()
  server.bindAddr("127.0.0.1", 0)
  let route = NetworkRoute(bindAddress: "127.0.0.1")
  let url = "udp://127.0.0.1:" & $server.localPort & "/announce"
  let pending = announce(url, AnnounceParams(port: 4000, route: route))
  let connect = await server.recvFrom()
  doAssert connect.address == "127.0.0.1"
  var challenge = newString(4) & connect.data[12..15]
  challenge.writeUint64BE(123)
  await server.sendToAddr(challenge, connect.address, connect.port)
  let request = await server.recvFrom()
  doAssert request.port == connect.port and readUint16BE(request.data, 96) == 4000
  var reply = request.data[8..15]
  reply.writeUint32BE(120)
  reply.add(newString(8))
  await server.sendToAddr(reply, request.address, request.port)
  let update = await pending
  doAssert update.interval == 120
  server.close()

discard getEventLoop()
when defined(testRoutesMt):
  let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
badRoutes()
echo "PASS: missing interfaces, proxy credentials and mismatched listeners fail closed"
for ip in ["127.0.0.1", "::1"]:
  runChecked(testBinding(ip))
  echo "PASS: bound TCP, uTP and DHT ", ip
  for utp in [false, true]:
    runChecked(testNoIncoming(ip, utp))
  echo "PASS: standalone transfer starts with TCP occupied, inbound off, with and without uTP ", ip
runChecked(testUdpTracker())
echo "PASS: bound UDP tracker keeps its source address and port"
runChecked(testNameFallback())
echo "PASS: direct web seeds and unbound proxies can use IPv6 after a failed IPv4 address"
for kind in [pkHttpConnect, pkSocks5]:
  runChecked(testTunnels(kind))
  runChecked(testHttp(kind))
  echo "PASS: proxy DNS, authentication, coalesced payload, announce, scrape and web seed ", kind
  runChecked(testRedirects(kind))
  runChecked(testStopRedirect(kind))
  runChecked(testProxiedStartup(kind))
  echo "PASS: routed redirects, cancellation, proxy startup and tracker exchange restrictions ", kind
  runChecked(testPeer(kind))
  runChecked(testRejection(kind))
  runChecked(testHttps(kind))
  echo "PASS: peer handshake, reject, cancel and TLS over ", kind
when defined(testRoutesMt): shutdownMtRuntime(mt)
