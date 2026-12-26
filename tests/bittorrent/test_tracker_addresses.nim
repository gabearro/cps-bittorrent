## No public DNS or tracker traffic. Test lookup futures stand in for
## positive, negative, and stalled A/AAAA replies. All sockets use loopback.
include cps/bittorrent/tracker
import cps/io/timeouts
when defined(testTrackerMt):
  import cps/mt/mtruntime

proc literal(host: string): AddressLookup =
  completedFuture(@[host])

proc missing(): AddressLookup =
  failedFuture[seq[string]](newException(TrackerError, "no address"))

proc checked(task: CpsVoidFuture) =
  let timed = withTimeout(task, 4500)
  runCps(timed)
  timed.read()

proc pendingDns(): CpsVoidFuture {.cps.} =
  let stop = newCpsVoidFuture()
  let a = newCpsFuture[seq[string]]()
  let aaaa = newCpsFuture[seq[string]]()
  let task = connectAddresses(a, aaaa, 1, false, stop)
  stop.complete()
  await waitAll([task])
  doAssert task.hasError and a.isCancelled and aaaa.isCancelled
  let none = connectAddresses(missing(), missing(), 1, false, nil)
  await waitAll([none])
  doAssert none.hasError and "no address" in none.getError().msg

proc tcpFallback(host: string, family: Domain): CpsVoidFuture {.cps.} =
  let server = tcpListen(host, 0, domain = family)
  let stalled = newCpsFuture[seq[string]]()
  let lookup = literal(host)
  let v4 = if family == AF_INET: lookup else: stalled
  let v6 = if family == AF_INET6: lookup else: stalled
  let ep = await connectAddresses(v4, v6, server.localPort, false, nil)
  doAssert ep.ip == host and stalled.isCancelled
  let peer = await server.accept()
  ep.close()
  peer.close()
  if family == AF_INET:
    let next = completedFuture(@["127.0.0.2", host])
    let another = await connectAddresses(next, missing(), server.localPort, false, nil)
    doAssert another.ip == host
    let accepted = await server.accept()
    accepted.close()
    another.close()
  server.close()

proc remapped(): AnnounceParams =
  # Stand in for a public route on IPv4. Both actual transports stay on loopback.
  result = AnnounceParams(port: 6881, ipv6: "2001:db8::1")
  result.resolvePort = proc(ip: string): uint16 {.gcsafe.} =
    if ip == "127.0.0.1": 16881'u16 else: 6881'u16

proc mockHttp(server: TcpListener, authority: string): CpsVoidFuture {.cps.} =
  for path in ["announce", "scrape"]:
    let conn = await server.accept()
    let stream = conn.AsyncStream
    let reader = newBufferedReader(stream, 4096)
    let request = await reader.readLine("\r\n")
    doAssert request.startsWith("GET /" & path & "?key=fixture&info_hash=")
    if path == "announce":
      if authority.startsWith("["):
        doAssert "&port=6881&" in request and "&ipv6=" in request
      else:
        doAssert "&port=16881&" in request and "&ipv6=" notin request
    let host = await reader.readLine("\r\n")
    doAssert host == "Host: " & authority, host
    while true:
      let header = await reader.readLine("\r\n")
      if header.len == 0: break
    let observed = if authority.startsWith("["): "16:" & newString(15) & char(1)
                   else: "4:\x7f\x00\x00\x01"
    let body = if path == "announce": "d11:external ip" & observed & "8:intervali300e5:peers0:e"
               else: "d5:filesd20:" & newString(20) & "d8:completei17eeee"
    await stream.write("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: " &
      $body.len & "\r\n\r\n" & body)
    stream.close()
  server.close()

proc httpRequests(host: string, family: Domain): CpsVoidFuture {.cps.} =
  let server = tcpListen(host, 0, domain = family)
  let name = if family == AF_INET: host else: "[" & host & "]"
  let authority = name & ":" & $server.localPort
  let url = "http://" & authority & "/announce?key=fixture"
  let serving = mockHttp(server, authority)
  let response = await announce(url, remapped())
  doAssert response.interval == 300 and response.externalIp == host
  let stats = await scrape(url, default(array[20, byte]))
  doAssert stats.complete == 17
  await serving

proc udpServer(host: string, family: Domain): UdpSocket =
  result = newUdpSocket(family)
  result.bindAddr(host, 0)

proc unrelatedReplies(server: UdpSocket, req: Datagram): CpsVoidFuture {.cps.} =
  # A correctly tagged error from a different port, a delayed transaction,
  # a different action, and two truncated packets all precede the real reply.
  let other = udpServer(req.address, server.domain)
  let txn = req.data[12..15]
  let err = "\x00\x00\x00\x03" & txn & "wrong port"
  await other.sendToAddr(err, req.address, req.port)
  other.close()
  var old = "\x00\x00\x00\x03"
  old.writeUint32BE(readUint32BE(txn, 0) - 1'u32)
  await server.sendToAddr(old & "stale transaction", req.address, req.port)
  let otherAction = if req.data[11] == '\0': '\x01' else: '\0'
  let wrong = "\x00\x00\x00" & otherAction & txn & newString(12)
  await server.sendToAddr(wrong, req.address, req.port)
  await server.sendToAddr("short", req.address, req.port)
  await server.sendToAddr(req.data[8..15], req.address, req.port)

proc replyConnect(server: UdpSocket, noisy = false): CpsVoidFuture {.cps.} =
  let connect = await server.recvFrom()
  doAssert connect.data.len == 16 and readUint32BE(connect.data, 8) == 0
  if noisy: await server.unrelatedReplies(connect)
  var response = newString(4) & connect.data[12..15]
  response.writeUint64BE(123'u64)
  await server.sendToAddr(response, connect.address, connect.port)

const target = "/%2Fannounce?key=%2b&key=" & repeat('x', 510)

proc mockUdp(server: UdpSocket, ipv6: bool): CpsVoidFuture {.cps.} =
  for action in 1..2:
    await server.replyConnect(noisy = true)
    let req = await server.recvFrom()
    doAssert readUint64BE(req.data, 0) == 123 and readUint32BE(req.data, 8) == action.uint32
    await server.unrelatedReplies(req)
    var reply = req.data[8..15]
    if action == 1:
      doAssert readUint16BE(req.data, 96) == (if ipv6: 6881 else: 16881)
      doAssert req.data[98..^1] == "\x02\xff" & target[0..<255] &
        "\x02\xff" & target[255..<510] & "\x02" & char(target.len - 510) & target[510..^1]
      reply.writeUint32BE(120'u32)
      reply.writeUint32BE(1'u32)
      reply.writeUint32BE(2'u32)
      if ipv6:
        reply.add(newString(15) & char(1))
      else:
        reply.add("\x7f\x00\x00\x01")
      reply.add("\x1a\xe1")
    else:
      doAssert req.data.len == 36  # URLData is not a scrape extension.
      reply.writeUint32BE(10'u32)
      reply.writeUint32BE(12'u32)
      reply.writeUint32BE(5'u32)
    await server.sendToAddr(reply, req.address, req.port)

proc udpRequests(host: string, family: Domain, literal = ""): CpsVoidFuture {.cps.} =
  let server = udpServer(host, family)
  let serving = mockUdp(server, family == AF_INET6)
  let name = if literal.len > 0: "[" & literal & "]"
             elif family == AF_INET: host else: "[" & host & "]"
  let url = "udp://" & name & ":" & $server.localPort & target & "#ignore"
  let response = await announce(url, remapped())
  doAssert response.interval == 120 and response.peers.len == 1
  doAssert response.peers[0].ip == host and response.peers[0].port == 6881
  let stats = await scrape(url, default(array[20, byte]))
  doAssert stats.complete == 10 and stats.downloaded == 12 and stats.incomplete == 5
  await serving
  server.close()

proc rejectRequest[T](server: UdpSocket, action: uint32, task: CpsFuture[T]): CpsVoidFuture {.cps.} =
  if action != UdpConnectAction: await server.replyConnect()
  let req = await server.recvFrom()
  doAssert readUint32BE(req.data, 8) == action
  let prefix = "\x00\x00\x00\x03" & req.data[12..15]
  let message = if action == UdpScrapeAction: "" else: "denied"
  await server.sendToAddr(prefix & message, req.address, req.port)
  await waitAll([task])
  let expected = if message.len == 0: "unknown error" else: message
  doAssert task.hasError and "UDP tracker error: " & expected in task.getError().msg

proc udpErrors(): CpsVoidFuture {.cps.} =
  let server = udpServer("127.0.0.1", AF_INET)
  let url = "udp://127.0.0.1:" & $server.localPort
  await server.rejectRequest(UdpConnectAction, announce(url, remapped()))
  await server.rejectRequest(UdpAnnounceAction, announce(url, remapped()))
  await server.rejectRequest(UdpScrapeAction, scrape(url, default(array[20, byte])))
  server.close()

proc udpDeadline(): CpsVoidFuture {.cps.} =
  let server = udpServer("127.0.0.1", AF_INET)
  let sock = udpServer("127.0.0.1", AF_INET)
  let request = newString(16)
  let pending = sock.requestTrackerPacket(request, "127.0.0.1", server.localPort, nil, 90)
  let req = await server.recvFrom()
  # A continuous trickle of stale traffic must not extend an attempt.
  for i in 0..<40:
    if pending.finished: break
    await server.sendToAddr("stale", req.address, req.port)
    await cpsSleep(10)
  doAssert pending.finished and pending.hasError and "timed out" in pending.getError().msg
  # A timed-out read must relinquish the socket for a retransmission.
  var announce = newString(16)
  announce[11] = '\x01'
  let retried = sock.requestTrackerPacket(announce, "127.0.0.1", server.localPort, nil, 100)
  let first = await server.recvFrom()
  let next = await server.recvFrom()
  doAssert first.data == announce and next.data == first.data
  let reply = next.data[8..15] & newString(12)
  await server.sendToAddr(reply, next.address, next.port)
  let data = await retried
  doAssert data == reply
  sock.close()
  server.close()

proc udpConnectRetry(host: string, family: Domain): CpsVoidFuture {.cps.} =
  # Exercise candidate traversal followed by another round. A second
  # loopback address is optional on macOS; a repeated address works too.
  let server = udpServer(host, family)
  var alternate = server
  var other = host
  if family == AF_INET:
    let alias = newUdpSocket(AF_INET)
    try:
      alias.bindAddr("127.0.0.2", server.localPort)
      alternate = alias
      other = "127.0.0.2"
    except CatchableError:
      alias.close()
  let lookup = completedFuture(@[host, other])
  let ipv4 = if family == AF_INET: lookup else: nil
  let ipv6 = if family == AF_INET6: lookup else: nil
  let pending = connectAddresses(ipv4, ipv6, server.localPort, true, nil)
  let first = await server.recvFrom()
  let second = await alternate.recvFrom()
  let third = await server.recvFrom()
  doAssert first.port == second.port and second.port == third.port
  doAssert first.data[12..15] != second.data[12..15] and
    second.data[12..15] != third.data[12..15] and first.data[12..15] != third.data[12..15]
  # Neither a late success nor a late refusal from a previous connect
  # may decide the current attempt, even on the same pair of endpoints.
  let late = first.data[8..15] & newString(8)
  await server.sendToAddr(late, first.address, first.port)
  if alternate != server:
    let wrong = third.data[8..15] & newString(8)
    await alternate.sendToAddr(wrong, third.address, third.port)
    alternate.close()
  let oldError = "\x00\x00\x00\x03" & second.data[12..15] & "old"
  await server.sendToAddr(oldError, second.address, second.port)
  await server.unrelatedReplies(third)
  var reply = third.data[8..15]
  reply.writeUint64BE(456'u64)
  await server.sendToAddr(reply, third.address, third.port)
  let ep = await pending
  doAssert ep.sock.localPort == first.port and ep.sock.domain == family
  doAssert ep.ip == host and ep.connectionId == 456 and ep.transaction == readUint32BE(third.data, 12)
  ep.close()
  server.close()

proc udpIndependentRequests(): CpsVoidFuture {.cps.} =
  let host = "127.0.0.1"
  let server = udpServer(host, AF_INET)
  let cancel = newCpsVoidFuture()
  let first = connectAddresses(literal(host), nil, server.localPort, true, cancel)
  let a = await server.recvFrom()
  # A bound IPv4 route must discard a socket that failed to bind the
  # first address and allocate a compatible one for the next candidate.
  let route = NetworkRoute(bindAddress: host).prepareRoute()
  let addresses = completedFuture(@["::1", host])
  let second = connectAddresses(addresses, nil, server.localPort, true, nil, route)
  let b = await server.recvFrom()
  doAssert a.port != b.port and b.address == host
  cancel.complete()
  await waitAll([first])
  doAssert first.hasError and not second.finished
  var reply = b.data[8..15]
  reply.writeUint64BE(789'u64)
  await server.sendToAddr(reply, b.address, b.port)
  let ep = await second
  doAssert ep.sock.localPort == b.port and ep.connectionId == 789
  ep.close()
  server.close()

proc udpFallback(): CpsVoidFuture {.cps.} =
  let server = udpServer("::1", AF_INET6)
  let serving = server.replyConnect()
  let ep = await connectAddresses(missing(), literal("::1"), server.localPort, true, nil)
  doAssert ep.ip == "::1" and ep.connectionId == 123
  ep.close()
  await serving
  let silent = newUdpSocket(AF_INET)
  silent.bindAddr("127.0.0.1", server.localPort)
  let second = server.replyConnect()
  let both = await connectAddresses(literal("127.0.0.1"), literal("::1"),
                                    server.localPort, true, nil)
  doAssert both.ip == "::1" and both.connectionId == 123
  both.close()
  await second
  let first = await silent.recvFrom()
  doAssert first.data.len == 16
  silent.close()
  server.close()

proc cancelUdp(): CpsVoidFuture {.cps.} =
  let server = udpServer("127.0.0.1", AF_INET)
  let stop = newCpsVoidFuture()
  let pending = connectAddresses(literal("127.0.0.1"), nil, server.localPort, true, stop)
  let packet = await server.recvFrom()
  doAssert packet.data.len == 16
  stop.complete()
  await waitAll([pending])
  doAssert pending.hasError and "cancel" in pending.getError().msg
  server.close()

proc cancelHandshake(direct = false): CpsVoidFuture {.cps.} =
  # Hold the TLS handshake after the first packet. Cancelling must release
  # the connected socket without waiting for the handshake deadline.
  let server = tcpListen("127.0.0.1", 0)
  let url = "https://127.0.0.1:" & $server.localPort & "/announce"
  let parent = newCpsVoidFuture()
  let request = if direct: httpsAnnounce(url, AnnounceParams(), parent)
                else: announce(url, AnnounceParams())
  let conn = await server.accept()
  let stream = conn.AsyncStream
  try:
    let packet = await stream.read(16384)
    doAssert packet.len > 0
    request.cancel()
    let eof = await withTimeout(stream.read(1), 1000)
    doAssert eof.len == 0 and not parent.finished
  finally:
    stream.close()
    server.close()

proc ipv6Available(): bool =
  try:
    let test = tcpListen("::1", 0, domain = AF_INET6)
    test.close()
    return true
  except CatchableError:
    return false

when defined(macosx) and defined(testTrackerMt) and
    compiles(newUdpSocket().closeOn(getEventLoop(), deferRelease = true)):
  import std/[atomics, os]
  from std/posix import nil

  block deferredTrackerCleanup:
    # Hold the only blocking worker. The tracker must stop watching its
    # socket and wake the reader immediately, before the kernel close runs.
    var entered, release, expired: Atomic[bool]
    let owner = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
    var fd: cint = -1
    try:
      discard spawnBlocking(proc() {.gcsafe.} =
        entered.store(true)
        for i in 0..<5000:
          if release.load(): return
          sleep(1)
        expired.store(true))
      for i in 0..<2000:
        if entered.load(): break
        sleep(1)
      doAssert entered.load()
      let endpoint = TrackerEndpoint(sock: udpServer("127.0.0.1", AF_INET))
      fd = cint(endpoint.sock.fd)
      let read = endpoint.sock.recvFrom()
      doAssert not read.finished
      endpoint.close()
      endpoint.close()
      doAssert read.finished and read.hasError
      doAssert owner.userIoHandleCount() == 0
      doAssert posix.fcntl(fd, posix.F_GETFD) >= 0
      doAssert not expired.load()
    finally:
      release.store(true)
      owner.shutdownMtRuntime()
    doAssert posix.fcntl(fd, posix.F_GETFD) == -1
    echo "PASS: tracker retired the reader before the worker released the UDP descriptor"

when defined(testTrackerMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  doAssert parseTrackerResponse("d11:external ip3:bad5:peers0:e").externalIp.len == 0
  doAssert parseTrackerResponse("d11:external ipi42e5:peers0:e").externalIp.len == 0
  doAssert udpUrlData(parseUri("udp://127.0.0.1:8080")) == ""
  doAssert udpUrlData(parseUri("udp://127.0.0.1:8080?a=b")) == "\x02\x04?a=b"
  doAssert udpUrlData(parseUri("udp://127.0.0.1:8080/announce")) == "\x02\x09/announce"
  checked(pendingDns())
  checked(tcpFallback("127.0.0.1", AF_INET))
  checked(httpRequests("127.0.0.1", AF_INET))
  checked(udpRequests("127.0.0.1", AF_INET))
  checked(udpRequests("127.0.0.1", AF_INET, "::ffff:7f00:1"))
  doAssert sameTrackerIp("::ffff:127.0.0.1", "127.0.0.1")
  doAssert sameTrackerIp("2001:0DB8:0:0:0:0:0:1", "2001:db8::1")
  doAssert not sameTrackerIp("::ffff:127.0.0.1", "127.0.0.2")
  doAssert not sameTrackerIp("2001:db8::1", "2001:db8::2")
  checked(udpErrors())
  checked(udpDeadline())
  checked(udpIndependentRequests())
  checked(udpConnectRetry("127.0.0.1", AF_INET))
  echo "PASS: UDP connect retries reuse one port, isolate concurrent requests and ignore stale replies"
  echo "PASS: UDP replies match endpoint, action and transaction, retain deadlines and handle short errors"
  checked(cancelUdp())
  checked(cancelHandshake())
  checked(cancelHandshake(true))
  echo "PASS: tracker DNS cancellation, TCP fallback and IPv4 HTTP/UDP exchanges"
  if ipv6Available():
    checked(tcpFallback("::1", AF_INET6))
    checked(httpRequests("::1", AF_INET6))
    checked(udpRequests("::1", AF_INET6, "0:0:0:0:0:0:0:1"))
    checked(udpFallback())
    checked(udpConnectRetry("::1", AF_INET6))
    echo "PASS: IPv6 HTTP/UDP announces and scrapes, silent or missing IPv4 fallback"
  else:
    echo "SKIP: IPv6 loopback is unavailable"
finally:
  when defined(testTrackerMt):
    when defined(macosx):
      doAssert loop.socketReleaseLoad().credits == 0
    shutdownMtRuntime(loop)
