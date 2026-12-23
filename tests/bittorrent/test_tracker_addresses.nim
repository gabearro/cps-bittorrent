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

proc replyConnect(server: UdpSocket): CpsVoidFuture {.cps.} =
  let connect = await server.recvFrom()
  doAssert connect.data.len == 16 and readUint32BE(connect.data, 8) == 0
  var response = newString(4) & connect.data[12..15]
  response.writeUint64BE(123'u64)
  await server.sendToAddr(response, connect.address, connect.port)

const target = "/%2Fannounce?key=%2b&key=" & repeat('x', 510)

proc mockUdp(server: UdpSocket, ipv6: bool): CpsVoidFuture {.cps.} =
  for action in 1..2:
    await server.replyConnect()
    let req = await server.recvFrom()
    doAssert readUint64BE(req.data, 0) == 123 and readUint32BE(req.data, 8) == action.uint32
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

proc udpRequests(host: string, family: Domain): CpsVoidFuture {.cps.} =
  let server = udpServer(host, family)
  let serving = mockUdp(server, family == AF_INET6)
  let name = if family == AF_INET: host else: "[" & host & "]"
  let url = "udp://" & name & ":" & $server.localPort & target & "#ignore"
  let response = await announce(url, remapped())
  doAssert response.interval == 120 and response.peers.len == 1
  doAssert response.peers[0].ip == host and response.peers[0].port == 6881
  let stats = await scrape(url, default(array[20, byte]))
  doAssert stats.complete == 10 and stats.downloaded == 12 and stats.incomplete == 5
  await serving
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

proc cancelHandshake(): CpsVoidFuture {.cps.} =
  # Hold the TLS handshake after the first packet. Cancelling must release
  # the connected socket without waiting for the handshake deadline.
  let server = tcpListen("127.0.0.1", 0)
  let url = "https://127.0.0.1:" & $server.localPort & "/announce"
  let request = announce(url, AnnounceParams())
  let conn = await server.accept()
  let stream = conn.AsyncStream
  try:
    let packet = await stream.read(16384)
    doAssert packet.len > 0
    request.cancel()
    let eof = await withTimeout(stream.read(1), 1000)
    doAssert eof.len == 0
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
  checked(cancelUdp())
  checked(cancelHandshake())
  echo "PASS: tracker DNS cancellation, TCP fallback and IPv4 HTTP/UDP exchanges"
  if ipv6Available():
    checked(tcpFallback("::1", AF_INET6))
    checked(httpRequests("::1", AF_INET6))
    checked(udpRequests("::1", AF_INET6))
    checked(udpFallback())
    echo "PASS: IPv6 HTTP/UDP announces and scrapes, silent or missing IPv4 fallback"
  else:
    echo "SKIP: IPv6 loopback is unavailable"
finally:
  when defined(testTrackerMt): shutdownMtRuntime(loop)
