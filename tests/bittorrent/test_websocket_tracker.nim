## Real TCP sockets on loopback only. No public DNS, tracker or STUN traffic.
import std/[nativesockets, strutils]
import cps/[runtime, eventloop, transform]
import cps/io/[tcp, streams, buffered, timeouts]
import cps/http/client/ws
import cps/bittorrent/[websocket_tracker, peer_filter, network_route]
when defined(testTrackerMt):
  import cps/mt/mtruntime

proc checked(task: CpsVoidFuture) =
  let timed = withTimeout(task, 6000)
  runCps(timed)
  timed.read()

proc authority(server: TcpListener, ipv6 = false): string =
  (if ipv6: "[::1]" else: "127.0.0.1") & ":" & $server.localPort

proc address(server: TcpListener, ipv6 = false): string =
  "ws://" & server.authority(ipv6) & "/offers?p=fixture%2Fsecret"

proc upgradeRequest(reader: BufferedReader, authority: string): CpsFuture[string] {.cps.} =
  let request = await reader.readUntilHeaderEnd(4096)
  doAssert request.startsWith("GET /offers?p=fixture%2Fsecret HTTP/1.1\r\n")
  doAssert "Host: " & authority & "\r\n" in request
  doAssert "Sec-WebSocket-Extensions" notin request
  doAssert "Sec-WebSocket-Version: 13" in request
  var key: string
  for line in request.split("\r\n"):
    if line.startsWith("Sec-WebSocket-Key: "): key = line[19..^1]
  doAssert key.len == 24
  return "HTTP/1.1 101 Switching Protocols\r\nConnection: keep-alive, Upgrade\r\n" &
         "Upgrade: WebSocket\r\nSec-WebSocket-Accept: " & computeAcceptKey(key) & "\r\n"

proc begin(server: TcpListener, socket: TrackerWebSocket, firstFrames: string,
           ipv6 = false): CpsFuture[WebSocket] {.cps.} =
  let opening = socket.open(server.address(ipv6))
  let peer = await server.accept()
  let reader = newBufferedReader(peer)
  let upgrade = await reader.upgradeRequest(server.authority(ipv6))
  await peer.write(upgrade & "\r\n" & firstFrames)
  await opening
  return WebSocket(stream: peer, reader: reader, requireMaskedIncoming: true,
                   maxFrameBytes: MaxTrackerMessageBytes)

proc exchange(ipv6 = false): CpsVoidFuture {.cps.} =
  let server = if ipv6: tcpListen("::1", 0, domain = AF_INET6) else: tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  # A fragmented UTF-8 scalar with an interleaved Ping in the very same
  # write as the HTTP upgrade. The reader must keep the excess bytes.
  let peer = await server.begin(socket,
    "\x01\x02\"\xc3\x89\x01p\x80\x02\xa9\"\x82\x02{}", ipv6)
  let text = await socket.receiveText()
  doAssert text == "\"é\""
  let pong = await peer.recvFrame()
  doAssert pong.masked and pong.opcode == opPong and pong.payload == "p"
  let binary = await socket.receiveText()
  doAssert binary == "{}"
  for size in [0, 125, 126, 65536]:
    let payload = repeat('a', size)
    await socket.sendText(payload)
    let frame = await peer.recvFrame()
    doAssert frame.fin and frame.masked and frame.opcode == opText and frame.payload == payload
  let retained = socket.receiveText()
  await peer.sendText(repeat('w', 65536))
  let received = await retained
  doAssert received == repeat('w', 65536)
  let pending = socket.receiveText()
  let duplicate = socket.receiveText()
  doAssert duplicate.hasError and duplicate.getError() of TrackerWebSocketError
  let tooBig = socket.sendText(repeat('x', MaxTrackerMessageBytes+1))
  doAssert tooBig.hasError and tooBig.getError() of TrackerWebSocketError
  await peer.sendClose(1000, "fixture-secret")
  await waitAll([pending])
  doAssert pending.hasError and pending.getError() of TrackerWebSocketError
  doAssert "fixture" notin pending.getError().msg
  let close = await peer.recvFrame()
  doAssert close.masked and close.opcode == opClose and close.payload == "\x03\xe8"
  doAssert socket.sendText("closed").hasError and socket.open(server.address(ipv6)).hasError
  socket.close()
  doAssert retained.read() == received
  peer.stream.close()
  server.close()

proc invalidFrame(frame: string): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  let peer = await server.begin(socket, frame)
  let reply = socket.receiveText()
  await waitAll([reply])
  doAssert reply.hasError and reply.getError() of TrackerWebSocketError
  doAssert socket.sendText("closed").hasError
  peer.stream.close()
  server.close()

proc badHandshake(): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  let opening = socket.open(server.address())
  let peer = await server.accept()
  let reader = newBufferedReader(peer)
  discard await reader.upgradeRequest(server.authority())
  await peer.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n" &
                   "Upgrade: websocket\r\nSec-WebSocket-Accept: fixture-secret\r\n\r\n")
  await waitAll([opening])
  doAssert opening.hasError and opening.getError() of TrackerWebSocketError
  doAssert "fixture" notin opening.getError().msg
  let eof = await peer.read(1)
  doAssert eof.len == 0
  peer.close()
  server.close()

proc concurrentWrites(): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  let peer = await server.begin(socket, "")
  let incoming = socket.receiveText()
  var sends: seq[CpsVoidFuture]
  for i in 0..<4:
    sends.add(socket.sendText(repeat(char(ord('a')+i), 256*1024)))
  await peer.sendPing("hello")
  await peer.sendText("{}")
  var announcements, pongs: int
  for i in 0..<5:
    let frame = await peer.recvFrame()
    if frame.opcode == opPong:
      inc pongs
      doAssert frame.payload == "hello"
    else:
      doAssert frame.opcode == opText
      doAssert frame.payload == repeat(char(ord('a')+announcements), 256*1024)
      inc announcements
  await waitAll(sends)
  for send in sends: doAssert not send.hasError
  let message = await incoming
  doAssert message == "{}" and announcements == 4 and pongs == 1
  socket.close()
  peer.stream.close()
  server.close()

proc abortHandshake(secure, cancelFuture: bool): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  let url = if secure: "wss://" & server.authority() else: server.address()
  let opening = socket.open(url)
  let peer = await server.accept()
  let first = await peer.read(16384)
  if secure: doAssert first[0] == '\x16' # TLS ClientHello, no plaintext fallback
  else: doAssert first.startsWith("GET ")
  if cancelFuture: opening.cancel()
  else: socket.close()
  await waitAllOrTimeout([opening], 1000)
  doAssert opening.finished and opening.hasError
  let eof = await withTimeout(peer.read(1), 1000)
  doAssert eof.len == 0
  socket.close()
  peer.close()
  server.close()

proc abortDuringHandoff(): CpsVoidFuture {.cps.} =
  # A completed TCP connect may still be queued for delivery. Cancel as
  # soon as accept returns, before waiting for the HTTP upgrade.
  let server = tcpListen("127.0.0.1", 0)
  for i in 0..<4:
    let socket = newTrackerWebSocket()
    let opening = socket.open(server.address())
    let peer = await server.accept()
    if i mod 2 == 0: opening.cancel()
    else: socket.close()
    while true:
      let chunk = await withTimeout(peer.read(4096), 1000)
      if chunk.len == 0: break
    await waitAllOrTimeout([opening], 1000)
    doAssert opening.finished and opening.hasError
    peer.close()
  server.close()

proc abortRead(cancelFuture: bool): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let socket = newTrackerWebSocket()
  let peer = await server.begin(socket, "\x81\x30partial")
  let reading = socket.receiveText()
  await cpsSleep(2)
  if cancelFuture: reading.cancel()
  else: socket.close()
  let eof = await withTimeout(peer.stream.read(1), 1000)
  doAssert eof.len == 0
  await waitAllOrTimeout([reading], 1000)
  doAssert reading.finished and reading.hasError
  socket.close()
  peer.stream.close()
  server.close()

proc policy(): CpsVoidFuture {.cps.} =
  doAssert validTrackerWebSocketUrl("wss://tracker.btorrent.xyz", true)
  doAssert validTrackerWebSocketUrl("ws://[::1]:8000")
  for url in ["ws://example.org", "wss://127.0.0.1", "wss://localhost",
              "wss://[::ffff:127.0.0.1]", "wss://printer.local", "wss://192.168.1.1"]:
    doAssert not validTrackerWebSocketUrl(url, true)
  for url in ["ws://", "udp://example.org:80", "https://example.org", "ws://foo@bar",
              "wss://x:y@host.org", "ws://[::1]:0", "wss://host.org/abc\r\nHost: x"]:
    doAssert not validTrackerWebSocketUrl(url)
  let server = tcpListen("127.0.0.1", 0)
  let inbound = server.accept()
  let proxy = NetworkRoute(proxyKind: pkHttpConnect, proxyHost: "127.0.0.1",
                           proxyPort: server.localPort)
  let filter = parsePeerIpFilter("127.0.0.0/8")
  let restricted = newTrackerWebSocket().open(server.address(), publicEndpointsOnly = true)
  let proxied = newTrackerWebSocket().open(server.address(), proxy)
  let denied = newTrackerWebSocket().open(server.address(), filter = filter)
  await waitAll([restricted, proxied, denied])
  doAssert restricted.hasError and proxied.hasError and denied.hasError
  doAssert not inbound.finished
  inbound.cancel()
  server.close()

proc ipv6Available(): bool =
  try:
    let test = tcpListen("::1", 0, domain = AF_INET6)
    test.close()
    return true
  except CatchableError: return false

when defined(testTrackerMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  checked(policy())
  checked(badHandshake())
  echo "PASS: tracker URL, upgrade, public address, filter and proxy policy"
  checked(exchange())
  if ipv6Available(): checked(exchange(true))
  checked(concurrentWrites())
  echo "PASS: WebSocket masking, length encodings, controls, fragments and close"
  checked(invalidFrame("\x81\x7f\x00\x00\x00\x00\x00\x10\x00\x01")) # 1 MiB + 1
  checked(invalidFrame("\x82\x03\xed\xa0\x80")) # binary UTF-8 surrogate
  checked(invalidFrame("\x81\x80")) # server masking
  checked(invalidFrame("\x01\x00" & repeat("\x00\x00", 1024))) # empty fragments
  echo "PASS: invalid, oversized and excessive fragmented tracker messages"
  for cancelFuture in [false, true]:
    checked(abortHandshake(false, cancelFuture))
    checked(abortHandshake(true, cancelFuture))
    checked(abortRead(cancelFuture))
  checked(abortDuringHandoff())
  echo "PASS: closing or cancelling interrupts TLS, the HTTP upgrade and a stalled read"
finally:
  when defined(testTrackerMt): shutdownMtRuntime(loop)
