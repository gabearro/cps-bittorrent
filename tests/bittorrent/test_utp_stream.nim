## Tests for the uTP stream adapter.
##
## Tests UtpManager, UtpStream (AsyncStream), connect/accept, and data transfer
## using two managers communicating over localhost UDP.

import std/[strutils, options, monotimes]
from std/times import epochTime, initDuration
when defined(macosx):
  from std/posix import getsockopt, SOL_SOCKET
  let queuedDatagrams {.importc: "SO_NUMRCVPKT", header: "<sys/socket.h>".}: cint
from std/importutils import privateAccess
from std/atomics import store, moRelaxed
from std/nativesockets import Sockaddr_storage, SockLen, AF_INET
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/buffered
import cps/io/timeouts
import cps/io/udp
import cps/io/tcp
import cps/concurrency/channels
when defined(testUtpCancellationMt):
  import cps/mt/mtruntime
import cps/bittorrent/utp
import cps/bittorrent/utp_stream
from cps/bittorrent/network_route import NetworkRoute, bindDatagram
import cps/bittorrent/peer
from cps/bittorrent/peer_protocol import encodeHandshake, HandshakeLength
when compileOption("threads"):
  from cps/bittorrent/utils import btRandU32
  from std/os import sleep

# === Unit tests (no event loop) ===

when compileOption("threads"):
  proc firstWorkerSample(value: ptr uint32) {.thread.} =
    value[] = btRandU32()

  block test_fresh_generators:
    # Check the seed before the process-local manager guard can hide a
    # saturated float conversion. Each worker starts with fresh TLS.
    var samples: array[4, uint32]
    for i in 0 ..< samples.len:
      var worker: Thread[ptr uint32]
      createThread(worker, firstWorkerSample, addr samples[i])
      joinThread(worker)
      if i < samples.high: sleep(2)
    doAssert samples[0] != samples[1] or samples[1] != samples[2] or samples[2] != samples[3]
    echo "PASS: fresh workers do not repeat the same initial uTP random stream"

block test_manager_creation:
  ## UtpManager allocates connection IDs.
  let mgr = newUtpManager(0)
  assert mgr.connectionCount == 0
  assert not mgr.closed
  mgr.close()
  assert mgr.closed
  echo "PASS: manager creation and close"

block test_ephemeral_ownership:
  # Deliberately try to take over an active port. Random ephemeral binds
  # rarely collide on a large port range, even with many concurrent peers.
  for route in [NetworkRoute(), NetworkRoute(bindAddress: "127.0.0.1")]:
    let mgr = newUtpManager(route = route)
    try:
      var busy = false
      try:
        let duplicate = newUtpManager(mgr.port, route = route)
        duplicate.close()
      except AsyncIoError as err:
        busy = "bind" in err.msg
      doAssert busy
    finally:
      mgr.close()
  echo "PASS: an ephemeral uTP endpoint cannot be taken over by another manager"

block test_stream_vtable:
  ## UtpStream has all vtable procs set.
  let mgr = newUtpManager(0)
  let sock = newUtpSocket(1000)
  sock.state = usConnected
  let stream = newUtpStream(mgr, sock, "127.0.0.1", mgr.port)
  assert stream.readProc != nil and stream.writeProc != nil and stream.closeProc != nil
  let base: AsyncStream = stream
  assert base of UtpStream
  mgr.close()
  echo "PASS: UtpStream type hierarchy"

# === Integration tests (with event loop) ===

proc testConnectAccept(): CpsVoidFuture {.cps.} =
  ## Test uTP connect and accept between two managers on localhost.
  let server = newUtpManager(0)
  let client = newUtpManager(0)
  server.start()
  client.start()

  # Server: start accept in background
  let acceptFut = utpAccept(server)

  # Give the accept a moment to register
  await cpsSleep(50)

  # Client: connect to server
  let clientStream: UtpStream = await utpConnect(client, "127.0.0.1", server.port, 3000)
  assert clientStream != nil
  assert not clientStream.closed and clientStream.remotePort == server.port
  assert client.connectionCount == 1

  # Server: accept should complete
  let serverStream: UtpStream = await withTimeout(acceptFut, 3000)
  assert serverStream != nil
  assert not serverStream.closed and serverStream.remotePort == client.port
  assert server.connectionCount == 1

  echo "PASS: uTP connect/accept"

  # Test data transfer: client → server
  let testData = "Hello from uTP client!"
  await clientStream.write(testData)

  # Give the packet time to arrive
  await cpsSleep(100)

  # Server reads
  let received: string = await withTimeout(serverStream.read(1024), 3000)
  assert received == testData, "got: " & received

  echo "PASS: uTP data transfer client→server"

  # Test data transfer: server → client
  let replyData = "Reply from uTP server!"
  await serverStream.write(replyData)

  await cpsSleep(100)

  let reply: string = await withTimeout(clientStream.read(1024), 3000)
  assert reply == replyData, "got: " & reply

  echo "PASS: uTP data transfer server→client"

  # Test larger data (multiple packets)
  var bigData = ""
  var i = 0
  while i < 100:
    bigData.add("Chunk " & $i & " of test data. ")
    i += 1

  await clientStream.write(bigData)
  await cpsSleep(200)

  var totalReceived = ""
  while totalReceived.len < bigData.len:
    let chunk: string = await withTimeout(serverStream.read(4096), 3000)
    if chunk.len == 0:
      break
    totalReceived.add(chunk)

  assert totalReceived == bigData, "big data mismatch: got " & $totalReceived.len & " expected " & $bigData.len

  echo "PASS: uTP large data transfer"

  # Clean close
  clientStream.close()
  serverStream.close()
  client.close()
  server.close()

  echo "PASS: uTP clean shutdown"

proc testConnectTimeout(): CpsVoidFuture {.cps.} =
  ## Reserve a destination port that deliberately ignores the loopback SYN.
  let silent = newUtpManager(0)
  let client = newUtpManager(0)
  client.start()

  var timedOut = false
  try:
    let stream: UtpStream = await utpConnect(client, "127.0.0.1", silent.port, 500)
    # Should not reach here
    stream.close()
  except AsyncIoError as e:
    timedOut = "timed out" in e.msg

  assert timedOut, "expected timeout on connect to a silent endpoint"
  assert client.connectionCount == 0, "connection should be cleaned up after timeout"

  client.close()
  silent.close()
  echo "PASS: uTP connect timeout"

proc testBufferedRead(): CpsVoidFuture {.cps.} =
  ## Test reading through a BufferedReader over uTP.
  let server = newUtpManager(0)
  let client = newUtpManager(0)
  server.start()
  client.start()

  let acceptFut = utpAccept(server)
  await cpsSleep(50)

  let clientStream: UtpStream = await utpConnect(client, "127.0.0.1", server.port, 3000)
  let serverStream: UtpStream = await withTimeout(acceptFut, 3000)

  # Wrap server side in BufferedReader
  let reader = newBufferedReader(serverStream.AsyncStream, 4096)

  # Send exactly 10 bytes
  await clientStream.write("0123456789")
  await cpsSleep(100)

  # Read exactly 10 bytes via buffered reader
  let exact: string = await withTimeout(reader.readExact(10), 3000)
  assert exact == "0123456789", "got: " & exact

  echo "PASS: uTP buffered readExact"

  clientStream.close()
  serverStream.close()
  client.close()
  server.close()

proc testEofOnClose(): CpsVoidFuture {.cps.} =
  ## Test that closing the remote side delivers EOF.
  let server = newUtpManager(0)
  let client = newUtpManager(0)
  server.start()
  client.start()

  let acceptFut = utpAccept(server)
  await cpsSleep(50)

  let clientStream: UtpStream = await utpConnect(client, "127.0.0.1", server.port, 3000)
  let serverStream: UtpStream = await withTimeout(acceptFut, 3000)

  # Hold the last payload in the receive buffer until the FIN arrives.
  await clientStream.write("final")
  clientStream.close()
  var attempts = 0
  while server.connectionCount > 0 and attempts < 100:
    await cpsSleep(10)
    inc attempts
  assert server.connectionCount == 0, "FIN should retire the transport"
  let first = await withTimeout(serverStream.read(2), 3000)
  let rest = await withTimeout(serverStream.read(1024), 3000)
  assert first == "fi" and rest == "nal"
  let rejected = serverStream.write("after FIN")
  assert rejected.finished and rejected.hasError

  # Server should get EOF
  let data: string = await withTimeout(serverStream.read(1024), 3000)
  assert data.len == 0, "expected EOF, got " & $data.len & " bytes"

  echo "PASS: uTP EOF on close"

  serverStream.close()
  client.close()
  server.close()

block test_write_window_full_buffers:
  ## Regression: utpStreamWrite used to silently drop data when the congestion
  ## window was full. Now it should buffer remaining data and not complete the
  ## future until all data is sent.
  let mgr = newUtpManager(0)
  let sock = newUtpSocket(2000)
  sock.state = usConnected
  # Set a very small window so write can only send ~1 packet
  sock.maxWindow = UtpMaxPayload  # Room for exactly 1 packet
  sock.wndSize = uint32(UtpMaxPayload)
  sock.curWindow = 0

  let stream = newUtpStream(mgr, sock, "127.0.0.1", mgr.port)

  # Write more data than fits in one window
  var bigData = newString(UtpMaxPayload * 3)
  for i in 0 ..< bigData.len:
    bigData[i] = char(i mod 256)

  let writeFut = stream.write(bigData)

  # After the first packet, curWindow should fill the window.
  # The future should NOT be completed yet — data is still pending.
  assert not writeFut.finished, "write should block when window is full"
  assert sock.curWindow == UtpMaxPayload, "exactly one packet should be outstanding"
  assert sock.curWindow < bigData.len, "not all data sent"
  stream.close()
  echo "PASS: uTP write buffers when window full (no silent truncation)"

  mgr.close()

block test_write_completes_immediately_when_window_large:
  ## When the window is large enough, write should complete immediately.
  let mgr = newUtpManager(0)
  let sock = newUtpSocket(2002)
  sock.state = usConnected
  sock.maxWindow = DefaultWindowSize  # 1 MiB — plenty of space
  sock.wndSize = DefaultWindowSize.uint32
  sock.curWindow = 0

  let stream = newUtpStream(mgr, sock, "127.0.0.1", mgr.port)

  let smallData = "hello uTP"
  let writeFut = stream.write(smallData)

  assert writeFut.finished, "small write should complete immediately with large window"
  assert not writeFut.hasError
  stream.close()
  echo "PASS: uTP write completes immediately when window allows"

  mgr.close()

block test_write_close_fails_pending:
  ## If the stream is closed while a write is pending, the write future should fail.
  let mgr = newUtpManager(0)
  let sock = newUtpSocket(2004)
  sock.state = usConnected
  sock.maxWindow = UtpMaxPayload
  sock.wndSize = uint32(UtpMaxPayload)
  sock.curWindow = 0

  let stream = newUtpStream(mgr, sock, "127.0.0.1", mgr.port)

  let bigData = newString(UtpMaxPayload * 3)
  let writeFut = stream.write(bigData)
  assert not writeFut.finished

  # Close the stream — pending write should fail
  stream.close()
  assert writeFut.finished, "close should fail the pending write"
  assert writeFut.hasError, "pending write should have error after close"
  mgr.close()
  echo "PASS: uTP close fails pending write"

block test_utp_conn_key_includes_endpoint:
  ## Regression: uTP connection table was keyed only by connectionId, allowing
  ## different peers with same connId to collide/misroute/overwrite.
  let key1 = utpConnKey(1000, "192.168.1.1", 6881)
  let key2 = utpConnKey(1000, "192.168.1.2", 6881)
  let key3 = utpConnKey(1000, "192.168.1.1", 6882)
  let key4 = utpConnKey(1001, "192.168.1.1", 6881)
  assert key1 != key2, "different IP should produce different key"
  assert key1 != key3, "different port should produce different key"
  assert key1 != key4, "different connId should produce different key"
  let key1b = utpConnKey(1000, "192.168.1.1", 6881)
  assert key1 == key1b, "identical inputs should produce identical key"
  echo "PASS: uTP connection key includes sender endpoint"

block test_simultaneous_syn:
  ## Regression: when both sides send SYN simultaneously (BEP 55 holepunch),
  ## receiving a StSyn while in usSynSent was ignored. Now it transitions to connected.
  let sockA = newUtpSocket(1000)
  let sockB = newUtpSocket(2000)

  # Both sides send SYN → both enter usSynSent
  let synA = sockA.makeSynPacket()
  let synB = sockB.makeSynPacket()
  assert sockA.state == usSynSent
  assert sockB.state == usSynSent

  # A receives B's SYN — should transition to connected
  let resultA = sockA.processIncoming(synB)
  assert sockA.state == usConnected, "sockA should be connected after receiving SYN in usSynSent"
  assert resultA.stateChanged, "state should have changed"
  assert resultA.response.len > 0, "should send STATE response"

  # B receives A's SYN — should also transition to connected
  let resultB = sockB.processIncoming(synA)
  assert sockB.state == usConnected, "sockB should be connected after receiving SYN in usSynSent"
  assert resultB.stateChanged, "state should have changed"
  assert resultB.response.len > 0, "should send STATE response"

  echo "PASS: uTP simultaneous SYN (BEP 55 holepunch race)"

block test_transport_kind:
  ## Test TransportKind enum exists and works.
  var tk: TransportKind = ptUtp
  assert tk == ptUtp
  tk = ptTcp
  assert tk == ptTcp
  echo "PASS: TransportKind enum"

proc testRestartedDial(): CpsVoidFuture {.cps.} =
  # A listener can rebind the same port after a network change. Neither
  # the previous STATE nor an ACK for the wrong SYN may win a new dial.
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  let local = NetworkRoute(bindAddress: "127.0.0.1")
  let original = newUtpManager(route = local)
  let port = original.port
  original.start()
  let pending = original.utpConnect("127.0.0.1", endpoint.localPort())
  let first = await endpoint.recvFrom(1500)
  let old = newUtpSocket(0)
  old.seqNr = 27
  let delayed = old.processIncoming(first.data).response
  original.close()
  while not pending.finished: await cpsSleep(1)
  doAssert pending.hasError
  let fresh = newUtpManager(port, route = local)
  fresh.start()
  let dial = fresh.utpConnect("127.0.0.1", endpoint.localPort())
  let syn = await endpoint.recvFrom(1500)
  doAssert syn.port == first.port and decodeHeader(syn.data).packetType == StSyn
  let peer = newUtpSocket(0)
  peer.seqNr = 528
  let good = peer.processIncoming(syn.data).response
  var unrelated = decodeHeader(good)
  inc unrelated.ackNr
  unrelated.seqNr = 111
  await endpoint.sendToAddr(delayed, "127.0.0.1", port)
  await endpoint.sendToAddr(encodeHeader(unrelated), "127.0.0.1", port)
  await endpoint.sendToAddr(good, "127.0.0.1", port)
  let resultStream = await dial
  await resultStream.write("probe")
  let probe = await endpoint.recvFrom(1500)
  let seen = decodeHeader(probe.data).ackNr
  doAssert seen == 527, "wrong SYN reply won after a listener restart: " & $seen
  await endpoint.sendToAddr(peer.makeDataPacket("fresh"), "127.0.0.1", port)
  doAssert (await resultStream.read(5)) == "fresh"
  fresh.close()
  endpoint.close()
  echo "PASS: listener restart rejects the previous dial's STATE and a mismatched SYN acknowledgment"

proc testSharedDialCancel(): CpsVoidFuture {.cps.} =
  # Different torrents may dial the same endpoint on one shared manager.
  # Long BEP 55 dials must send just one initial SYN each. A duplicate
  # would masquerade as the second dial or precede its first DATA packet.
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  let mgr = newUtpManager(0)
  mgr.start()
  let first = utpConnect(mgr, "127.0.0.1", endpoint.localPort(), 8000)
  let firstSyn = await endpoint.recvFrom(1500)
  let second = utpConnect(mgr, "127.0.0.1", endpoint.localPort(), 8000)
  let secondSyn = await endpoint.recvFrom(1500)
  let a = decodeHeader(firstSyn.data)
  let b = decodeHeader(secondSyn.data)
  doAssert a.packetType == StSyn and b.packetType == StSyn and a.connectionId != b.connectionId
  doAssert mgr.connectionCount == 2
  first.cancel()
  while mgr.connectionCount != 1: await cpsSleep(1)
  doAssert first.isCancelled and not second.finished and not mgr.closed
  let stale = newUtpSocket(a.connectionId + 1)
  let remote = newUtpSocket(b.connectionId + 1)
  await endpoint.sendToAddr(stale.processIncoming(firstSyn.data).response, "127.0.0.1", mgr.port)
  await endpoint.sendToAddr(remote.processIncoming(secondSyn.data).response, "127.0.0.1", mgr.port)
  let stream = await second
  await stream.write("other torrent")
  let data = await endpoint.recvFrom(1500)
  doAssert remote.processIncoming(data.data).payload == "other torrent"
  doAssert mgr.connectionCount == 1
  stream.close()
  mgr.close()
  endpoint.close()
  echo "PASS: cancellation and late STATE leave a second dial to the same endpoint intact"

proc crossingManager(startId = 1000'u16): UtpManager =
  # Pin ordering only in tests which construct higher and lower SYNs.
  privateAccess(UtpManager)
  result = newUtpManager(route = NetworkRoute(bindAddress: "127.0.0.1"))
  result.nextConnId.store(startId, moRelaxed)

proc testCrossedRetirement(wrap = false): CpsVoidFuture {.cps.} =
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  # A remote SYN with ID 65535 consumes receive ID zero. At rollover
  # the local initiator must leave zero free for that winning SYN.
  let mgr = crossingManager(if wrap: 0'u16 else: 1000'u16)
  mgr.start()
  let accepted = mgr.utpAccept()
  let old = utpConnect(mgr, "127.0.0.1", endpoint.localPort())
  let local = await endpoint.recvFrom(1500)
  let opening = decodeHeader(local.data).connectionId
  if wrap: doAssert opening == 2
  let remote = newUtpSocket(if wrap: high(uint16) else: opening + 100)
  await endpoint.sendToAddr(remote.makeSynPacket(), "127.0.0.1", mgr.port)
  let response = await endpoint.recvFrom(1500)
  # Retire the losing dial while the accepted stream owns this endpoint.
  old.cancel()
  discard remote.processIncoming(response.data)
  let winner = await accepted
  await endpoint.sendToAddr(remote.makeDataPacket("winner"), "127.0.0.1", mgr.port)
  let payload = await winner.read(16)
  doAssert payload == "winner" and not winner.closed
  doAssert mgr.connectionCount == 1 and old.hasError
  winner.close()
  mgr.close()
  endpoint.close()
  echo "PASS: retirement after simultaneous open preserves the inbound winner, ID rollover=", wrap

proc testFullBacklog(): CpsVoidFuture {.cps.} =
  # A single endpoint can own multiple streams. Fill the actual accept
  # queue before crossing its next SYN with an outstanding local dial.
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  let mgr = crossingManager()
  mgr.start()
  var frames: seq[string]
  for i in 0 ..< UtpAcceptBacklogSize:
    let remote = newUtpSocket(uint16(20 + 2 * i))
    frames.add(remote.makeSynPacket())
    await endpoint.sendToAddr(frames[^1], "127.0.0.1", mgr.port)
    let reply = await endpoint.recvFrom(1500)
    let hdr = decodeHeader(reply.data)
    doAssert hdr.packetType == StState and hdr.connectionId == remote.connectionId
  doAssert mgr.connectionCount == UtpAcceptBacklogSize
  let dial = mgr.utpConnect("127.0.0.1", endpoint.localPort())
  let opening = await endpoint.recvFrom(1500)
  let crossed = newUtpSocket(decodeHeader(opening.data).connectionId + 100)
  let syn = crossed.makeSynPacket()
  await endpoint.sendToAddr(syn, "127.0.0.1", mgr.port)
  # A duplicate SYN for an admitted stream still gets STATE. Its reply
  # orders this check after processing the crossed SYN on the same socket.
  await endpoint.sendToAddr(frames[0], "127.0.0.1", mgr.port)
  let repeated = await endpoint.recvFrom(1500)
  let ack = decodeHeader(repeated.data)
  doAssert ack.packetType == StState and ack.connectionId == decodeHeader(frames[0]).connectionId
  doAssert not dial.finished and mgr.connectionCount == UtpAcceptBacklogSize + 1
  let peer = newUtpSocket(0)
  await endpoint.sendToAddr(peer.processIncoming(opening.data).response, "127.0.0.1", mgr.port)
  let live = await dial
  doAssert live.incomingSynAt == 0
  let first = await mgr.utpAccept()
  let original = first.incomingSynAt
  doAssert original > 0
  await cpsSleep(2)
  await endpoint.sendToAddr(frames[0], "127.0.0.1", mgr.port)
  let again = await endpoint.recvFrom(1500)
  doAssert decodeHeader(again.data).connectionId == ack.connectionId
  doAssert first.incomingSynAt == original and mgr.connectionCount == UtpAcceptBacklogSize + 1
  # The first new request fits again. Neither duplicate displaced it.
  await endpoint.sendToAddr(syn, "127.0.0.1", mgr.port)
  let retried = await endpoint.recvFrom(1500)
  doAssert decodeHeader(retried.data).connectionId == crossed.connectionId
  discard crossed.processIncoming(retried.data)
  for i in 1 ..< UtpAcceptBacklogSize:
    discard await mgr.utpAccept()
  let last = await mgr.utpAccept()
  await endpoint.sendToAddr(crossed.makeDataPacket("retry"), "127.0.0.1", mgr.port)
  doAssert (await last.read(5)) == "retry"
  doAssert not live.closed and mgr.connectionCount == UtpAcceptBacklogSize + 2
  mgr.close()
  endpoint.close()
  echo "PASS: full backlog preserves the outgoing dial and duplicate SYNs keep the original arrival"

proc testAmbiguousCrossedSyn(): CpsVoidFuture {.cps.} =
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  let mgr = crossingManager()
  mgr.start()
  let accepted = mgr.utpAccept()
  let first = mgr.utpConnect("127.0.0.1", endpoint.localPort())
  let firstSyn = await endpoint.recvFrom(1500)
  let second = mgr.utpConnect("127.0.0.1", endpoint.localPort())
  let secondSyn = await endpoint.recvFrom(1500)
  # Outrank only the first dial. The higher local SYN must still win,
  # regardless of the connection table's iteration order.
  var middle = decodeHeader(firstSyn.data)
  inc middle.seqNr
  doAssert middle.connectionId < decodeHeader(secondSyn.data).connectionId
  await endpoint.sendToAddr(encodeHeader(middle), "127.0.0.1", mgr.port)
  let peer = newUtpSocket(decodeHeader(secondSyn.data).connectionId + 100)
  await endpoint.sendToAddr(peer.makeSynPacket(), "127.0.0.1", mgr.port)
  let response = await endpoint.recvFrom(1500)
  doAssert decodeHeader(response.data).connectionId == peer.connectionId
  discard peer.processIncoming(response.data)
  let incoming = await accepted
  doAssert not first.finished and not second.finished and mgr.connectionCount == 3
  # Only after routing the inbound handshake can the owning client
  # cancel its dial. The other torrent must still complete independently.
  second.cancel()
  await incoming.write("routed")
  let routed = await endpoint.recvFrom(1500)
  let confirmed = peer.processIncoming(routed.data)
  doAssert confirmed.payload == "routed"
  await endpoint.sendToAddr(confirmed.response, "127.0.0.1", mgr.port)
  let other = newUtpSocket(0)
  await endpoint.sendToAddr(other.processIncoming(firstSyn.data).response, "127.0.0.1", mgr.port)
  let outbound = await first
  await endpoint.sendToAddr(peer.makeDataPacket("one"), "127.0.0.1", mgr.port)
  await endpoint.sendToAddr(other.makeDataPacket("two"), "127.0.0.1", mgr.port)
  doAssert (await incoming.read(3)) == "one"
  doAssert (await outbound.read(3)) == "two"
  doAssert mgr.connectionCount == 2 and second.isCancelled
  mgr.close()
  endpoint.close()
  echo "PASS: crossed SYNs preserve unrelated dials to the same endpoint"

type RouteDecision = enum matching, unrelated, silent, retrySyn

proc testSharedCrossing(decision: RouteDecision): CpsVoidFuture {.cps.} =
  # With a shared listener even a single outgoing dial can belong to
  # a different torrent. Race a higher SYN against the outgoing STATE.
  let endpoint = newUdpSocket()
  endpoint.bindAddr("127.0.0.1", 0)
  let mgr = crossingManager()
  mgr.sharedListener = true
  mgr.start()
  let accepted = mgr.utpAccept()
  let timeout = if decision == retrySyn: 8000 else: 1600
  let dial = mgr.utpConnect("127.0.0.1", endpoint.localPort(), timeout)
  let opening = await endpoint.recvFrom(1500)
  let remote = newUtpSocket(decodeHeader(opening.data).connectionId + 100)
  await endpoint.sendToAddr(remote.makeSynPacket(), "127.0.0.1", mgr.port)
  let reply = await endpoint.recvFrom(1500)
  discard remote.processIncoming(reply.data)
  let winner = await accepted
  let other = newUtpSocket(0)
  if decision == retrySyn:
    let retry = await endpoint.recvFrom(1500)
    doAssert retry.data == opening.data and not dial.finished
  await endpoint.sendToAddr(other.processIncoming(opening.data).response, "127.0.0.1", mgr.port)
  if decision in {matching, unrelated}:
    var hash: array[20, byte]
    if decision == unrelated: hash[0] = 1
    let greeting = encodeHandshake(hash, default(array[20, byte]))
    await endpoint.sendToAddr(remote.makeDataPacket(greeting), "127.0.0.1", mgr.port)
    doAssert (await winner.read(HandshakeLength)) == greeting
    await cpsSleep(20)
    doAssert not dial.finished and mgr.connectionCount == 2
    if decision == matching:
      # The matching client's handoff retires the dial before replying.
      dial.cancel()
      while mgr.connectionCount > 1: await cpsSleep(1)
      doAssert dial.isCancelled
    await winner.write("ok")
  if decision != matching:
    # An unrelated reply releases the hold early. A missing handshake
    # must also release it, including when the SYN itself needs retrying.
    let outbound = await withTimeout(dial, if decision == silent: 1000 else: 300)
    await endpoint.sendToAddr(other.makeDataPacket("other"), "127.0.0.1", mgr.port)
    doAssert (await outbound.read(5)) == "other" and mgr.connectionCount == 2
  doAssert not winner.closed
  mgr.close()
  endpoint.close()
  echo "PASS: shared listener crossed SYN, ", decision

proc testIntroducedSyn(): CpsVoidFuture {.cps.} =
  const host = "127.0.0.1"
  let endpoint = newUdpSocket()
  endpoint.bindAddr(host, 0)
  let port = endpoint.localPort().uint16
  let mgr = crossingManager()
  mgr.start()
  mgr.setIncomingPeersEnabled(false)
  var hash: array[20, byte]
  hash[0] = 77
  let obsolete = newUtpSocket(301).makeSynPacket()
  await endpoint.sendToAddr(obsolete, host, mgr.port)
  await cpsSleep(40)
  doAssert mgr.connectionCount == 0
  let after = epochTime()
  mgr.allowIntroducedPeer(host, port, hash, after, after + 10)
  # A retry cannot move a pre-request SYN inside the allowed time window.
  await endpoint.sendToAddr(obsolete, host, mgr.port)
  let fresh = newUtpSocket(303).makeSynPacket()
  await endpoint.sendToAddr(fresh, host, mgr.port)
  let reply = await endpoint.recvFrom(1500)
  doAssert decodeHeader(reply.data).connectionId == 303
  let first = await mgr.utpAccept()
  doAssert first.incomingSynAt >= after and first.introducedSwarms == @[hash]
  let late = newUtpSocket(305).makeSynPacket()
  await endpoint.sendToAddr(late, host, mgr.port)
  # A grant is single-use, but retransmission of an already accepted SYN
  # must still get STATE when the first reply was lost.
  await endpoint.sendToAddr(fresh, host, mgr.port)
  let repeated = await endpoint.recvFrom(1500)
  doAssert decodeHeader(repeated.data).connectionId == 303 and mgr.connectionCount == 1
  let confirmed = epochTime()
  mgr.allowIntroducedPeer(host, port, hash, after, confirmed + 10)
  let replayed = await endpoint.recvFrom(1500)
  doAssert decodeHeader(replayed.data).connectionId == 305
  let second = await mgr.utpAccept()
  doAssert second.incomingSynAt <= confirmed and second.introducedSwarms == @[hash]
  doAssert mgr.connectionCount == 2
  mgr.setIncomingPeersEnabled(true)
  await endpoint.sendToAddr(newUtpSocket(307).makeSynPacket(), host, mgr.port)
  let normal = await mgr.utpAccept()
  doAssert normal.introducedSwarms.len == 0
  mgr.close()
  endpoint.close()
  echo "PASS: gated uTP preserves the original SYN time and admits only one matching introduction"

proc testSynAdmission(): CpsFuture[bool] {.cps.} =
  await testIntroducedSyn()
  await testFullBacklog()
  await testAmbiguousCrossedSyn()
  for decision in [matching, unrelated, silent, retrySyn]:
    await testSharedCrossing(decision)
  return true

proc dialPeer(events: AsyncChannel[PeerEvent], port: uint16): PeerConn =
  newPeerConn("127.0.0.1", port, default(array[20, byte]), default(array[20, byte]), events)

type DelayedReply = ref object of AsyncStream
  pending: CpsVoidFuture

proc delayWrite(stream: AsyncStream, data: string): CpsVoidFuture =
  result = newCpsVoidFuture()
  DelayedReply(stream).pending = result

proc testPeerRetirement(): CpsVoidFuture {.cps.} =
  let events = newAsyncChannel[PeerEvent]()
  let listener = tcpListen("127.0.0.1", 0)
  let fallback = listener.accept()
  let silent = newUdpSocket()
  silent.bindAddr("127.0.0.1", listener.localPort)
  let mgr = newUtpManager(0)
  mgr.start()
  let p = dialPeer(events, listener.localPort.uint16)
  p.source = srcPex
  p.utpManager = mgr
  let running = p.run()
  let syn = await silent.recvFrom(1500)
  doAssert decodeHeader(syn.data).packetType == StSyn and mgr.connectionCount == 1
  p.commands.close()
  p.closeStream()
  await withTimeout(running, 500)
  while mgr.connectionCount > 0: await cpsSleep(1)
  doAssert p.state == psDisconnected and not fallback.finished
  doAssert not events.isClosed and not mgr.closed
  # The shared accept task may already own the stream when retirement
  # happens. The late handoff must close it without waiting for any bytes.
  let late = dialPeer(events, 5501)
  late.commands.close()
  late.closeStream()
  let input = newBufferStream()
  await withTimeout(late.runIncoming(input), 500)
  doAssert input.closed and late.state == psDisconnected and not events.isClosed

  # A reply write that finishes after retirement must not re-activate
  # this peer or publish a stale handshake to the live event channel.
  let delayed = dialPeer(events, 5502)
  let wire = DelayedReply(writeProc: delayWrite)
  let handshake = encodeHandshake(delayed.infoHash, delayed.peerId, supportExtensions = false)
  let reply = delayed.runIncoming(newPrefixedStream(wire, handshake))
  while wire.pending == nil: await cpsSleep(1)
  delayed.commands.close()
  delayed.closeStream()
  wire.pending.complete()
  await withTimeout(reply, 500)
  doAssert delayed.state == psDisconnected and wire.closed
  while events.len > 0:
    doAssert events.tryRecv().get().kind in {pekError, pekDisconnected}

  # An ordinary timeout is still allowed to fall back to TCP. The same
  # listener and manager must now be usable by the replacement.
  let next = dialPeer(events, listener.localPort.uint16)
  next.utpManager = mgr
  next.utpConnectTimeoutMs = 50
  let replacement = next.run()
  let accepted = await withTimeout(fallback, 1000)
  let reader = newBufferedReader(accepted.AsyncStream, 4096)
  let request = await reader.readExact(HandshakeLength)
  doAssert request.len == HandshakeLength and next.transport == ptTcp
  await accepted.AsyncStream.write(handshake)
  let hs = await events.recv()
  let connected = await events.recv()
  doAssert hs.kind == pekHandshake and connected.kind == pekConnected
  accepted.close()
  await withTimeout(replacement, 1000)
  listener.close()
  silent.close()
  mgr.close()
  events.close()
  echo "PASS: retiring a dial prevents TCP fallback and closes late accepted streams"

proc testPendingRoute(): CpsVoidFuture {.cps.} =
  let local = newUtpManager()
  let remote = newUtpManager()
  local.start()
  remote.start()
  let first = await remote.utpConnect("127.0.0.1", local.port)
  let incoming = await local.utpAccept()
  # Ordinary dials sharing the endpoint never wait for the inbound stream.
  let plain = await withTimeout(local.utpConnect("127.0.0.1", remote.port), 400)
  let accepted = await remote.utpAccept()
  let preferred = local.utpConnect("127.0.0.1", remote.port, 8000, preferIncoming = true)
  await cpsSleep(40)
  doAssert not preferred.finished
  # A partial, unroutable handshake cannot hold up an introduction.
  await first.write("p")
  let fallback = await withTimeout(preferred, 400)
  let separate = await remote.utpAccept()
  doAssert not incoming.closed and not accepted.closed and not plain.closed
  doAssert not separate.closed and not fallback.closed
  # A silent inbound connection has a hard deadline. Closing a newer
  # inbound stream releases its own wait without disturbing the old one.
  for closeEarly in [false, true]:
    let sender = await remote.utpConnect("127.0.0.1", local.port)
    let pending = await local.utpAccept()
    let retry = local.utpConnect("127.0.0.1", remote.port, 8000, preferIncoming = true)
    await cpsSleep(40)
    doAssert not retry.finished
    if closeEarly: pending.close()
    let resumed = await withTimeout(retry, if closeEarly: 400 else: 1200)
    let opposite = await remote.utpAccept()
    doAssert not resumed.closed and not opposite.closed
    sender.close()
  local.close()
  remote.close()
  echo "PASS: a pending inbound route only briefly defers a relay-assisted dial"

proc testDialCancellation(): CpsFuture[bool] {.cps.} =
  await testRestartedDial()
  await testSharedDialCancel()
  await testCrossedRetirement()
  await testCrossedRetirement(true)
  await testPeerRetirement()
  await testPendingRoute()
  return true

proc testSlowReader(): CpsVoidFuture {.cps.} =
  let server = newUtpManager(receiveLimit = 4096)
  let client = newUtpManager()
  server.start()
  client.start()
  let accept = server.utpAccept()
  let output = await client.utpConnect("127.0.0.1", server.port)
  let input = await accept
  # A second reader cannot overwrite the original pending future.
  let first = input.read(1)
  await cpsSleep(10)
  var refused = false
  try:
    discard await input.read(8)
  except AsyncIoError as e:
    refused = "concurrent read" in e.msg
  doAssert refused and not first.finished
  await output.write("z")
  doAssert (await first) == "z"
  # Cancellation after parking must not consume the next data.
  let cancelled = input.read(64)
  await cpsSleep(10)
  cancelled.cancel()
  var data = newString(32768)
  var i = 0
  while i < data.len:
    data[i] = char((i * 17 + i div 257) mod 256)
    inc i
  # Once write returns, the caller may reuse its storage even while
  # backpressure keeps an unsent suffix pending on the reactor.
  var source = data
  let sent = output.write(source)
  source[0] = '!'
  source[^1] = '!'
  await cpsSleep(100)
  doAssert cancelled.isCancelled and not sent.finished
  var got = ""
  while got.len < data.len:
    let part = await input.read(593)
    doAssert part.len > 0
    got.add(part)
  await sent
  doAssert got == data
  output.close()
  doAssert (await input.read(1)) == ""
  input.close()
  client.close()
  server.close()
  echo "PASS: slow reader blocks and resumes a write over eight windows without losing cancelled bytes"

proc testWindowTail(): CpsVoidFuture {.cps.} =
  # A 1400-byte window can fit a full payload and 20 more bytes. Avoid
  # sending a 20-byte fragment when the full write still cannot finish.
  let remote = newUdpSocket()
  remote.bindAddr("127.0.0.1", 0)
  let mgr = newUtpManager()
  mgr.start()
  let dial = mgr.utpConnect("127.0.0.1", remote.localPort())
  let syn = await remote.recvFrom(1500)
  let rx = newUtpSocket(0)
  var reply = decodeHeader(rx.processIncoming(syn.data).response)
  reply.windowSize = MaxPacketSize.uint32
  await remote.sendToAddr(encodeHeader(reply), "127.0.0.1", mgr.port)
  let stream = await dial
  let body = repeat('a', UtpMaxPayload)
  let tail = repeat('b', 17)
  let sent = stream.write(body & body & tail)
  let first = await remote.recvFrom(1500)
  doAssert rx.processIncoming(first.data).payload == body and not sent.finished
  reply.ackNr = rx.ackNr
  await remote.sendToAddr(encodeHeader(reply), "127.0.0.1", mgr.port)
  let second = await remote.recvFrom(1500)
  doAssert rx.processIncoming(second.data).payload == body
  # Completing the write costs no extra RTT even with only 20 bytes left.
  let final = await remote.recvFrom(1500)
  doAssert rx.processIncoming(final.data).payload == tail
  await sent
  # When there are no outstanding bytes, even a tiny peer window must work.
  reply.ackNr = rx.ackNr
  reply.windowSize = 9
  await remote.sendToAddr(encodeHeader(reply), "127.0.0.1", mgr.port)
  let tiny = stream.write(tail)
  let part = await remote.recvFrom(1500)
  doAssert rx.processIncoming(part.data).payload == tail[0 .. 8]
  reply.ackNr = rx.ackNr
  await remote.sendToAddr(encodeHeader(reply), "127.0.0.1", mgr.port)
  let rest = await remote.recvFrom(1500)
  doAssert rx.processIncoming(rest.data).payload == tail[9 .. ^1]
  await tiny
  stream.close()
  remote.close()
  mgr.close()
  echo "PASS: uTP avoids tiny split writes and permits a final tail or tiny peer window"

proc testWindowProbe(): CpsVoidFuture {.cps.} =
  # Hold the peer's advertised window at zero, then lose the update that
  # reopens it. The periodic checker must recover without another write.
  let remote = newUdpSocket()
  remote.bindAddr("127.0.0.1", 0)
  let mgr = newUtpManager(receiveLimit = 8192)
  mgr.start()
  let dial = mgr.utpConnect("127.0.0.1", remote.localPort())
  let syn = await remote.recvFrom(1500)
  doAssert decodeHeader(syn.data).windowSize == 8192
  let rx = newUtpSocket(0)
  var blocked = decodeHeader(rx.processIncoming(syn.data).response)
  blocked.windowSize = 0
  await remote.sendToAddr(encodeHeader(blocked), "127.0.0.1", mgr.port)
  let stream = await dial
  let sent = stream.write("q")
  let probe = await remote.recvFrom(1500)
  doAssert decodePacket(probe.data).payload == "q" and not sent.finished
  # The first probe arrived before free space was available.
  await remote.sendToAddr(encodeHeader(blocked), "127.0.0.1", mgr.port)
  let retry = await remote.recvFrom(1500)
  doAssert not sent.finished and decodeHeader(retry.data).seqNr == decodeHeader(probe.data).seqNr
  let delivered = rx.processIncoming(retry.data)
  doAssert delivered.payload == "q"
  await remote.sendToAddr(delivered.response, "127.0.0.1", mgr.port)
  await sent
  stream.close()
  remote.close()
  mgr.close()
  echo "PASS: a lost window update recovers with a single sequenced byte"

proc testReorderedFin(): CpsVoidFuture {.cps.} =
  let remote = newUdpSocket()
  remote.bindAddr("127.0.0.1", 0)
  let mgr = newUtpManager(receiveLimit = 4096)
  mgr.start()
  let accepted = mgr.utpAccept()
  let tx = newUtpSocket(20)
  await remote.sendToAddr(tx.makeSynPacket(), "127.0.0.1", mgr.port)
  let opened = await remote.recvFrom(1500)
  discard tx.processIncoming(opened.data)
  doAssert tx.wndSize == 4096
  let stream = await accepted
  let pending = stream.read(5)
  let head = tx.makeDataPacket("first")
  let tail = tx.makeDataPacket("last")
  let fin = tx.makeFinPacket()
  await remote.sendToAddr(tail, "127.0.0.1", mgr.port)
  let gap = await remote.recvFrom(1500)
  doAssert decodeHeader(gap.data).windowSize == 4092
  await remote.sendToAddr(fin, "127.0.0.1", mgr.port)
  let early = await remote.recvFrom(1500)
  doAssert decodeHeader(early.data).ackNr == decodeHeader(head).seqNr - 1
  doAssert not pending.finished and mgr.connectionCount == 1
  await remote.sendToAddr(head, "127.0.0.1", mgr.port)
  doAssert (await pending) == "first"
  doAssert (await stream.read(10)) == "last"
  doAssert (await stream.read(1)) == ""
  let finalAck = await remote.recvFrom(1500)
  doAssert decodeHeader(finalAck.data).ackNr == decodeHeader(fin).seqNr
  doAssert mgr.connectionCount == 0
  stream.close()
  remote.close()
  mgr.close()
  echo "PASS: reordered FIN drains both pending and buffered reads before EOF"

proc testSelectiveRecovery(): CpsVoidFuture {.cps.} =
  # A single ACK proving two holes must release both repairs immediately.
  # This scripted endpoint never asks the periodic retransmitter to run.
  let mgr = newUtpManager(route = NetworkRoute(bindAddress: "127.0.0.1"))
  mgr.start()
  let remote = newUdpSocket()
  remote.bindAddr("127.0.0.1", 0)
  let dial = mgr.utpConnect("127.0.0.1", remote.localPort())
  let syn = await remote.recvFrom(1500)
  let rx = newUtpSocket(0)
  await remote.sendToAddr(rx.processIncoming(syn.data).response, "127.0.0.1", mgr.port)
  let stream = await dial
  var proof = ""
  var i = 0
  while i < 5:
    await stream.write($i)
    let pkt = await remote.recvFrom(1500)
    doAssert decodePacket(pkt.data).payload == $i
    if i >= 2: proof = rx.processIncoming(pkt.data).response
    inc i
  doAssert decodePacket(proof).extensions[0].data == "\x0e\0\0\0"
  await remote.sendToAddr(proof, "127.0.0.1", mgr.port)
  let first = await withTimeout(remote.recvFrom(1500), 300)
  let second = await withTimeout(remote.recvFrom(1500), 300)
  doAssert rx.processIncoming(first.data).payload == "0"
  let tail = rx.processIncoming(second.data)
  doAssert tail.payload == "1234" and decodeHeader(tail.response).extension == 0
  await remote.sendToAddr(tail.response, "127.0.0.1", mgr.port)
  stream.close()
  remote.close()
  mgr.close()
  echo "PASS: one selective ACK triggers two immediate stream repairs before the RTO"

type CloseCase = enum loseData, loseFin, loseOpening, retire, resetPeer, reconnect, shutdown

proc closeCase(mode: CloseCase): CpsFuture[bool] {.cps.} =
  # A scripted peer drops exactly one packet. Keep the manager running,
  # just as a shared listener outlives each individual torrent stream.
  let mgr = newUtpManager(route = NetworkRoute(bindAddress: "127.0.0.1"))
  mgr.start()
  let remote = newUdpSocket()
  NetworkRoute(bindAddress: "127.0.0.1").bindDatagram(remote, AF_INET)
  let rx = newUtpSocket(90)
  let accepted = mgr.utpAccept()
  let syn = rx.makeSynPacket()
  await remote.sendToAddr(syn, "127.0.0.1", mgr.port)
  let opened = await remote.recvFrom(1500)
  if mode != loseOpening: discard rx.processIncoming(opened.data)
  let stream = await accepted
  await stream.write("final")
  if mode == retire:
    # A shared listener hands off a prefixed stream after peer retirement.
    let peer = dialPeer(newAsyncChannel[PeerEvent](), remote.localPort().uint16)
    peer.transport = ptUtp
    peer.commands.close()
    await peer.runIncoming(newPrefixedStream(stream.AsyncStream, "header"))
  else:
    stream.close()
  let body = await remote.recvFrom(1500)
  let last = await remote.recvFrom(1500)
  doAssert decodePacket(body.data).payload == "final"
  doAssert stream.closed and mgr.connectionCount == 0
  if mode == retire:
    doAssert decodeHeader(last.data).packetType == StReset
  else:
    doAssert decodeHeader(last.data).packetType == StFin
  case mode
  of loseData, loseFin, loseOpening:
    if mode == loseOpening:
      # Lose STATE and the first DATA. The exact SYN must recover the
      # retained write, even though no active application stream remains.
      await remote.sendToAddr(syn, "127.0.0.1", mgr.port)
      let repeated = await withTimeout(remote.recvFrom(1500), 800)
      doAssert decodeHeader(repeated.data).packetType == StState
      doAssert decodeHeader(repeated.data).seqNr == decodeHeader(opened.data).seqNr
      doAssert rx.processIncoming(repeated.data).stateChanged
      doAssert mgr.connectionCount == 0
    let received = rx.processIncoming(if mode == loseFin: body.data else: last.data)
    doAssert rx.state == usConnected
    await remote.sendToAddr(received.response, "127.0.0.1", mgr.port)
    let retry = await remote.recvFrom(1500)
    let lost = if mode == loseFin: last.data else: body.data
    doAssert decodeHeader(retry.data).seqNr == decodeHeader(lost).seqNr
    let delivered = rx.processIncoming(retry.data)
    doAssert received.payload & delivered.payload == "final"
    doAssert rx.state == usDestroyed and rx.bytesReceived == 5
    await remote.sendToAddr(delivered.response, "127.0.0.1", mgr.port)
  of reconnect:
    # The same endpoint and ID can be reused while the old FIN is missing.
    let second = mgr.utpAccept()
    let fresh = newUtpSocket(90)
    await remote.sendToAddr(fresh.makeSynPacket(), "127.0.0.1", mgr.port)
    let reply = await remote.recvFrom(1500)
    discard fresh.processIncoming(reply.data)
    let replacement = await second
    doAssert not replacement.closed and mgr.connectionCount == 1
  of shutdown: mgr.close()
  of resetPeer: await remote.sendToAddr(rx.makeResetPacket(), "127.0.0.1", mgr.port)
  of retire: discard
  # Cross a full RTO and one timer tick. Nothing from the old stream may
  # escape after acknowledgement, ownership change or abortive shutdown.
  let stale = remote.recvFrom(1500)
  await cpsSleep(1700)
  doAssert not stale.finished, $mode
  stale.cancel()
  remote.close()
  mgr.close()
  return true

proc testCloseRecovery(): CpsFuture[bool] {.cps.} =
  var checks: seq[CpsFuture[bool]]
  for mode in CloseCase: checks.add(closeCase(mode))
  for task in checks:
    let ok = await task
    doAssert ok
  echo "PASS: lost final DATA and FIN recover, resets, retirement, ID reuse and manager close stop retries"
  return true

proc testSameIdDifferentSenders(): CpsVoidFuture {.cps.} =
  # Two clients use the same receive ID on different source ports.
  # Alternate senders and repeat one source before switching back.
  let server = crossingManager()
  let a = crossingManager()
  let b = crossingManager()
  server.start()
  a.start()
  b.start()
  let outA = await a.utpConnect("127.0.0.1", server.port)
  let inA = await server.utpAccept()
  let outB = await b.utpConnect("127.0.0.1", server.port)
  let inB = await server.utpAccept()
  doAssert inA.remotePort == a.port and inB.remotePort == b.port
  doAssert server.connectionCount == 2
  await outA.write("ab")
  await outA.write("cd")
  await outB.write("ef")
  await outA.write("gh")
  doAssert (await inA.read(2)) == "ab"
  doAssert (await inB.read(2)) == "ef"
  doAssert (await inA.read(2)) == "cd"
  doAssert (await inA.read(2)) == "gh"
  a.close()
  b.close()
  server.close()
  echo "PASS: repeated uTP connection IDs remain isolated across source ports"

proc testReceiveFlow(): CpsFuture[bool] {.cps.} =
  await testSameIdDifferentSenders()
  await testSlowReader()
  await testReorderedFin()
  await testWindowTail()
  await testWindowProbe()
  await testSelectiveRecovery()
  return true

proc testShortWriteBudget(): CpsFuture[bool] {.cps.} =
  # A long chain of immediately completed writes used to bypass every
  # send budget. Use small payloads so the initial congestion window alone
  # would otherwise admit all 96 writes without polling.
  let route = NetworkRoute(bindAddress: "127.0.0.1")
  let server = newUtpManager(route = route)
  let client = newUtpManager(route = route)
  server.start()
  client.start()
  let accept = server.utpAccept()
  let output = await client.utpConnect("127.0.0.1", server.port)
  let input = await accept
  let acceptOther = server.utpAccept()
  let other = await client.utpConnect("127.0.0.1", server.port)
  let otherInput = await acceptOther
  var expected = ""
  var firstDeferred = -1
  let started = getEventLoop().stats.tickCount
  for i in 0 ..< 96:
    let frame = $char(32 + i)
    expected.add(frame)
    let sent = output.write(frame)
    if not sent.finished and firstDeferred < 0:
      firstDeferred = i
      # Changing streams cannot circumvent the shared turn allowance.
      let next = other.write("other")
      doAssert not next.finished
      await next
    await sent
  doAssert firstDeferred in 1 .. 32
  doAssert getEventLoop().stats.tickCount > started
  var actual = ""
  while actual.len < expected.len:
    let chunk = await input.read(expected.len - actual.len)
    doAssert chunk.len > 0
    actual.add(chunk)
  doAssert actual == expected
  let marker = await otherInput.read(5)
  doAssert marker == "other"
  other.close()
  otherInput.close()
  output.close()
  input.close()
  client.close()
  server.close()
  echo "PASS: short writes share the reactor budget and preserve payload order"
  return true

proc testBurstAcks(shortBudget = false) =
  # Queue whole bursts before polling. Check ACKs on the wire, including a
  # sender wrapping through zero and a partially paired 64-packet budget.
  const Limit = 16 * 1024
  let mgr = newUtpManager(receiveLimit = Limit, route = NetworkRoute(bindAddress: "127.0.0.1"))
  # Measure the exact packet-count boundary independently of host load.
  # A wall-time yield also flushes the pending cumulative ACK.
  mgr.start(receiveBudgetUs = if shortBudget: 1 else: 1_000_000)
  let accepted = mgr.utpAccept()
  let remote = newUdpSocket()
  remote.bindAddr("127.0.0.1", 0)
  var replies: seq[string]
  remote.onRecv(UtpMaxDatagramSize,
    proc(data: string, srcAddr: Sockaddr_storage, addrLen: SockLen) = replies.add(data))

  proc exchange(frames: openArray[string], responses = -1): seq[int] =
    replies.setLen(0)
    for frame in frames:
      doAssert remote.trySendToAddr(frame, "127.0.0.1", mgr.port)
    let deadline = getMonoTime() + initDuration(seconds = 2)
    when defined(macosx):
      # sendto returns before loopback delivery on Darwin. The test
      # requires a single pre-existing backlog, even on a busy machine.
      var queued: cint
      while queued < frames.len:
        var size = SockLen(sizeof(queued))
        doAssert getsockopt(mgr.udpSock.fd, SOL_SOCKET, queuedDatagrams, addr queued, addr size) == 0
        doAssert getMonoTime() < deadline, "Incomplete loopback backlog"
    let count = if responses >= 0: responses else: max(1, frames.len)
    while replies.len < count and getMonoTime() < deadline:
      discard getEventLoop().poll()
    discard getEventLoop().poll()
    for reply in replies:
      let hdr = decodeHeader(reply)
      doAssert hdr.packetType == StState
      result.add(hdr.ackNr.int)

  let tx = newUtpSocket(20)
  tx.seqNr = 65533
  doAssert exchange([tx.makeSynPacket()]) == @[65533]
  discard tx.processIncoming(replies[0])
  let input = accepted.read()
  let body = repeat('a', 160)
  proc packet(): string = tx.makeDataPacket(body)
  if shortBudget:
    # Count turns instead of timing a CI machine. A one-microsecond slice
    # cannot consume 64 datagrams and their ACKs in a single readiness turn.
    privateAccess(UtpStream)
    replies.setLen(0)
    for i in 0 ..< 64:
      doAssert remote.trySendToAddr(packet(), "127.0.0.1", mgr.port)
    let deadline = getMonoTime() + initDuration(seconds = 2)
    var turns = 0
    while input.sock.readableBytes < body.len * 64:
      doAssert getMonoTime() < deadline
      let before = input.sock.readableBytes
      discard getEventLoop().poll()
      if input.sock.readableBytes > before: inc turns
    doAssert turns > 1
    while replies.len == 0 or decodeHeader(replies[^1]).ackNr != tx.seqNr - 1:
      doAssert getMonoTime() < deadline
      discard getEventLoop().poll()
    doAssert input.read(65536).read() == repeat(body, 64)
    input.close()
    mgr.close()
    remote.close()
    echo "PASS: time-limited uTP receives yield, rearm and flush the last ACK"
    return
  var burst: seq[string]
  var expected: seq[int]
  for i in 0 .. 64:
    # First DATA, pairs (1,2) ... (61,62), tail of this batch, next batch.
    when compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil)):
      if i mod 2 == 0 or i == 63: expected.add(tx.seqNr.int)
    else:
      expected.add(tx.seqNr.int) # older runtimes have no burst-end hook
    burst.add(packet())
  doAssert exchange(burst, expected.len) == expected
  doAssert decodeHeader(replies[^1]).windowSize.int == Limit - 65 * body.len
  doAssert input.read(65536).read() == repeat(body, 65)
  doAssert exchange([]) == @[expected[^1]] # immediate receive window update
  doAssert decodeHeader(replies[0]).windowSize.int == Limit

  # A waiting reader may advertise a fresh window in the same dispatch.
  let waiting = input.read(body.len)
  let a = tx.seqNr.int
  doAssert exchange([packet(), packet()]) == @[a, a + 1]
  doAssert waiting.read() == body
  let b = tx.seqNr.int
  let head = packet()
  let missing = packet()
  let late = packet()
  doAssert exchange([head, late, late, missing]) == @[b, b, b, b + 2]
  let c = tx.seqNr.int
  var invalid = tx.makeStatePacket()
  invalid[0] = char(0) # unsupported version
  doAssert exchange([packet(), "!", packet(), tx.makeStatePacket(), packet(), invalid,
                     packet()], 4) == @[c, c + 1, c + 2, c + 3]
  let d = tx.seqNr.int
  let first = packet()
  var sack = decodePacket(packet())
  sack.header.extension = 1
  sack.extensions.add((1'u8, "\0\0\0\0"))
  doAssert exchange([first, encodePacket(sack), packet(), tx.makeDataPacket("x"), packet()]) ==
    @[d, d + 1, d + 2, d + 3, d + 4]
  when compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil)):
    # Tiny control bursts also pair. A probe and the end of the burst
    # still force immediate acknowledgments.
    let seq = tx.seqNr.int
    let controls = [tx.makeDataPacket(repeat('a', 17)), tx.makeDataPacket(repeat('b', 17)),
                    tx.makeDataPacket("x"), tx.makeDataPacket(repeat('c', 17))]
    doAssert exchange(controls, 3) == @[seq + 1, seq + 2, seq + 3]
  let e = tx.seqNr.int
  var windows: seq[string]
  for i in 0 ..< 3:
    var zero = decodePacket(packet())
    zero.header.windowSize = 0
    windows.add(encodePacket(zero))
  windows.add(packet())
  windows.add(packet())
  doAssert exchange(windows) == @[e, e + 1, e + 2, e + 3, e + 4]

  # A different connection on the same endpoint also breaks adjacency.
  let peer = newUtpSocket(40)
  doAssert exchange([peer.makeSynPacket()]) == @[1]
  discard peer.processIncoming(replies[0])
  let f = tx.seqNr.int
  doAssert exchange([packet(), peer.makeDataPacket(body), packet(), peer.makeDataPacket(body),
                     packet()]) == @[f, 2, f + 1, 3, f + 2]
  # A reordered FIN keeps the tail immediate until the stream closes.
  let tail = [packet(), packet(), packet()]
  doAssert exchange([tx.makeFinPacket(), tail[0], tail[1], tail[2]]) ==
    @[f + 2, f + 3, f + 4, f + 6]

  # Leave less than two packets of receive capacity on the other stream.
  var fill: seq[string]
  for i in 0 ..< 10: fill.add(peer.makeDataPacket(repeat('b', UtpMaxPayload)))
  let fillAcks = exchange(fill, 6)
  doAssert fillAcks[^1] == (peer.seqNr - 1).int
  doAssert decodeHeader(replies[^1]).windowSize.int < 2 * MaxPacketSize
  let g = peer.seqNr.int
  doAssert exchange([peer.makeDataPacket(body), peer.makeDataPacket(body),
                     peer.makeFinPacket()]) == @[g, g + 1, g + 2]
  input.close()
  mgr.close()
  remote.close()
  echo "PASS: cumulative uTP ACKs stay within ordinary pairs and one receive burst"

# Main — run all tests
echo "uTP Stream Tests"
echo "================"
echo ""

block:
  let loop = getEventLoop()

  # Test connect/accept and data transfer
  block:
    let fut = testConnectAccept()
    var ticks = 0
    while not fut.finished and ticks < 300000:
      loop.tick()
      ticks += 1
    if fut.hasError:
      echo "ERROR: testConnectAccept: " & fut.getError().msg
      quit(1)
    if not fut.finished:
      echo "TIMEOUT: testConnectAccept"
      quit(1)

  # Test connect timeout
  block:
    let fut = testConnectTimeout()
    var ticks = 0
    while not fut.finished and ticks < 100000:
      loop.tick()
      ticks += 1
    if fut.hasError:
      echo "ERROR: testConnectTimeout: " & fut.getError().msg
      quit(1)
    if not fut.finished:
      echo "TIMEOUT: testConnectTimeout"
      quit(1)

  # Test buffered read
  block:
    let fut = testBufferedRead()
    var ticks = 0
    while not fut.finished and ticks < 300000:
      loop.tick()
      ticks += 1
    if fut.hasError:
      echo "ERROR: testBufferedRead: " & fut.getError().msg
      quit(1)
    if not fut.finished:
      echo "TIMEOUT: testBufferedRead"
      quit(1)

  # Test EOF on close
  block:
    let fut = testEofOnClose()
    var ticks = 0
    while not fut.finished and ticks < 300000:
      loop.tick()
      ticks += 1
    if fut.hasError:
      echo "ERROR: testEofOnClose: " & fut.getError().msg
      quit(1)
    if not fut.finished:
      echo "TIMEOUT: testEofOnClose"
      quit(1)

testBurstAcks()
when compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil, 1)) or
    (compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil)) and
     compiles(getEventLoop().disarm(default(UdpSocket).fd))):
  testBurstAcks(shortBudget = true)
doAssert runCps(withTimeout(testShortWriteBudget(), 10000))
when defined(testUtpCancellationMt):
  let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
doAssert runCps(withTimeout(testDialCancellation(), 5000))
doAssert runCps(withTimeout(testSynAdmission(), 5000))
doAssert runCps(withTimeout(testReceiveFlow(), 10000))
doAssert runCps(withTimeout(testCloseRecovery(), 6000))
when defined(testUtpCancellationMt):
  shutdownMtRuntime(mt)
echo ""
echo "All uTP stream tests passed!"
