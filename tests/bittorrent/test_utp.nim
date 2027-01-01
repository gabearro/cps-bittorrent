## Tests for BEP 29: uTorrent Transport Protocol (uTP).

import std/[deques, strutils]
import cps/bittorrent/utp

block test_header_encode_decode_roundtrip:
  let hdr = UtpPacketHeader(
    packetType: StSyn,
    version: UtpVersion,
    extension: 0,
    connectionId: 12345,
    timestamp: 1000000,
    timestampDiff: 500,
    windowSize: 65536,
    seqNr: 1,
    ackNr: 0
  )
  let encoded = encodeHeader(hdr)
  assert encoded.len == UtpHeaderSize
  let decoded = decodeHeader(encoded)
  assert decoded.packetType == StSyn
  assert decoded.version == UtpVersion
  assert decoded.connectionId == 12345
  assert decoded.timestamp == 1000000
  assert decoded.timestampDiff == 500
  assert decoded.windowSize == 65536
  assert decoded.seqNr == 1
  assert decoded.ackNr == 0
  echo "PASS: header encode/decode roundtrip"

block fixed_wire_header:
  # A round trip alone would also accept symmetric byte-order mistakes.
  let header = UtpPacketHeader(packetType: StState, version: 1, extension: 1,
    connectionId: 0x0203, timestamp: 0x04050607, timestampDiff: 0x08090a0b,
    windowSize: 0x0c0d0e0f, seqNr: 0x1011, ackNr: 0x1213)
  let wire = "\x21\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13"
  doAssert encodeHeader(header) == wire
  doAssert decodeHeader(wire) == header

block receive_extension_payload:
  # Empty DATA still advances the sequence. A gap grants ownership of
  # its successor to the receive queue until the missing payload arrives.
  for buffered in [false, true]:
    let rx = newUtpSocket(1)
    rx.state = usConnected
    proc frame(seqNr: uint16, body: string): string =
      encodePacket(UtpPacket(
        header: UtpPacketHeader(packetType: StData, version: 1, extension: 42, seqNr: seqNr),
        extensions: @[(42'u8, "skip"), (43'u8, "also")], payload: body))
    var late = frame(3, "tail")
    discard rx.processIncoming(late, buffered)
    late[^1] = '!'
    discard rx.processIncoming(frame(1, ""), buffered)
    doAssert rx.ackNr == 1 and rx.bytesReceived == 0
    var first = frame(2, "a\0b")
    let delivered = rx.processIncoming(first, buffered)
    first[^1] = '!'
    doAssert rx.ackNr == 3 and rx.bytesReceived == 7
    if buffered:
      doAssert delivered.payload == "" and rx.takeReceived(100) == "a\0btail"
    else:
      doAssert delivered.payload == "a\0btail" and rx.readableBytes == 0

block test_header_too_short:
  var caught = false
  try:
    discard decodeHeader("too short")
  except ValueError:
    caught = true
  assert caught, "should raise on short packet"
  echo "PASS: header too short"

block test_packet_encode_decode_roundtrip:
  let pkt = UtpPacket(
    header: UtpPacketHeader(
      packetType: StData,
      version: UtpVersion,
      extension: 0,
      connectionId: 5000,
      timestamp: 2000000,
      timestampDiff: 100,
      windowSize: 1048576,
      seqNr: 42,
      ackNr: 41
    ),
    payload: "Hello, uTP!"
  )
  let encoded = encodePacket(pkt)
  let decoded = decodePacket(encoded)
  assert decoded.header.packetType == StData
  assert decoded.header.connectionId == 5000
  assert decoded.header.seqNr == 42
  assert decoded.header.ackNr == 41
  assert decoded.payload == "Hello, uTP!"
  echo "PASS: packet encode/decode roundtrip"

block test_wrong_version:
  var pkt = UtpPacket(
    header: UtpPacketHeader(
      packetType: StData,
      version: 2,  # Wrong version
      connectionId: 100,
      timestamp: 0,
      windowSize: 65536,
      seqNr: 1,
      ackNr: 0
    )
  )
  let encoded = encodePacket(pkt)
  var caught = false
  try:
    discard decodePacket(encoded)
  except ValueError:
    caught = true
  assert caught, "should reject wrong version"
  echo "PASS: wrong version rejection"

block test_new_utp_socket:
  let sock = newUtpSocket(100)
  assert sock.state == usIdle
  assert sock.connectionId == 100
  assert sock.sendConnectionId == 101
  assert sock.seqNr == 1
  assert sock.ackNr == 0
  assert sock.maxWindow == 2 * MaxPacketSize  # Slow start initial window
  assert sock.curWindow == 0
  echo "PASS: newUtpSocket"

block test_syn_packet:
  let sock = newUtpSocket(200)
  let synData = sock.makeSynPacket()
  assert sock.state == usSynSent
  assert sock.seqNr == 2  # Incremented after SYN

  let decoded = decodeHeader(synData)
  assert decoded.packetType == StSyn
  assert decoded.version == UtpVersion
  assert decoded.connectionId == 200
  assert decoded.seqNr == 1
  echo "PASS: makeSynPacket"

block test_syn_requires_current_ack:
  for opening in [1'u16, high(uint16)]:
    let client = newUtpSocket(122)
    let remote = newUtpSocket(0)
    client.seqNr = opening
    let reply = remote.processIncoming(client.makeSynPacket()).response
    let started = client.lastRecvTime
    let window = client.wndSize
    for mistake in 0 .. 2:
      var wrong = decodeHeader(reply)
      case mistake
      of 0: inc wrong.connectionId
      of 1: inc wrong.ackNr
      else: dec wrong.ackNr
      wrong.windowSize = 0
      doAssert not client.processIncoming(encodeHeader(wrong)).stateChanged
      wrong.packetType = StReset
      doAssert not client.processIncoming(encodeHeader(wrong)).stateChanged
      doAssert client.state == usSynSent and client.ackNr == 0
      doAssert client.lastRecvTime == started and client.wndSize == window
    doAssert client.processIncoming(reply).stateChanged and client.state == usConnected
  echo "PASS: stale STATE and RESET cannot change a pending SYN, including at sequence wrap"

block retransmittedOpen:
  for start in [1'u16, high(uint16)]:
    let dial = newUtpSocket(122)
    let accept = newUtpSocket(0)
    accept.seqNr = start
    let syn = dial.makeSynPacket()
    let lost = accept.processIncoming(syn).response
    let first = accept.makeDataPacket("first")
    let second = accept.makeDataPacket("next")
    let next = accept.seqNr
    let retry = accept.processIncoming(syn).response
    doAssert decodeHeader(retry).seqNr == decodeHeader(lost).seqNr
    doAssert accept.seqNr == next and accept.bytesAcked == 0
    doAssert dial.processIncoming(retry).stateChanged
    let gap = dial.processIncoming(second)
    doAssert gap.payload.len == 0
    discard accept.processIncoming(gap.response)
    doAssert accept.bytesAcked == 4 and accept.curWindow == 5
    let filled = dial.processIncoming(first)
    doAssert filled.payload == "firstnext"
    discard accept.processIncoming(filled.response)
    doAssert accept.curWindow == 0 and accept.bytesAcked == 9
    doAssert decodeHeader(accept.makeDataPacket("last")).seqNr == next
    doAssert accept.processIncoming(dial.makeDataPacket("inbound")).payload == "inbound"
    doAssert accept.processIncoming(syn).response.len == 0
  echo "PASS: resending a lost SYN reply keeps all early data readable exactly once"

block reorderedReceiveWindows:
  for start in [1'u16, high(uint16)]:
    let rx = newUtpSocket(123, receiveLimit = 1500)
    let tx = newUtpSocket(0)
    tx.seqNr = start
    discard rx.processIncoming(tx.processIncoming(rx.makeSynPacket()).response)
    let packet = repeat('d', 750)
    var earlier = decodeHeader(rx.processIncoming(tx.makeDataPacket(packet), true).response)
    var full = decodeHeader(rx.processIncoming(tx.makeDataPacket(packet), true).response)
    earlier.timestamp = high(uint32) - 10
    full.timestamp = high(uint32) - 1
    discard tx.processIncoming(encodeHeader(full))
    doAssert tx.wndSize == 0 and tx.bytesAcked == 1500
    discard tx.processIncoming(encodeHeader(earlier))
    doAssert tx.wndSize == 0 and tx.sendWindowAvailable() == 0
    doAssert rx.takeReceived(high(int)) == packet & packet
    var read = decodeHeader(rx.windowUpdate())
    read.timestamp = 2
    doAssert read.ackNr == full.ackNr
    discard tx.processIncoming(encodeHeader(read))
    doAssert tx.sendWindowAvailable() == 1500
    discard tx.processIncoming(encodeHeader(full))
    doAssert tx.sendWindowAvailable() == 1500 and tx.bytesAcked == 1500
  echo "PASS: stale reports cannot reopen or close newer windows at sequence or time wrap"

block test_state_packet:
  let sock = newUtpSocket(300)
  sock.ackNr = 5
  let stateData = sock.makeStatePacket()
  let decoded = decodeHeader(stateData)
  assert decoded.packetType == StState
  assert decoded.connectionId == 301  # sendConnectionId
  assert decoded.ackNr == 5
  echo "PASS: makeStatePacket"

block test_data_packet:
  let sock = newUtpSocket(400)
  sock.state = usConnected
  let payload = "test data payload"
  let dataPacket = sock.makeDataPacket(payload)

  assert sock.seqNr == 2  # Incremented
  assert sock.curWindow == payload.len
  assert sock.outBuffer.len == 1

  let decoded = decodePacket(dataPacket)
  assert decoded.header.packetType == StData
  assert decoded.header.connectionId == 401
  assert decoded.payload == payload
  echo "PASS: makeDataPacket"

block data_packet_ownership:
  let sock = newUtpSocket(401)
  sock.state = usConnected
  var src = "x" & repeat("abc\0", 300) & "y"
  sock.queueDataPacket(src.toOpenArray(1, src.high - 1))
  src[3] = 'z'
  var copy = sock.makeDataPacket("tail")
  copy[^1] = '!'
  doAssert sock.outBuffer.len == 2 and sock.curWindow == 1204
  doAssert decodePacket(sock.outBuffer.peekFirst().data).payload == repeat("abc\0", 300)
  doAssert decodePacket(sock.outBuffer.peekLast().data).payload == "tail"
  doAssert sock.outBuffer.peekFirst().seqNr + 1 == sock.outBuffer.peekLast().seqNr
  echo "PASS: queued DATA preserves exact ranges independently of callers and retransmissions"

block test_fin_packet:
  let sock = newUtpSocket(500)
  let finData = sock.makeFinPacket()
  assert sock.state == usFinSent
  assert sock.seqNr == 2

  let decoded = decodeHeader(finData)
  assert decoded.packetType == StFin
  assert decoded.connectionId == 501
  echo "PASS: makeFinPacket"

block test_reset_packet:
  let sock = newUtpSocket(600)
  let resetData = sock.makeResetPacket()
  assert sock.state == usReset

  let decoded = decodeHeader(resetData)
  assert decoded.packetType == StReset
  echo "PASS: makeResetPacket"

block test_connection_handshake:
  ## Simulate initiator (client) and responder (server) handshake.
  let client = newUtpSocket(700)
  let server = newUtpSocket(0)  # Will be set from SYN

  # Client sends SYN
  let synData = client.makeSynPacket()
  assert client.state == usSynSent

  # Server processes SYN
  let serverResp = server.processIncoming(synData)
  assert server.state == usConnected
  assert serverResp.response.len > 0  # STATE packet
  assert serverResp.stateChanged

  # Client processes STATE (SYN-ACK)
  let clientResp = client.processIncoming(serverResp.response)
  assert client.state == usConnected
  assert clientResp.stateChanged
  echo "PASS: connection handshake"

block test_data_transfer:
  ## Simulate data transfer after handshake.
  let client = newUtpSocket(800)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Client sends data
  let payload = "Hello from client!"
  let dataPacket = client.makeDataPacket(payload)

  # Server receives data
  let dataResp = server.processIncoming(dataPacket)
  assert dataResp.payload == payload
  assert dataResp.response.len > 0  # ACK
  assert server.bytesReceived == payload.len.int64

  # Client receives ACK
  discard client.processIncoming(dataResp.response)
  assert client.bytesAcked == payload.len.int64
  echo "PASS: data transfer"

block test_fin_close:
  ## Simulate connection close via FIN.
  let client = newUtpSocket(900)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Client sends FIN
  let finData = client.makeFinPacket()
  assert client.state == usFinSent

  # Server receives FIN
  let finResp = server.processIncoming(finData)
  assert server.state == usDestroyed
  assert finResp.response.len > 0  # Final ACK
  assert finResp.stateChanged

  # Client receives final ACK
  let closeResp = client.processIncoming(finResp.response)
  assert client.state == usDestroyed
  assert closeResp.stateChanged
  echo "PASS: FIN close"

block test_reset_close:
  ## Simulate connection reset.
  let client = newUtpSocket(1000)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Server sends RESET
  let resetData = server.makeResetPacket()
  assert server.state == usReset

  # Client receives RESET
  let resetResp = client.processIncoming(resetData)
  assert client.state == usReset
  assert resetResp.stateChanged
  echo "PASS: RESET close"

block test_can_send:
  let sock = newUtpSocket(1100)
  assert not sock.canSend()  # Not connected

  sock.state = usConnected
  assert sock.canSend()  # Connected, window open

  sock.curWindow = sock.maxWindow  # Window full
  assert not sock.canSend()
  echo "PASS: canSend"

block test_send_window_available:
  let sock = newUtpSocket(1200)
  assert sock.sendWindowAvailable() == 0  # Not connected

  sock.state = usConnected
  let avail = sock.sendWindowAvailable()
  assert avail > 0
  assert avail <= sock.maxWindow
  echo "PASS: sendWindowAvailable"

block test_out_of_order_buffering:
  ## Simulate out-of-order packet delivery.
  let client = newUtpSocket(1300)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Client sends two data packets
  let data1 = client.makeDataPacket("first")
  let data2 = client.makeDataPacket("second")

  # Server receives packet 2 first (out of order)
  let resp2 = server.processIncoming(data2)
  assert resp2.payload == ""  # Buffered, not delivered
  assert server.inBuffer.len == 1

  # Server receives packet 1
  let resp1 = server.processIncoming(data1)
  assert resp1.payload == "firstsecond"  # Both delivered in order
  assert server.inBuffer.len == 0
  echo "PASS: out-of-order buffering"

block test_multiple_data_packets:
  ## Send multiple packets in sequence.
  let client = newUtpSocket(1400)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  var totalReceived = 0
  for i in 0 ..< 5:
    let payload = "packet" & $i
    let pkt = client.makeDataPacket(payload)
    let resp = server.processIncoming(pkt)
    assert resp.payload == payload
    totalReceived += payload.len
    # ACK back
    if resp.response.len > 0:
      discard client.processIncoming(resp.response)

  assert server.bytesReceived == totalReceived.int64
  echo "PASS: multiple data packets"

block test_packet_with_extensions:
  let pkt = UtpPacket(
    header: UtpPacketHeader(
      packetType: StData,
      version: UtpVersion,
      extension: 1,  # Selective ACK extension
      connectionId: 1500,
      timestamp: 0,
      windowSize: 65536,
      seqNr: 1,
      ackNr: 0
    ),
    extensions: @[(1'u8, "\x00\x01\x00\x00")],  # SACK data
    payload: "with ext"
  )
  let encoded = encodePacket(pkt)
  let decoded = decodePacket(encoded)
  assert decoded.extensions.len == 1
  assert decoded.extensions[0].kind == 1
  assert decoded.extensions[0].data == "\x00\x01\x00\x00"
  assert decoded.payload == "with ext"
  echo "PASS: packet with extensions"

block test_simultaneous_fin:
  ## Both sides send FIN simultaneously.
  let client = newUtpSocket(1600)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Both send FIN
  let clientFin = client.makeFinPacket()
  let serverFin = server.makeFinPacket()
  assert client.state == usFinSent
  assert server.state == usFinSent

  # Client receives server's FIN
  let clientResp = client.processIncoming(serverFin)
  assert client.state == usDestroyed

  # Server receives client's FIN
  let serverResp = server.processIncoming(clientFin)
  assert server.state == usDestroyed
  echo "PASS: simultaneous FIN"

block test_shared_receive_budget:
  let tx = newUtpSocket(1)
  let rx = newUtpSocket(0, receiveLimit = 4096)
  rx.maxWindow = 1  # Sending congestion is independent from receiving.
  doAssert newUtpSocket(1, receiveLimit = 0).receiveWindow == UtpMaxDatagramSize
  doAssert newUtpSocket(1, receiveLimit = high(int)).receiveWindow == DefaultWindowSize
  discard tx.processIncoming(rx.processIncoming(tx.makeSynPacket()).response)
  doAssert tx.wndSize == 4096
  let a = tx.makeDataPacket(repeat('a', 1300))
  let b = tx.makeDataPacket(repeat('b', 1300))
  let c = tx.makeDataPacket(repeat('c', 1300))
  let d = tx.makeDataPacket(repeat('d', 196))
  let e = tx.makeDataPacket("e")
  template deliver(pkt: untyped): untyped =
    decodeHeader(rx.processIncoming(pkt, bufferPayload = true).response)
  doAssert deliver(b).windowSize == 2796
  doAssert deliver(b).windowSize == 2796
  doAssert deliver(c).windowSize == 1496
  doAssert rx.inBuffer.len == 2 and rx.readableBytes == 0
  # Reserve space for the missing packet. This packet remains unacknowledged.
  doAssert deliver(d).windowSize == 1496
  doAssert rx.inBuffer.len == 2
  doAssert deliver(a).windowSize == 196
  doAssert rx.inBuffer.len == 0 and rx.readableBytes == 3900
  let full = deliver(d)
  doAssert full.windowSize == 0
  let refused = deliver(e)
  doAssert refused.ackNr == full.ackNr and refused.windowSize == 0
  discard tx.processIncoming(encodeHeader(refused))
  doAssert rx.readableBytes == 4096 and rx.bytesReceived == 4096
  doAssert rx.takeReceived(1) == "a"
  let update = rx.windowUpdate()
  doAssert decodeHeader(update).windowSize == 1
  doAssert rx.windowUpdate().len == 0
  let retry = tx.processIncoming(update).response
  doAssert decodeHeader(retry).seqNr == decodeHeader(e).seqNr
  doAssert deliver(retry).ackNr == full.ackNr + 1
  doAssert rx.takeReceived(5000) ==
    repeat('a', 1299) & repeat('b', 1300) & repeat('c', 1300) & repeat('d', 196) & "e"
  doAssert rx.readableBytes == 0 and rx.receiveWindow == 4096
  doAssert rx.bytesReceived == 4097
  echo "PASS: unread and reordered payload share a receive window with room for gaps"

block test_ring_wraps:
  let rx = newUtpSocket(0, receiveLimit = 2048)
  let tx = newUtpSocket(1)
  discard tx.processIncoming(rx.processIncoming(tx.makeSynPacket()).response)
  var pending = ""
  for i in 0 ..< 500:
    let data = repeat(char(i mod 256), min(rx.receiveWindow, 1 + (379 * i) mod 1400))
    let packet = rx.processIncoming(tx.makeDataPacket(data), bufferPayload = true)
    discard tx.processIncoming(packet.response)
    pending.add(data)
    let n = min(pending.len, (97 * i) mod 1139)
    doAssert rx.takeReceived(n) == pending.substr(0, n - 1)
    pending = pending.substr(n)
    doAssert rx.readableBytes == pending.len and rx.receiveWindow == 2048 - pending.len
    doAssert rx.receiveBuffer.len <= 2048
  doAssert rx.takeReceived(high(int)) == pending
  doAssert rx.readableBytes == 0
  echo "PASS: partial reads and appends wrap without shifting or growing the receive ring"

block test_tiny_reorder_limit:
  let rx = newUtpSocket(1)
  rx.state = usConnected
  proc packet(seqNr: uint16): string =
    encodeHeader(UtpPacketHeader(packetType: StData, version: UtpVersion,
                                seqNr: seqNr, windowSize: 4096)) & char(seqNr mod 256)
  for i in countdown(1 + UtpMaxReorderPackets, 2):
    discard rx.processIncoming(packet(i.uint16))
  discard rx.processIncoming(packet(uint16(UtpMaxReorderPackets + 2)))
  doAssert rx.inBuffer.len == UtpMaxReorderPackets
  let data = rx.processIncoming(packet(1)).payload
  doAssert data.len == 1 + UtpMaxReorderPackets
  for i, c in data: doAssert c == char((i + 1) mod 256)
  doAssert rx.inBuffer.len == 0 and rx.receiveWindow == DefaultWindowSize
  echo "PASS: tiny reorder metadata stays bounded through reverse-order delivery"

block test_fin_after_gap_across_wrap:
  let tx = newUtpSocket(2)
  let rx = newUtpSocket(0)
  tx.seqNr = 65533
  discard tx.processIncoming(rx.processIncoming(tx.makeSynPacket()).response)
  let a = tx.makeDataPacket("a")
  let b = tx.makeDataPacket("b")
  let c = tx.makeDataPacket("c")
  let fin = tx.makeFinPacket()
  discard rx.processIncoming(c)
  let early = rx.processIncoming(fin)
  doAssert not early.stateChanged and decodeHeader(early.response).ackNr == 65533
  discard tx.processIncoming(early.response)
  doAssert tx.state == usFinSent
  discard rx.processIncoming(fin)
  doAssert rx.processIncoming(a).payload == "a"
  doAssert rx.state == usConnected and rx.ackNr == 65534
  let tail = rx.processIncoming(b)
  doAssert tail.payload == "bc" and tail.stateChanged
  doAssert rx.state == usDestroyed and decodeHeader(tail.response).ackNr == 1
  doAssert rx.bytesReceived == 3
  discard tx.processIncoming(tail.response)
  doAssert tx.state == usDestroyed
  echo "PASS: FIN waits for the last missing DATA through sequence wrap"

echo "All uTP tests passed!"
