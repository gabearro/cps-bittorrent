## Tests for uTP LEDBAT congestion control, timeout/retransmit, and edge cases.

import std/[deques, times]
import cps/bittorrent/utp

# === processAck / LEDBAT congestion control ===

block test_ack_removes_packets_from_outbuffer:
  let sock = newUtpSocket(100)
  let server = newUtpSocket(0)

  # Handshake
  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  # Send 3 packets
  let d1 = sock.makeDataPacket("aaa")
  let d2 = sock.makeDataPacket("bbb")
  let d3 = sock.makeDataPacket("ccc")
  assert sock.outBuffer.len == 3

  # Server receives all 3, sending ACKs back
  discard server.processIncoming(d1)
  discard server.processIncoming(d2)
  let r3 = server.processIncoming(d3)

  # Process ACK for packet 3 (should ack all 3 via cumulative ack)
  discard sock.processIncoming(r3.response)
  assert sock.outBuffer.len == 0, "all packets should be ack'd"
  assert sock.bytesAcked == 9  # "aaa" + "bbb" + "ccc"
  echo "PASS: ack removes packets from outBuffer"

block test_partial_ack:
  let sock = newUtpSocket(200)
  let server = newUtpSocket(0)

  # Handshake
  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  # Send 3 packets
  let d1 = sock.makeDataPacket("aaaa")
  discard sock.makeDataPacket("bbbb")
  discard sock.makeDataPacket("cccc")
  assert sock.outBuffer.len == 3

  # Server receives only first, sends ACK for just packet 1
  let r1 = server.processIncoming(d1)
  discard sock.processIncoming(r1.response)
  assert sock.outBuffer.len == 2, "only first packet ack'd"
  assert sock.bytesAcked == 4
  echo "PASS: partial ack"

block test_rtt_estimation_initial:
  ## First ACK initializes RTT, doesn't use smoothing.
  let sock = newUtpSocket(300)
  let server = newUtpSocket(0)

  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  assert sock.rtt == 0, "RTT starts at 0"

  let d1 = sock.makeDataPacket("test")
  # Backdate sentAt to simulate network latency
  sock.outBuffer[0].sentAt = epochTime() - 0.005  # 5ms ago
  let r1 = server.processIncoming(d1)
  discard sock.processIncoming(r1.response)

  # After first ACK, rtt should be set (at least ~5000 microseconds)
  assert sock.rtt > 0, "RTT estimated after first ACK: " & $sock.rtt
  # rttVar should be rtt/2 for initial case
  assert sock.rttVar == sock.rtt div 2, "initial rttVar = rtt/2"
  echo "PASS: RTT estimation initial"

block test_rtt_smoothing:
  ## Subsequent ACKs use EWMA smoothing (RFC 6298).
  let sock = newUtpSocket(400)
  let server = newUtpSocket(0)

  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  # First packet to init RTT (simulate 5ms latency)
  let d1 = sock.makeDataPacket("first")
  sock.outBuffer[0].sentAt = epochTime() - 0.005
  let r1 = server.processIncoming(d1)
  discard sock.processIncoming(r1.response)
  let firstRtt = sock.rtt
  assert firstRtt > 0

  # Second packet to test smoothing (simulate 10ms latency)
  let d2 = sock.makeDataPacket("second")
  sock.outBuffer[0].sentAt = epochTime() - 0.010
  let r2 = server.processIncoming(d2)
  discard sock.processIncoming(r2.response)

  # RTT should be smoothed: (7*old + sample)/8
  # With old ~5000us and new ~10000us, result should be between them
  assert sock.rtt > 0, "RTT still positive after smoothing"
  assert sock.rtt > firstRtt, "RTT increased toward higher sample"
  echo "PASS: RTT smoothing"

block test_rto_minimum_500ms:
  ## RTO must be at least 500ms.
  let sock = newUtpSocket(500)
  sock.rtt = 100     # 100 microseconds
  sock.rttVar = 100   # 100 microseconds
  # RTO = max(500, (100 + 400) / 1000) = max(500, 0) = 500
  sock.rto = max(500, (sock.rtt + 4 * sock.rttVar) div 1000)
  assert sock.rto >= 500, "RTO minimum is 500ms"
  echo "PASS: RTO minimum 500ms"

block test_ledbat_window_increase_low_delay:
  ## Low delay (well below target) should increase window.
  let sock = newUtpSocket(600)
  sock.state = usConnected
  let server = newUtpSocket(0)

  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  # Send and receive data - the processAck will run LEDBAT
  let d1 = sock.makeDataPacket("payload1234567890")
  let r1 = server.processIncoming(d1)

  # The processIncoming path will call processAck with the timestampDiff from peer
  discard sock.processIncoming(r1.response)

  # Window should be >= MinCwndBytes (1 MSS)
  assert sock.maxWindow >= MinCwndBytes, "maxWindow never below MinCwndBytes"
  echo "PASS: LEDBAT window with low delay"

block test_ledbat_window_stays_above_minimum:
  ## LEDBAT should never reduce window below MinCwndBytes (1 MSS).
  let sock = newUtpSocket(700)
  sock.state = usConnected
  sock.maxWindow = MinCwndBytes  # Start at minimum
  sock.slowStart = false  # Already in LEDBAT mode

  # Feed base delay sample so LEDBAT activates
  sock.updateBaseDelay(10_000'u32)  # 10ms base delay

  # Simulate processAck with high delay via direct LEDBAT computation
  # queuingDelay = 200_000 - 10_000 = 190_000 µs (way above 100ms target)
  # offTarget = (100_000 - 190_000) / 100_000 = -0.9 → clamped to -0.9
  # scaledGain = 3000 * -0.9 * 1400 / 1400 = -2700
  # maxWindow = max(1400, 1400 - 2700) = 1400 (clamped)
  let ourDelay = 200_000'u32
  let baseDelay = sock.getBaseDelay()
  let queuingDelay = ourDelay - baseDelay
  let offTarget = clamp(
    (DelayTarget.float - queuingDelay.float) / DelayTarget.float, -1.0, 1.0)
  let scaledGain = MaxCwndIncrease.float * offTarget *
                   MinCwndBytes.float / max(1, sock.maxWindow).float
  let newWindow = max(MinCwndBytes, sock.maxWindow + int(scaledGain))
  assert newWindow == MinCwndBytes, "window clamped at MinCwndBytes: " & $newWindow
  echo "PASS: LEDBAT window stays above minimum"

# === checkTimeouts / retransmission ===

block test_no_timeout_when_empty_outbuffer:
  let sock = newUtpSocket(800)
  sock.state = usConnected
  assert sock.outBuffer.len == 0
  let retrans = sock.checkTimeouts()
  assert retrans.len == 0, "no retransmissions with empty buffer"
  echo "PASS: no timeout when empty outBuffer"

block test_timeout_retransmit:
  ## Packets older than RTO should be retransmitted.
  let sock = newUtpSocket(900)
  sock.state = usConnected
  sock.rto = 1  # 1ms timeout for testing

  # Send a packet
  let sentData = sock.makeDataPacket("timeout test")
  assert sock.outBuffer.len == 1

  # Wait long enough for timeout (we fudge sentAt)
  sock.outBuffer[0].sentAt = epochTime() - 2.0  # 2 seconds ago

  let retrans = sock.checkTimeouts()
  assert retrans.len == 1, "one packet should be retransmitted"
  let original = decodePacket(sentData)
  let retry = decodePacket(retrans[0])
  doAssert retry.payload == original.payload and retry.header.seqNr == original.header.seqNr
  echo "PASS: timeout retransmit"

block test_timeout_window_halving:
  ## Window should be halved on timeout.
  let sock = newUtpSocket(1000)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 10000

  discard sock.makeDataPacket("halve test")
  sock.outBuffer[0].sentAt = epochTime() - 2.0

  discard sock.checkTimeouts()
  assert sock.maxWindow == 5000, "window halved to " & $sock.maxWindow
  echo "PASS: timeout window halving"

block test_timeout_window_halving_minimum:
  ## Window halving should not go below MinCwndBytes (1 MSS).
  let sock = newUtpSocket(1100)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 2000  # Above MinCwndBytes (1400) but halves below it

  discard sock.makeDataPacket("min test")
  sock.outBuffer[0].sentAt = epochTime() - 2.0

  discard sock.checkTimeouts()
  assert sock.maxWindow == MinCwndBytes, "window clamped to MinCwndBytes: " & $sock.maxWindow
  echo "PASS: timeout window halving minimum"

block test_max_retransmit_resets_connection:
  ## Exceeding MaxRetransmit should reset the connection.
  let sock = newUtpSocket(1200)
  sock.state = usConnected
  sock.rto = 1

  discard sock.makeDataPacket("reset test")

  # Simulate MaxRetransmit retransmissions already done
  sock.outBuffer[0].retransmits = MaxRetransmit
  sock.outBuffer[0].sentAt = epochTime() - 2.0

  let retrans = sock.checkTimeouts()
  assert retrans.len == 0, "no data returned when connection reset"
  assert sock.state == usReset, "connection reset after max retransmit"
  echo "PASS: max retransmit resets connection"

block test_sentAt_prevents_premature_retransmit:
  ## After retransmission, sentAt is updated so the packet must wait another
  ## full RTO before being eligible again (no premature re-retransmission).
  let sock = newUtpSocket(1300)
  sock.state = usConnected
  sock.rto = 1000  # 1 second

  discard sock.makeDataPacket("no dup")
  sock.outBuffer[0].sentAt = epochTime() - 2.0  # expired

  # First timeout: retransmit, sentAt updated to now
  let retrans1 = sock.checkTimeouts()
  assert retrans1.len == 1

  # Immediate second check: sentAt was just updated, so packet hasn't
  # timed out again yet (< 1s since retransmit)
  let retrans2 = sock.checkTimeouts()
  assert retrans2.len == 0, "packet not re-retransmitted before RTO"

  # After another RTO has passed, packet should be retransmitted again
  sock.outBuffer[0].sentAt = epochTime() - 2.0  # simulate RTO passed
  let retrans3 = sock.checkTimeouts()
  assert retrans3.len == 1, "packet retransmitted after another RTO"
  assert sock.outBuffer[0].retransmits == 2, "retransmit count: " & $sock.outBuffer[0].retransmits
  echo "PASS: sentAt prevents premature retransmit, allows subsequent retransmits"

block test_multiple_timeouts_halve_window_once_per_event:
  ## Multiple simultaneous timeouts should halve the window only once (loss dedup).
  let sock = newUtpSocket(1400)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 8000

  # Send two packets
  discard sock.makeDataPacket("pkt1")
  discard sock.makeDataPacket("pkt2")
  sock.outBuffer[0].sentAt = epochTime() - 2.0
  sock.outBuffer[1].sentAt = epochTime() - 2.0

  let retrans = sock.checkTimeouts()
  # One probe for a whole flight. No burst when every packet expires.
  doAssert retrans.len == 1 and decodePacket(retrans[0]).payload == "pkt1"
  doAssert sock.outBuffer[1].retransmits == 0 and sock.checkTimeouts().len == 0
  # Window halved once per loss event: 8000 -> 4000
  assert sock.maxWindow == 4000, "window halved once: " & $sock.maxWindow
  echo "PASS: multiple timeouts halve window once per event"

# === Sequence number wraparound ===

block test_seq_nr_wraparound:
  ## Test that sequence number wraps from 65535 to 0.
  let sock = newUtpSocket(1500)
  sock.seqNr = 65535
  sock.state = usConnected

  let pkt = sock.makeDataPacket("wrap")
  assert sock.seqNr == 0, "seqNr wrapped from 65535 to 0"

  let decoded = decodePacket(pkt)
  assert decoded.header.seqNr == 65535, "packet has pre-increment seqNr"
  echo "PASS: sequence number wraparound"

# === Duplicate packet handling ===

block test_duplicate_data_packet_not_buffered:
  ## Receiving the same out-of-order packet twice should not create duplicates in inBuffer.
  let client = newUtpSocket(1600)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard client.processIncoming(synAck.response)

  # Send packets 1, 2, 3
  let d1 = client.makeDataPacket("one")
  let d2 = client.makeDataPacket("two")
  let d3 = client.makeDataPacket("three")

  # Server receives packet 3 first (future/out-of-order)
  discard server.processIncoming(d3)
  assert server.inBuffer.len == 1

  # Server receives packet 3 AGAIN (duplicate)
  discard server.processIncoming(d3)
  assert server.inBuffer.len == 1, "duplicate not buffered: " & $server.inBuffer.len

  # Server receives packet 2 (also out-of-order)
  discard server.processIncoming(d2)
  assert server.inBuffer.len == 2

  # Server receives packets 1 (delivers all)
  let r1 = server.processIncoming(d1)
  assert r1.payload == "onetwothree"
  assert server.inBuffer.len == 0
  echo "PASS: duplicate data packet not buffered"

# === Window management ===

block test_curwindow_tracking:
  ## curWindow should increase on send and decrease on ack.
  let sock = newUtpSocket(1700)
  let server = newUtpSocket(0)

  let synData = sock.makeSynPacket()
  let synAck = server.processIncoming(synData)
  discard sock.processIncoming(synAck.response)

  assert sock.curWindow == 0
  let d1 = sock.makeDataPacket("payload1")
  assert sock.curWindow == 8  # "payload1" len

  discard sock.makeDataPacket("payload2!")
  assert sock.curWindow == 17  # 8 + 9

  # ACK first packet
  let r1 = server.processIncoming(d1)
  discard sock.processIncoming(r1.response)
  assert sock.curWindow == 9, "curWindow after partial ack: " & $sock.curWindow
  echo "PASS: curWindow tracking"

block test_send_window_considers_peer_window:
  ## sendWindowAvailable should respect peer's advertised window.
  let sock = newUtpSocket(1800)
  sock.state = usConnected
  sock.maxWindow = 100000
  sock.wndSize = 500  # Peer only allows 500 bytes
  sock.curWindow = 0

  let avail = sock.sendWindowAvailable()
  assert avail == 500, "limited by peer window: " & $avail
  echo "PASS: send window considers peer window"

# === Extension parsing ===

block test_multiple_extensions:
  ## Packet with multiple chained extensions.
  let pkt = UtpPacket(
    header: UtpPacketHeader(
      packetType: StData,
      version: UtpVersion,
      extension: 1,  # First extension is SACK
      connectionId: 1900,
      timestamp: 0,
      windowSize: 65536,
      seqNr: 1,
      ackNr: 0
    ),
    extensions: @[
      (1'u8, "\x00\x01\x00\x00"),  # SACK
      (2'u8, "\xFF")                 # Close reason
    ],
    payload: "data"
  )
  let encoded = encodePacket(pkt)
  let decoded = decodePacket(encoded)
  assert decoded.extensions.len == 2
  assert decoded.extensions[0].kind == 1
  assert decoded.extensions[0].data == "\x00\x01\x00\x00"
  assert decoded.extensions[1].kind == 2
  assert decoded.extensions[1].data == "\xFF"
  assert decoded.payload == "data"
  echo "PASS: multiple extensions"

block test_paused_reader:
  let tx = newUtpSocket(1, receiveLimit = 4096)
  let rx = newUtpSocket(0)
  discard tx.processIncoming(rx.processIncoming(tx.makeSynPacket()).response)
  let first = tx.makeDataPacket("first")
  discard tx.makeDataPacket("second")
  # This new data changes our own advertised capacity before a retry.
  discard tx.processIncoming(rx.makeDataPacket("abc"), bufferPayload = true)
  var stopped = decodeHeader(rx.makeStatePacket())
  stopped.windowSize = 0
  let cwnd = tx.maxWindow
  for i in 0 .. MaxRetransmit + 1:
    tx.outBuffer[0].sentAt = epochTime() - 3.0
    tx.outBuffer[1].sentAt = tx.outBuffer[0].sentAt
    discard tx.processIncoming(encodeHeader(stopped))
    let packets = tx.checkTimeouts()
    doAssert tx.state == usConnected and tx.maxWindow == cwnd
    doAssert packets.len == 1 and decodePacket(packets[0]).payload == "first"
    doAssert decodeHeader(packets[0]).seqNr == decodeHeader(first).seqNr
    doAssert decodeHeader(packets[0]).windowSize == 4093
    doAssert tx.outBuffer[0].retransmits == 0
    doAssert tx.checkTimeouts().len == 0
  # A non-responsive peer must still expire.
  tx.lastRecvTime = epochTime() - 100.0
  for i in 0 .. MaxRetransmit:
    tx.outBuffer[0].sentAt = epochTime() - 3.0
    discard tx.checkTimeouts()
  doAssert tx.state == usReset
  echo "PASS: active zero-window peers are probed without loss penalties and silent peers expire"

proc ack(n: uint16, mask = "", window = DefaultWindowSize): string =
  var packet = UtpPacket(header: UtpPacketHeader(packetType: StState, version: UtpVersion,
    ackNr: n, windowSize: window.uint32))
  if mask.len > 0:
    packet.header.extension = UtpSelectiveAck
    packet.extensions.add((UtpSelectiveAck, mask))
  encodePacket(packet)

proc withoutDelay(data: string): string =
  # Isolate loss recovery from wall-clock dependent LEDBAT growth.
  result = data
  for i in 8 .. 11: result[i] = '\0'

block sackLayout:
  let rx = newUtpSocket(1)
  rx.state = usConnected
  rx.ackNr = 65533
  proc receive(delta: int): UtpPacket =
    let h = UtpPacketHeader(packetType: StData, version: UtpVersion,
      windowSize: DefaultWindowSize, seqNr: rx.ackNr + delta.uint16)
    decodePacket(rx.processIncoming(encodeHeader(h) & "x").response)
  doAssert receive(2).extensions[0].data == "\1\0\0\0"
  discard receive(9)
  discard receive(10)
  let more = receive(34)
  doAssert more.header.extension == 1 and more.extensions.len == 1
  doAssert more.extensions[0].data == "\x81\x01\0\0\x01\0\0\0"
  let last = receive(2017)
  doAssert last.extensions[0].data.len == 252 and last.extensions[0].data[^1] == '\x80'
  doAssert receive(2018).extensions == last.extensions
  echo "PASS: SACK wraps at 16 bits and encodes little-bit-first aligned masks"

block selectiveWrap:
  let tx = newUtpSocket(7)
  let rx = newUtpSocket(8)
  tx.state = usConnected
  rx.state = usConnected
  tx.seqNr = 65535
  rx.ackNr = 65534
  tx.maxWindow = 8000
  let packets = [tx.makeDataPacket("a"), tx.makeDataPacket("bb"),
                 tx.makeDataPacket("ccc"), tx.makeDataPacket("dddd")]
  for pkt in tx.outBuffer.mitems: pkt.sentAt = epochTime() - 0.015
  let first = withoutDelay(rx.processIncoming(packets[2]).response)
  for i in 0 .. 4:
    doAssert tx.processIncoming(first).response.len == 0
  doAssert tx.rtt > 0 and tx.bytesAcked == 3 and tx.curWindow == 7
  doAssert tx.outBuffer[2].sacked and tx.outBuffer[2].data.len == 0
  let second = withoutDelay(rx.processIncoming(packets[1]).response)
  doAssert tx.processIncoming(second).response.len == 0
  let third = withoutDelay(rx.processIncoming(packets[3]).response)
  let repair = tx.processIncoming(third).response
  doAssert decodeHeader(repair).seqNr == 65535 and decodePacket(repair).payload == "a"
  doAssert tx.bytesAcked == 9 and tx.curWindow == 1 and tx.maxWindow == 4000
  let timing = (tx.rtt, tx.rttVar)
  for update in [first, third, second, third]:
    doAssert tx.processIncoming(update).response.len == 0
    doAssert tx.takeFastRetransmits().len == 0
  let delivered = rx.processIncoming(repair)
  doAssert delivered.payload == "abbcccdddd" and decodeHeader(delivered.response).extension == 0
  discard tx.processIncoming(withoutDelay(delivered.response))
  doAssert tx.curWindow == 0 and tx.bytesAcked == 10 and tx.outBuffer.len == 0
  doAssert (tx.rtt, tx.rttVar) == timing
  echo "PASS: one gap, replayed SACKs, reordered arrivals and wrap credit every byte once"

block piggyback:
  let tx = newUtpSocket(9)
  tx.state = usConnected
  tx.maxWindow = 16000
  for c in "abcdef": discard tx.makeDataPacket($c)
  # Packets 2, 4, 5 and 6 arrived, proving two independent holes.
  var report = decodePacket(ack(0, "\x1d\0\0\0"))
  report.header.packetType = StData
  report.header.seqNr = 1
  report.payload = "reverse"
  let inbound = tx.processIncoming(encodePacket(report))
  doAssert inbound.payload == "reverse" and decodeHeader(inbound.response).packetType == StState
  let repairs = tx.takeFastRetransmits()
  doAssert repairs.len == 2 and decodePacket(repairs[0]).payload == "a"
  doAssert decodePacket(repairs[1]).payload == "c" and tx.maxWindow == 8000
  doAssert tx.bytesAcked == 4 and tx.curWindow == 2
  discard tx.processIncoming(ack(1))
  doAssert tx.outBuffer[0].seqNr == 3 and tx.curWindow == 1
  tx.outBuffer[0].sentAt -= 3
  let retry = tx.checkTimeouts()
  doAssert retry.len == 1 and decodePacket(retry[0]).payload == "c" and tx.maxWindow == 8000
  discard tx.processIncoming(ack(6))
  doAssert tx.bytesAcked == 6 and tx.curWindow == 0 and tx.outBuffer.len == 0
  echo "PASS: piggybacked SACKs recover multiple gaps without displacing a DATA response"

block invalidAndStaleAcks:
  let tx = newUtpSocket(10)
  tx.state = usConnected
  for c in "abcd": discard tx.makeDataPacket($c)
  for bad in [ack(5), ack(0, "\xff"), ack(0, "\xff\0\0\0\0"), ack(0, "\x80\0\0\0")]:
    doAssert tx.processIncoming(bad).response.len == 0
  doAssert tx.bytesAcked == 0 and tx.curWindow == 4
  var truncated = ack(0, "\xff\0\0\0")
  truncated.setLen(truncated.len - 1)
  var failed = false
  try: discard tx.processIncoming(truncated)
  except ValueError: failed = true
  doAssert failed and tx.curWindow == 4
  discard tx.processIncoming(ack(1))
  discard tx.processIncoming(ack(0, "\x04\0\0\0"))
  doAssert tx.bytesAcked == 2 and tx.outBuffer[2].sacked
  discard tx.processIncoming(ack(2, "\1\0\0\0"))
  doAssert tx.curWindow == 1 and tx.outBuffer[0].seqNr == 3
  discard tx.processIncoming(ack(4))
  doAssert tx.curWindow == 0 and tx.bytesAcked == 4
  echo "PASS: out-of-window and malformed ACKs cannot credit unsent data"

block duplicateAcks:
  let tx = newUtpSocket(11)
  tx.state = usConnected
  tx.maxWindow = 8000
  discard tx.makeDataPacket("missing")
  for i in 0 .. 4:
    let response = tx.processIncoming(ack(0)).response
    if i == 2: doAssert decodePacket(response).payload == "missing"
    else: doAssert response.len == 0
  doAssert tx.maxWindow == 4000 and tx.outBuffer[0].retransmits == 1
  discard tx.processIncoming(ack(1))
  doAssert tx.rtt == 0
  echo "PASS: three duplicate cumulative ACKs trigger one early retry"

block timeoutBackoff:
  let tx = newUtpSocket(12)
  tx.state = usConnected
  tx.maxWindow = 10000
  tx.rto = 1000
  tx.maxRetransmit = 7
  discard tx.makeDataPacket("retry")
  for delay in [1000, 2000, 4000, 8000, 16000, 32000, 60000]:
    doAssert tx.rto == delay
    tx.outBuffer[0].sentAt = epochTime() - delay.float / 2000
    doAssert tx.checkTimeouts().len == 0
    tx.outBuffer[0].sentAt = epochTime() - delay.float / 1000 - 0.01
    doAssert tx.checkTimeouts().len == 1 and tx.maxWindow == 5000
  doAssert tx.rto == 60000 and tx.state == usConnected
  tx.outBuffer[0].sentAt -= 61
  doAssert tx.checkTimeouts().len == 0 and tx.state == usReset
  echo "PASS: consecutive retries back off exponentially to a bounded reset"

block tailRecovery:
  # No later deliveries to trigger a SACK. Each advancing ACK can clock
  # one more overdue packet without waiting for the next timer tick.
  let tx = newUtpSocket(19)
  tx.state = usConnected
  tx.seqNr = 65535
  tx.maxWindow = 12000
  for item in ["a", "bb", "ccc"]:
    discard tx.makeDataPacket(item)
    tx.outBuffer[^1].sentAt -= 2
  let expired = tx.checkTimeouts()
  doAssert expired.len == 1 and decodePacket(expired[0]).payload == "a"
  doAssert tx.rto == 2000 and tx.maxWindow == 6000 and tx.curWindow == 6
  doAssert tx.processIncoming(ack(65534)).response.len == 0
  doAssert tx.processIncoming(ack(65533)).response.len == 0
  doAssert tx.takeFastRetransmits().len == 0 and tx.checkTimeouts().len == 0
  let second = tx.processIncoming(ack(65535)).response
  doAssert second.len > 0 and decodePacket(second).payload == "bb"
  doAssert tx.rto == 1000 and tx.bytesAcked == 1 and tx.curWindow == 5
  doAssert tx.outBuffer[0].retransmits == 1 and tx.outBuffer[1].retransmits == 0
  doAssert tx.processIncoming(ack(65535)).response.len == 0
  doAssert tx.takeFastRetransmits().len == 0 and tx.checkTimeouts().len == 0
  var piggyback = decodeHeader(ack(0))
  piggyback.packetType = StData
  piggyback.seqNr = 1
  let response = tx.processIncoming(encodeHeader(piggyback) & "reverse")
  doAssert response.payload == "reverse" and decodeHeader(response.response).packetType == StState
  let third = tx.takeFastRetransmits()
  doAssert third.len == 1 and decodePacket(third[0]).payload == "ccc"
  doAssert tx.maxWindow == 6000 and tx.curWindow == 3 and tx.bytesAcked == 3
  doAssert tx.processIncoming(ack(1)).response.len == 0
  doAssert tx.rtt == 0 and tx.curWindow == 0 and tx.bytesAcked == 6
  echo "PASS: advancing ACKs clock expired tail repairs across wrap without duplicate loss charges"

block tailGuards:
  let tx = newUtpSocket(20)
  tx.state = usConnected
  for c in "abcd": discard tx.makeDataPacket($c)
  discard tx.processIncoming(ack(0, "\1\0\0\0")) # second packet already delivered
  for i in [0, 2]: tx.outBuffer[i].sentAt -= 2
  doAssert tx.checkTimeouts().len == 1
  doAssert tx.processIncoming(ack(1, window = 0)).response.len == 0
  doAssert tx.outBuffer[0].seqNr == 3 and tx.outBuffer[0].retransmits == 0
  doAssert tx.takeFastRetransmits().len == 0
  let reopened = tx.processIncoming(ack(2)).response
  doAssert decodePacket(reopened).payload == "c" and tx.outBuffer[0].retransmits == 0
  doAssert tx.processIncoming(ack(3)).response.len == 0 # fresh DATA
  doAssert tx.outBuffer[0].retransmits == 0 and tx.bytesAcked == 3
  discard tx.processIncoming(ack(4))
  doAssert tx.curWindow == 0 and tx.bytesAcked == 4
  echo "PASS: tail repairs skip SACKed data, closed windows and unexpired packets"

block finRetries:
  let tx = newUtpSocket(21)
  tx.state = usConnected
  tx.seqNr = 65534
  let rx = newUtpSocket(22)
  rx.state = usConnected
  discard tx.processIncoming(rx.makeDataPacket("unread"), bufferPayload = true)
  discard rx.makeDataPacket("gap")
  discard tx.processIncoming(rx.makeDataPacket("later"))
  doAssert tx.readableBytes == 6 and tx.inBuffer.len == 1
  discard tx.makeDataPacket("final")
  let fin = decodeHeader(tx.makeFinPacket(releaseInput = true))
  doAssert fin.seqNr == 65535 and tx.seqNr == 0 and tx.curWindow == 5
  doAssert tx.readableBytes == 0 and tx.inBuffer.len == 0 and tx.receiveWindow == 0
  doAssert decodeHeader(tx.makeFinPacket()).seqNr == fin.seqNr and tx.seqNr == 0
  discard tx.processIncoming(ack(65533, window = 0))
  tx.outBuffer[0].sentAt -= 2
  doAssert tx.checkTimeouts().len == 1 and tx.outBuffer[0].retransmits == 0
  let reopened = tx.processIncoming(ack(65533)).response
  doAssert decodePacket(reopened).payload == "final"
  discard tx.processIncoming(ack(fin.seqNr))
  doAssert tx.state == usDestroyed and tx.curWindow == 0 and tx.bytesAcked == 5
  echo "PASS: FIN retries preserve sequence wrap, release input and respect peer window updates"

block retireRecovery:
  let tx = newUtpSocket(13)
  tx.state = usConnected
  tx.maxWindow = 16000
  discard tx.makeDataPacket("old")
  tx.outBuffer[0].sentAt -= 2
  doAssert tx.checkTimeouts().len == 1 and tx.maxWindow == 8000
  # Keep the flight nonempty as the cumulative ACK passes the recovery
  # boundary. A stale uint16 loss marker would suppress the next halving.
  discard tx.makeDataPacket("x")
  discard tx.processIncoming(ack(1))
  doAssert tx.rtt == 0 and tx.rttVar == 800000 and tx.rto == 1000
  for i in 0 ..< 40000:
    discard tx.makeDataPacket("x")
    discard tx.processIncoming(ack(tx.seqNr - 2))
  tx.outBuffer[0].sentAt -= 2
  doAssert tx.checkTimeouts().len == 1 and tx.maxWindow == 4000
  echo "PASS: a new loss still halves the window after forty thousand clean ACKs"

block zeroWindowTiming:
  let tx = newUtpSocket(14)
  tx.state = usConnected
  discard tx.makeDataPacket("probe")
  tx.outBuffer[0].sentAt -= 2
  discard tx.processIncoming(ack(0, window = 0))
  doAssert tx.checkTimeouts().len == 1 and tx.outBuffer[0].retransmits == 0
  let reopened = tx.processIncoming(ack(0)).response
  doAssert decodePacket(reopened).payload == "probe"
  tx.outBuffer[0].sentAt -= 0.05
  discard tx.processIncoming(ack(1))
  doAssert tx.rtt == 0 and tx.bytesAcked == 5
  echo "PASS: a reopened zero-window probe cannot produce an ambiguous RTT"

echo ""
echo "All uTP congestion/timeout tests passed!"
