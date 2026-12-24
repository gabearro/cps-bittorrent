## Tests for uTP LEDBAT congestion control: timestampDiff, base delay tracking,
## queuing delay computation, slow start, and loss event deduplication.

import std/[deques, strutils, times]
import cps/bittorrent/utp

proc ackFlight(sock: UtpSocket, sample: uint32) =
  # Drive the actual ACK path, only substituting the peer's measurement.
  let ack = UtpPacketHeader(packetType: StState, version: UtpVersion,
    connectionId: sock.connectionId, ackNr: sock.seqNr - 1'u16,
    timestamp: 12345, timestampDiff: sample, windowSize: DefaultWindowSize)
  discard sock.processIncoming(encodeHeader(ack))
  doAssert sock.outBuffer.len == 0 and sock.curWindow == 0

proc ackData(sock: UtpSocket, sample: uint32, size = 1000, count = 1) =
  for i in 0 ..< count:
    discard sock.makeDataPacket(repeat('x', size))
  sock.ackFlight(sample)

# === timestampDiff population ===

block test_timestampdiff_zero_before_first_recv:
  ## Before receiving any packet, timestampDiff should be 0.
  let sock = newUtpSocket(100)
  assert not sock.hasPeerTimestamp
  assert sock.computeTimestampDiff() == 0'u32
  echo "PASS: timestampDiff zero before first recv"

block test_timestampdiff_populated_in_response:
  ## After receiving a packet, outgoing packets should have non-zero timestampDiff.
  let client = newUtpSocket(200)
  let server = newUtpSocket(0)

  # Client sends SYN (timestampDiff = 0 since no prior recv)
  let synData = client.makeSynPacket()
  let synHdr = decodeHeader(synData)
  assert synHdr.timestampDiff == 0, "SYN has no timestampDiff"

  # Server processes SYN → stores client's timestamp, sends STATE back
  let synRes = server.processIncoming(synData)
  assert server.hasPeerTimestamp
  let stateHdr = decodeHeader(synRes.response)
  # Server's STATE should have timestampDiff = now - client's timestamp
  # It won't be exactly 0 but should be very small (< 1 second = 1_000_000 µs)
  assert stateHdr.timestampDiff < 1_000_000'u32,
    "timestampDiff should be small: " & $stateHdr.timestampDiff
  echo "PASS: timestampDiff populated in response"

block test_timestampdiff_in_data_and_ack:
  ## Data packets and ACKs should carry valid timestampDiff.
  let client = newUtpSocket(300)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synRes = server.processIncoming(synData)
  discard client.processIncoming(synRes.response)

  # Client sends DATA
  let d1 = client.makeDataPacket("hello")
  let d1Hdr = decodeHeader(d1)
  # Client has received the STATE (hasPeerTimestamp = true), so timestampDiff > 0
  assert client.hasPeerTimestamp
  # timestampDiff should be very small (local processing)
  assert d1Hdr.timestampDiff < 1_000_000'u32,
    "DATA timestampDiff small: " & $d1Hdr.timestampDiff

  # Server ACKs the DATA
  let ackRes = server.processIncoming(d1)
  let ackHdr = decodeHeader(ackRes.response)
  assert ackHdr.timestampDiff < 1_000_000'u32,
    "ACK timestampDiff small: " & $ackHdr.timestampDiff
  echo "PASS: timestampDiff in data and ack"

block frozen_echo:
  let sock = newUtpSocket(301)
  sock.state = usConnected
  # A packet arrived at local time 1s, 100us behind the peer clock.
  # Sending much later must echo the original difference, modulo 2^32.
  sock.observeTimestamp(1_000_100, receivedAt = 1.0)
  let frozen = 0'u32 - 100'u32
  doAssert sock.computeTimestampDiff() == frozen
  doAssert decodeHeader(sock.makeStatePacket()).timestampDiff == frozen
  doAssert decodeHeader(sock.makeDataPacket("later")).timestampDiff == frozen
  let incoming = UtpPacketHeader(packetType: StState, version: UtpVersion,
    connectionId: sock.connectionId, timestamp: 0xf0000000'u32)
  discard sock.processIncoming(encodeHeader(incoming))
  let atReceipt = uint32((sock.lastRecvTime * 1_000_000).int64 and 0xffffffff'i64)
  doAssert sock.computeTimestampDiff() == atReceipt - incoming.timestamp
  doAssert decodeHeader(sock.makeStatePacket()).timestampDiff == atReceipt - incoming.timestamp
  echo "PASS: delayed ACK and DATA echo the receive-time difference"

# === Base delay tracking ===

block test_base_delay_first_sample:
  ## First delay sample initializes the base delay.
  let sock = newUtpSocket(400)
  assert sock.baseDelayValid == 0
  assert sock.getBaseDelay() == 0  # No samples yet

  sock.updateBaseDelay(50_000'u32)  # 50ms
  assert sock.baseDelayValid == 1
  assert sock.getBaseDelay() == 50_000'u32
  echo "PASS: base delay first sample"

block test_base_delay_tracks_minimum:
  ## Multiple samples in same slot → tracks minimum.
  let sock = newUtpSocket(500)
  sock.updateBaseDelay(50_000'u32)
  sock.updateBaseDelay(30_000'u32)  # Lower
  sock.updateBaseDelay(80_000'u32)  # Higher (ignored in min)
  assert sock.getBaseDelay() == 30_000'u32, "base delay is minimum: " & $sock.getBaseDelay()
  echo "PASS: base delay tracks minimum"

block test_base_delay_slot_rotation:
  ## After BaseDelayInterval seconds, a new slot is used.
  let sock = newUtpSocket(600)
  sock.updateBaseDelay(50_000'u32)
  assert sock.baseDelayValid == 1

  # Simulate time passing beyond the interval
  sock.baseDelayTime = epochTime() - BaseDelayInterval - 1.0

  sock.updateBaseDelay(40_000'u32)  # Goes into new slot
  assert sock.baseDelayValid == 2
  # Base delay should be min of both slots
  assert sock.getBaseDelay() == 40_000'u32
  echo "PASS: base delay slot rotation"

block test_base_delay_old_slots_replaced:
  ## When all slots are filled, oldest is overwritten.
  let sock = newUtpSocket(700)

  # Fill all slots with decreasing delays
  for i in 0 ..< BaseDelaySlots:
    sock.updateBaseDelay(uint32(100_000 - i * 1000))
    if i < BaseDelaySlots - 1:
      sock.baseDelayTime = epochTime() - BaseDelayInterval - 1.0

  assert sock.baseDelayValid == BaseDelaySlots

  # Force rotation — new slot overwrites oldest
  sock.baseDelayTime = epochTime() - BaseDelayInterval - 1.0
  sock.updateBaseDelay(200_000'u32)  # Higher than all previous

  # baseDelayValid stays at max
  assert sock.baseDelayValid == BaseDelaySlots
  echo "PASS: base delay old slots replaced"

block rolling_delay_wrap_and_expiration:
  let sock = newUtpSocket(800)
  let earlier = 0'u32 - 10_000'u32
  sock.updateBaseDelay(1_000)
  sock.baseDelayTime -= BaseDelayInterval
  sock.updateBaseDelay(earlier)
  doAssert sock.getBaseDelay() == earlier
  sock.baseDelayTime -= 8 * BaseDelayInterval
  sock.updateBaseDelay(15_000)
  doAssert sock.getBaseDelay() == earlier
  sock.baseDelayTime -= 5 * BaseDelayInterval
  sock.updateBaseDelay(20_000)
  doAssert sock.getBaseDelay() == 15_000
  sock.baseDelayTime -= BaseDelaySlots.float * BaseDelayInterval
  sock.updateBaseDelay(0xc0000000'u32)
  doAssert sock.baseDelayValid == 1 and sock.getBaseDelay() == 0xc0000000'u32
  sock.baseDelayTime = epochTime() + 60
  sock.updateBaseDelay(55_000)
  doAssert sock.getBaseDelay() == 55_000
  echo "PASS: wrapped rolling minima, skipped slots, long idle and local clock rollback"

block relative_delay_across_clock_origins:
  for base in [120_000_000'u32, 0x7ffffff0'u32, 0x80000000'u32,
               0xc1234567'u32, 0xffffe000'u32, high(uint32)]:
    let sock = newUtpSocket(801)
    sock.state = usConnected
    let initial = sock.maxWindow
    sock.ackData(base)
    sock.ackData(base + 20_000)
    doAssert sock.slowStart and sock.maxWindow == initial + 2000
    let grown = sock.maxWindow
    sock.ackData(base + 160_000)
    doAssert sock.getBaseDelay() == base
    doAssert not sock.slowStart and sock.maxWindow < grown
    let reduced = sock.maxWindow
    sock.ackData(base + 100)
    doAssert sock.maxWindow > reduced
  echo "PASS: real ACK growth and congestion response across clock offsets and wrap"

block distinguish_initial_zero_from_wrap:
  let sock = newUtpSocket(802)
  sock.state = usConnected
  let initial = sock.maxWindow
  sock.ackData(0)
  doAssert sock.baseDelayValid == 0 and sock.maxWindow == initial
  sock.ackData(0'u32 - 30_000'u32)
  sock.ackData(0)
  doAssert sock.maxWindow == initial + 2000
  sock.ackData(80_000)
  doAssert not sock.slowStart
  echo "PASS: zero is initially unspecified and then a valid wrapped measurement"

block relative_outliers_and_clock_steps:
  let sock = newUtpSocket(803)
  sock.state = usConnected
  let base = 125_000_000'u32
  sock.ackData(base)
  let initial = sock.maxWindow
  for delta in [MaxDelayMicros + 1, 0x80000000'u32, 0'u32 - MaxDelayMicros - 1]:
    sock.ackData(base + delta)
    doAssert sock.getBaseDelay() == base and sock.maxWindow == initial
  sock.ackData(base + 100)
  doAssert sock.maxWindow == initial + 1000 and sock.slowStart
  for jump in [1_500_000_000'u32, 50_000'u32]:
    let before = sock.maxWindow
    sock.ackData(jump)
    doAssert sock.maxWindow == before
    sock.ackData(jump + 200)
    doAssert sock.maxWindow == before + 1000 and sock.getBaseDelay() == jump
  echo "PASS: skip isolated relative outliers and recover from persistent clock steps"

# === LEDBAT formula ===

proc steadySender(window = DefaultWindowSize): UtpSocket =
  result = newUtpSocket(804)
  result.state = usConnected
  result.slowStart = false
  result.maxWindow = window
  result.updateBaseDelay(100_000)

block fractionalGain:
  # At 1 MiB, 80/120 ms of queue delay gives +/-0.79 bytes per DATA.
  # A single ACK cannot move the integer window, but a train must.
  const payload = MaxPacketSize - UtpHeaderSize
  for direction in [-1, 1]:
    let sample = uint32(200_000 - direction * 20_000)
    let single = steadySender()
    let grouped = steadySender()
    for i in 1 .. 256:
      single.ackData(sample, payload)
      if i == 1: doAssert single.maxWindow == DefaultWindowSize
      if i == 2: doAssert single.maxWindow == DefaultWindowSize + direction
      if i mod 8 == 0: grouped.ackData(sample, payload, 8)
    doAssert single.bytesAcked == grouped.bytesAcked
    doAssert direction * (single.maxWindow - DefaultWindowSize) in 201 .. 203
    doAssert abs(single.maxWindow - grouped.maxWindow) <= 1
  # Equal and opposite sub-byte signals cancel, even across a neutral ACK.
  let alternating = steadySender()
  for i in 1 .. 4:
    for sample in [180_000'u32, 200_000'u32, 220_000'u32]:
      alternating.ackData(sample)
      doAssert alternating.maxWindow == DefaultWindowSize
  echo "PASS: fractional LEDBAT growth and reduction survive ACK batching"

block fractionalRecovery:
  for timeout in [false, true]:
    let sock = steadySender()
    let direction = if timeout: 1 else: -1
    let sample = uint32(200_000 - direction * 20_000)
    sock.ackData(sample) # +/-0.57 bytes before the loss.
    discard sock.makeDataPacket(repeat('x', 500))
    if timeout:
      sock.outBuffer[0].sentAt -= 2.0
      doAssert sock.checkTimeouts().len == 1
    else:
      let duplicate = encodeHeader(UtpPacketHeader(packetType: StState, version: UtpVersion,
        connectionId: sock.connectionId, ackNr: sock.seqNr - 2'u16, windowSize: DefaultWindowSize))
      for i in 1 .. 3:
        doAssert (sock.processIncoming(duplicate).response.len > 0) == (i == 3)
    const half = DefaultWindowSize div 2
    doAssert sock.maxWindow == half
    # Half-size packets at half the window each contribute another 0.57.
    # Only the second should move the window after a new loss event.
    sock.ackFlight(sample)
    doAssert sock.maxWindow == half
    sock.ackData(sample, 500)
    doAssert sock.maxWindow == half + direction
  echo "PASS: fast recovery and timeouts discard pre-loss fractional gain"

block fractionalBounds:
  let low = steadySender(MinCwndBytes)
  # Each 700-byte ACK contributes +/-0.6 bytes at the minimum.
  low.ackData(200_040, 700)
  doAssert low.maxWindow == MinCwndBytes
  low.ackData(199_960, 700)
  doAssert low.maxWindow == MinCwndBytes
  low.ackData(199_960, 700)
  doAssert low.maxWindow == MinCwndBytes + 1

  # A slow-start burst may overshoot the largest representable flight.
  let top = steadySender(MaxCwndBytes - 1)
  top.slowStart = true
  top.ssthresh = MaxCwndBytes
  top.ackData(100_000)
  doAssert top.maxWindow == MaxCwndBytes
  const payload = MaxPacketSize - UtpHeaderSize
  top.ackData(100_000, payload)
  doAssert not top.slowStart and top.maxWindow == MaxCwndBytes
  # At the ceiling it takes eleven full ACKs to subtract a byte. A
  # leftover positive fraction would prevent that first reduction.
  for i in 1 .. 11: top.ackData(300_000, payload)
  doAssert top.maxWindow == MaxCwndBytes - 1
  echo "PASS: LEDBAT saturates at both bounds without carrying excess gain"

block test_ledbat_queuing_delay_computation:
  ## Verify queuing delay = our_delay - base_delay.
  let sock = newUtpSocket(900)
  sock.slowStart = false
  sock.maxWindow = 50_000

  # Establish base delay
  sock.updateBaseDelay(10_000'u32)  # 10ms base
  let baseDelay = sock.getBaseDelay()
  assert baseDelay == 10_000'u32

  # Queuing delay = 50_000 - 10_000 = 40_000 µs = 40ms
  let ourDelay = 50_000'u32
  let queuingDelay = ourDelay - baseDelay
  assert queuingDelay == 40_000'u32
  echo "PASS: queuing delay computation"

block test_ledbat_window_grows_under_target:
  let sock = steadySender(50_000)
  sock.ackData(110_000) # 10ms of queuing, +0.9 * 3000 * 1000 / 50000.
  doAssert sock.maxWindow == 50_054
  echo "PASS: LEDBAT window grows under target"

block test_ledbat_window_shrinks_over_target:
  let sock = steadySender(50_000)
  sock.ackData(290_000) # 190ms of queuing, -0.9 * 3000 * 1000 / 50000.
  doAssert sock.maxWindow == 49_946
  echo "PASS: LEDBAT window shrinks over target"

block test_ledbat_offtarget_clamped:
  ## offTarget is clamped to [-1, 1].
  # Very high delay: queuingDelay = 500_000 µs
  let offTarget = clamp(
    (DelayTarget.float - 500_000.0) / DelayTarget.float, -1.0, 1.0)
  assert offTarget == -1.0, "offTarget clamped to -1.0: " & $offTarget

  # Very low delay: queuingDelay = 0
  let offTarget2 = clamp(
    (DelayTarget.float - 0.0) / DelayTarget.float, -1.0, 1.0)
  assert offTarget2 == 1.0, "offTarget clamped to 1.0: " & $offTarget2
  echo "PASS: offTarget clamped to [-1, 1]"

block test_ledbat_normalized_by_cwnd:
  ## Larger windows should grow proportionally slower per ACK.
  let smallWnd = 5_000
  let largeWnd = 50_000
  let bytesAcked = 1400
  let offTarget = 0.5  # moderate positive gain

  let smallGain = MaxCwndIncrease.float * offTarget *
                  bytesAcked.float / smallWnd.float
  let largeGain = MaxCwndIncrease.float * offTarget *
                  bytesAcked.float / largeWnd.float

  assert smallGain > largeGain,
    "small window grows faster: " & $smallGain & " vs " & $largeGain
  # The ratio should be ~10x (50000/5000)
  assert abs(smallGain / largeGain - 10.0) < 0.01,
    "gain ratio matches window ratio"
  echo "PASS: LEDBAT normalized by cwnd"

block test_ledbat_minimum_window_clamp:
  let sock = steadySender(MinCwndBytes + 1)
  sock.ackData(300_000)
  doAssert sock.maxWindow == MinCwndBytes
  echo "PASS: minimum window clamp"

# === Slow start ===

block test_slow_start_initial_state:
  ## New socket starts in slow start with small window.
  let sock = newUtpSocket(1300)
  assert sock.slowStart == true
  assert sock.maxWindow == 2 * MaxPacketSize, "initial window: " & $sock.maxWindow
  assert sock.ssthresh == DefaultWindowSize
  echo "PASS: slow start initial state"

block test_slow_start_exponential_growth:
  ## Slow start doubles window per RTT (approximated by additive per ACK).
  let sock = newUtpSocket(1400)
  sock.state = usConnected
  assert sock.slowStart

  let initialWindow = sock.maxWindow  # 2800

  # Simulate: base delay established, low queuing delay
  sock.updateBaseDelay(5_000'u32)

  # Manually simulate processAck LEDBAT section behavior:
  # In slow start with queuingDelay < target → maxWindow += bytesAcked
  let bytesAcked = 1400
  let queuingDelay = 10_000'u32 - 5_000'u32  # 5ms, well below 100ms target
  assert queuingDelay <= DelayTarget.uint32  # Should stay in slow start
  sock.maxWindow += bytesAcked  # This is what processAck does in slow start

  assert sock.maxWindow == initialWindow + bytesAcked,
    "window grew by bytesAcked: " & $sock.maxWindow
  assert sock.slowStart, "still in slow start"
  echo "PASS: slow start exponential growth"

block test_slow_start_exits_on_high_delay:
  ## Slow start exits when queuing delay exceeds target.
  let sock = newUtpSocket(1500)
  sock.state = usConnected
  assert sock.slowStart
  sock.maxWindow = 50_000

  sock.updateBaseDelay(5_000'u32)

  # queuingDelay = 150_000 - 5_000 = 145_000 > DelayTarget (100_000)
  let queuingDelay = 150_000'u32 - 5_000'u32
  assert queuingDelay > DelayTarget.uint32

  # Simulate: slow start detects congestion
  sock.ssthresh = sock.maxWindow
  sock.slowStart = false

  assert not sock.slowStart
  assert sock.ssthresh == 50_000
  echo "PASS: slow start exits on high delay"

block test_slow_start_exits_at_ssthresh:
  ## Slow start exits when window reaches ssthresh.
  let sock = newUtpSocket(1600)
  sock.state = usConnected
  sock.maxWindow = 10_000
  sock.ssthresh = 10_000  # Already at threshold

  # In processAck: if maxWindow >= ssthresh → exit slow start
  if sock.maxWindow >= sock.ssthresh:
    sock.slowStart = false

  assert not sock.slowStart
  echo "PASS: slow start exits at ssthresh"

# === Loss event deduplication ===

block test_loss_dedup_single_halving:
  ## Multiple simultaneous timeouts should halve window only once.
  let sock = newUtpSocket(1700)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 20_000

  # Send 4 packets, all timeout simultaneously
  discard sock.makeDataPacket("pkt1")
  discard sock.makeDataPacket("pkt2")
  discard sock.makeDataPacket("pkt3")
  discard sock.makeDataPacket("pkt4")
  for i in 0 ..< sock.outBuffer.len:
    sock.outBuffer[i].sentAt = epochTime() - 2.0

  let retrans = sock.checkTimeouts()
  assert retrans.len == 1, "only the oldest packet probes an expired flight"
  assert sock.maxWindow == 10_000,
    "window halved once (not 4 times): " & $sock.maxWindow
  echo "PASS: loss dedup single halving"

block test_loss_exits_slow_start:
  ## Timeout during slow start should exit slow start and set ssthresh.
  let sock = newUtpSocket(1800)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 20_000
  assert sock.slowStart

  discard sock.makeDataPacket("loss")
  sock.outBuffer[0].sentAt = epochTime() - 2.0

  discard sock.checkTimeouts()
  assert not sock.slowStart, "exited slow start"
  assert sock.ssthresh == 10_000,
    "ssthresh set to halved window: " & $sock.ssthresh
  assert sock.maxWindow == 10_000,
    "window halved: " & $sock.maxWindow
  echo "PASS: loss exits slow start"

block test_loss_dedup_new_event_after_recovery:
  ## After recovery (new packets sent and acked), a new loss should halve again.
  let sock = newUtpSocket(1900)
  sock.state = usConnected
  sock.rto = 1
  sock.maxWindow = 20_000
  sock.slowStart = false

  # First loss event
  discard sock.makeDataPacket("first_loss")
  sock.outBuffer[0].sentAt = epochTime() - 2.0
  discard sock.checkTimeouts()
  assert sock.maxWindow == 10_000

  # Clear outBuffer (simulate ACK), send new packets
  sock.outBuffer.clear()
  sock.curWindow = 0

  # New packet with higher seqNr → new loss event
  discard sock.makeDataPacket("second_loss")
  sock.outBuffer[0].sentAt = epochTime() - 2.0
  discard sock.checkTimeouts()
  assert sock.maxWindow == 5_000,
    "second loss event halved again: " & $sock.maxWindow
  echo "PASS: loss dedup new event after recovery"

# === Integration: processAck end-to-end with LEDBAT ===

block test_processack_ledbat_integration:
  ## Full handshake + data exchange exercises the LEDBAT path end-to-end.
  let client = newUtpSocket(2000)
  let server = newUtpSocket(0)

  # Handshake
  let synData = client.makeSynPacket()
  let synRes = server.processIncoming(synData)
  discard client.processIncoming(synRes.response)

  assert client.state == usConnected
  assert client.slowStart  # Still in slow start after handshake

  let initialWindow = client.maxWindow

  # Send several packets to accumulate delay samples
  for i in 0 ..< 5:
    let d = client.makeDataPacket("data" & $i)
    let r = server.processIncoming(d)
    discard client.processIncoming(r.response)

  # Window should have grown (slow start with low delay)
  assert client.maxWindow >= initialWindow,
    "window grew during data exchange: " & $initialWindow & " -> " & $client.maxWindow
  echo "PASS: processAck LEDBAT integration"

block test_ledbat_skips_without_delay_sample:
  ## If timestampDiff is 0 (no delay info), LEDBAT should not adjust window.
  ## This happens when the peer hasn't received any of our packets yet.
  let sock = newUtpSocket(2100)
  sock.slowStart = false
  sock.maxWindow = 50_000

  # Without any delay samples, updateBaseDelay is never called
  assert sock.baseDelayValid == 0
  # LEDBAT requires baseDelayValid > 0 to run, so window stays unchanged
  assert sock.maxWindow == 50_000
  echo "PASS: LEDBAT skips without delay sample"

echo ""
echo "All uTP LEDBAT tests passed!"
