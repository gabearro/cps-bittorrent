## BEP 29: uTorrent Transport Protocol (uTP).
##
## A UDP-based transport protocol with LEDBAT congestion control.
## Provides reliable, ordered data delivery like TCP but over UDP,
## with congestion control that yields to TCP traffic.

import std/[times, deques, tables, bitops, endians]
from std/strbasics import add

const
  UtpVersion* = 1'u8
  UtpHeaderSize* = 20
  UtpSelectiveAck* = 1'u8         ## BEP 29 extension ID
  MaxSackBytes = 252              # Largest multiple of four in a byte
  MaxFlightPackets = 32767        # Keep serial arithmetic unambiguous
  FastRetryBurst = 3              # Additional repairs per ACK or timer tick
  MaxRtoMs = 60_000

  # Packet types
  StData* = 0'u8
  StFin* = 1'u8
  StState* = 2'u8    # ACK
  StReset* = 3'u8
  StSyn* = 4'u8

  # Window and timing constants
  DefaultWindowSize* = 1048576   ## 1 MiB receive capacity and initial send ssthresh
  UtpMaxDatagramSize* = 1500     ## Largest incoming UDP datagram handled by the adapter
  UtpMaxReorderPackets* = 1024   ## Also bound metadata for tiny out-of-order packets
  MinPacketSize* = 150            ## Minimum packet size
  MaxPacketSize* = 1400           ## Max UDP payload (MTU-safe)
  MinCwndBytes* = MaxPacketSize   ## Minimum congestion window = 1 MSS
  MaxCwndBytes* = MaxFlightPackets * (MaxPacketSize - UtpHeaderSize) ## Largest sendable flight
  MaxCwndIncrease* = 3000         ## Max cwnd increase per RTT in bytes (BEP 29)
  SynTimeout* = 3000              ## SYN timeout in ms
  ConnTimeout* = 5000             ## Connection timeout in ms
  MaxRetransmit* = 4              ## Max retransmission attempts
  PacketLossTimeout* = 500        ## ms before considering a packet lost
  DelayTarget* = 100_000          ## LEDBAT target delay in microseconds (100ms)
  MaxDelayMicros* = 10_000_000'u32 ## Largest ordinary change from the rolling delay baseline
  BaseDelaySlots* = 13             ## ~2 min base delay history (libutp convention)
  BaseDelayInterval* = 10.0       ## Seconds per base delay slot rotation

type
  UtpState* = enum
    usIdle
    usSynSent      ## We sent SYN, waiting for STATE
    usSynRecv      ## We received SYN, sent STATE
    usConnected    ## Data transfer
    usFinSent      ## We sent FIN
    usReset        ## Connection reset
    usDestroyed    ## Connection closed

  UtpPacketHeader* = object
    packetType*: uint8
    version*: uint8
    extension*: uint8
    connectionId*: uint16
    timestamp*: uint32           ## Microseconds
    timestampDiff*: uint32       ## Microsecond delay
    windowSize*: uint32          ## Advertised receive window
    seqNr*: uint16
    ackNr*: uint16

  UtpPacket* = object
    header*: UtpPacketHeader
    payload*: string
    extensions*: seq[tuple[kind: uint8, data: string]]

  OutstandingPacket* = object
    seqNr*: uint16
    data*: string          ## Full packet data (header + payload)
    sentAt*: float         ## When it was sent
    retransmits*: int
    sacked*: bool          ## Selectively delivered. Only the sequence slot remains.
    repeated: bool         # Includes flow-control probes with no retry charge

  UtpSocket* = ref object
    state*: UtpState
    connectionId*: uint16          ## Our connection ID (recv)
    sendConnectionId*: uint16      ## Their connection ID (send)
    seqNr*: uint16                 ## Next sequence number to send
    ackNr*: uint16                 ## Last ack'd packet from peer
    synReplySeq: uint16            # Initial receive anchor for a retransmitted SYN
    synTimestamp: uint32           # Distinguish an exact retry from ID reuse during close
    answeredSyn: bool
    # Congestion control (LEDBAT)
    maxWindow*: int                ## Max send window (bytes)
    windowFraction: float          # Signed LEDBAT adjustment below one byte
    curWindow*: int                ## Current bytes in flight
    wndSize*: uint32               ## Peer's advertised window
    windowAck: uint16
    windowTimestamp: uint32
    windowReceived: float
    slowStart*: bool               ## True until first congestion signal
    ssthresh*: int                 ## Slow start threshold
    # Delay measurement
    lastPeerTimestamp*: uint32     ## Peer's timestamp from last received packet
    replyMicros: uint32            ## BEP 29 difference captured at arrival, before delaying a reply
    hasPeerTimestamp*: bool        ## Whether we've received at least one packet
    pendingJump: bool
    jumpSample: uint32
    # Base delay tracking (LEDBAT)
    baseDelays*: array[BaseDelaySlots, uint32]  ## Min delay per 10s window
    baseDelayIdx*: int             ## Current slot index
    baseDelayTime*: float          ## When current slot started (epochTime)
    baseDelayValid*: int           ## Number of valid slots (0 until first sample)
    # Loss event tracking
    lastLossSeqNr*: uint16         ## seqNr at time of last loss halving
    lastLossTime*: float           ## epochTime of last loss event
    recovering: bool               # Valid only until the original flight drains
    duplicateAcks: int
    sackEnd: int                    # One past the highest SACK in outBuffer
    fastCursor, fastLimit: int      # Unexamined prefix with three later ACKs
    beforeBackoff: int             # Restore on forward progress
    recoveryRto: int               # Original timeout for ACK-clocked tail repairs
    # Timing
    rtt*: int                      ## Smoothed RTT in microseconds
    rttVar*: int                   ## RTT variance
    rto*: int                      ## Retransmission timeout in ms
    # Buffers
    outBuffer*: Deque[OutstandingPacket]
    inBuffer*: seq[tuple[seqNr: uint16, data: string]]  ## Out-of-order receive buffer
    inPositions: Table[uint16, int] ## Positions in inBuffer, swap-removed on delivery
    reorderedBytes: int
    receiveBuffer*: string         ## Ring storage. Use readableBytes and takeReceived to read.
    receiveOffset, receiveWrap: int
    receiveLimit: int
    advertisedWindow: int
    pendingFin: bool
    finSeq: uint16
    # Stats
    bytesAcked*: int64
    bytesReceived*: int64
    lastRecvTime*: float
    maxRetransmit*: int            ## Per-socket retransmit limit (0 = use global MaxRetransmit)

proc microsAt(seconds: float): uint32 {.inline.} =
  uint32((seconds * 1_000_000).int64 and 0xFFFFFFFF'i64)

proc nowMicros(): uint32 {.inline.} = microsAt(epochTime())

proc seqNrAfter*(a, b: uint16): bool {.inline.} =
  ## True if sequence number `a` is after `b` (with uint16 wraparound).
  cast[int16](a - b) > 0

proc newUtpSocket*(connId: uint16, receiveLimit = DefaultWindowSize): UtpSocket =
  ## Create a uTP socket. The per-socket receive limit covers unread ordered
  ## and reordered payload together. Storage grows on demand. The limit is
  ## clamped to 1500 bytes through 1 MiB (default).
  UtpSocket(
    state: usIdle,
    connectionId: connId,
    sendConnectionId: connId + 1,
    seqNr: 1,
    ackNr: 0,
    maxWindow: 2 * MaxPacketSize,  # Start small (slow start)
    curWindow: 0,
    wndSize: DefaultWindowSize.uint32,
    receiveLimit: clamp(receiveLimit, UtpMaxDatagramSize, DefaultWindowSize),
    slowStart: true,
    ssthresh: DefaultWindowSize,
    hasPeerTimestamp: false,
    baseDelayValid: 0,
    rtt: 0,
    rttVar: 800_000,  # 800ms initial
    rto: 1000,
    outBuffer: initDeque[OutstandingPacket](),
    lastRecvTime: epochTime()
  )

proc readableBytes*(sock: UtpSocket): int {.inline.} =
  ## Ordered bytes waiting for the low-level consumer or UtpStream reader.
  sock.receiveBuffer.len - sock.receiveOffset + sock.receiveWrap

proc receiveWindow*(sock: UtpSocket): int {.inline.} =
  ## Space remaining for both unread and out-of-order payload, in bytes.
  max(0, sock.receiveLimit - sock.readableBytes - sock.reorderedBytes)

proc canPairAck*(sock: UtpSocket, hdr: UtpPacketHeader, size: int): bool {.inline.} =
  ## Before processing a datagram, identify ordinary, in-order DATA only.
  ## A cumulative ACK can cover two such packets within a single UDP burst.
  ## A short control message can pair too. Keep sub-prefix payloads (including
  ## one-byte probes), startup, window changes, gaps, extensions and FIN immediate.
  hdr.packetType == StData and hdr.version == UtpVersion and hdr.extension == 0 and
    size in UtpHeaderSize + 4 .. UtpMaxDatagramSize and sock.state == usConnected and
    sock.bytesReceived > 0 and hdr.seqNr == sock.ackNr + 1 and
    sock.inBuffer.len == 0 and not sock.pendingFin and
    hdr.windowSize == sock.wndSize and hdr.windowSize >= MaxPacketSize.uint32 and
    sock.receiveWindow - (size - UtpHeaderSize) >= 2 * MaxPacketSize

proc queueReceived(sock: UtpSocket, data: openArray[char]) =
  # Lazy ring. First fill the suffix, then reuse the consumed prefix.
  # Never shift unread bytes, even on alternating one-byte reads/writes.
  if data.len == 0: return
  let start = sock.receiveBuffer.len
  let first = min(sock.receiveLimit - start, data.len)
  if first > 0:
    sock.receiveBuffer.add(data.toOpenArray(0, first - 1))
  let rest = data.len - first
  if rest > 0:
    doAssert sock.receiveWrap + rest <= sock.receiveOffset
    copyMem(addr sock.receiveBuffer[sock.receiveWrap], unsafeAddr data[first], rest)
    sock.receiveWrap += rest

proc takeReceived*(sock: UtpSocket, size: int): string =
  ## Take up to size ordered bytes after a low-level processIncoming call
  ## with bufferPayload=true. Send a windowUpdate if returned after reading.
  ## UtpStream handles both operations for its callers.
  let count = min(size, sock.readableBytes)
  if count <= 0: return ""
  if count == sock.receiveBuffer.len and sock.receiveOffset == 0:
    return move(sock.receiveBuffer)
  let first = min(count, sock.receiveBuffer.len - sock.receiveOffset)
  let rest = count - first
  if rest == 0:
    result = sock.receiveBuffer.substr(sock.receiveOffset, sock.receiveOffset + first - 1)
  else:
    result = newString(count)
    copyMem(addr result[0], addr sock.receiveBuffer[sock.receiveOffset], first)
    copyMem(addr result[first], addr sock.receiveBuffer[0], rest)
  sock.receiveOffset += first
  if sock.receiveOffset == sock.receiveBuffer.len:
    if rest == sock.receiveWrap:
      sock.receiveBuffer = ""
      sock.receiveOffset = 0
    else:
      sock.receiveBuffer.setLen(sock.receiveWrap)
      sock.receiveOffset = rest
    sock.receiveWrap = 0

# Base delay tracking (LEDBAT)

proc delayDelta(a, b: uint32): int {.inline.} =
  # Peer and local clocks need not share an origin. Only their relative
  # movement matters, including a measurement wrapping through zero.
  int(cast[int32](a - b))

proc getBaseDelay*(sock: UtpSocket): uint32 =
  ## Rolling minimum in the peer's modular timestamp-difference space.
  ## This includes the clock offset and is not an absolute transit time.
  if sock.baseDelayValid == 0: return 0
  result = sock.baseDelays[0]
  for i in 1 ..< sock.baseDelayValid:
    if delayDelta(sock.baseDelays[i], result) < 0: result = sock.baseDelays[i]

proc resetBaseDelay(sock: UtpSocket, sample: uint32, now: float) =
  sock.baseDelays[0] = sample
  sock.baseDelayIdx = 0
  sock.baseDelayTime = now
  sock.baseDelayValid = 1
  sock.pendingJump = false

proc recordDelay(sock: UtpSocket, sample: uint32, now: float): int =
  # Return queue delay or -1 to skip congestion control for a suspect ACK.
  let elapsed = now - sock.baseDelayTime
  if sock.baseDelayValid == 0 or elapsed < 0 or elapsed >= BaseDelaySlots.float * BaseDelayInterval:
    sock.resetBaseDelay(sample, now)
    return 0

  const normal = -MaxDelayMicros.int .. MaxDelayMicros.int
  var base = sock.getBaseDelay()
  if delayDelta(sample, base) notin normal:
    # A single bad echo must neither poison the minimum nor collapse cwnd.
    # Two agreeing samples allow prompt recovery after a peer clock step.
    if not sock.pendingJump or delayDelta(sample, sock.jumpSample) notin normal:
      sock.pendingJump = true
      sock.jumpSample = sample
      return -1
    base = sock.jumpSample
    sock.resetBaseDelay(base, now)
  sock.pendingJump = false
  if now - sock.baseDelayTime >= BaseDelayInterval:
    let slots = int((now - sock.baseDelayTime) / BaseDelayInterval)
    # Filling skipped slots with the newest sample keeps their minima
    # neutral: these copies expire before the real sample's own slot.
    for i in 0 ..< slots:
      sock.baseDelayIdx = (sock.baseDelayIdx + 1) mod BaseDelaySlots
      sock.baseDelays[sock.baseDelayIdx] = sample
    sock.baseDelayTime += slots.float * BaseDelayInterval
    sock.baseDelayValid = min(BaseDelaySlots, sock.baseDelayValid + slots)
    base = sock.getBaseDelay()
  elif delayDelta(sample, sock.baseDelays[sock.baseDelayIdx]) < 0:
    sock.baseDelays[sock.baseDelayIdx] = sample
  max(0, delayDelta(sample, base))

proc updateBaseDelay*(sock: UtpSocket, delaySample: uint32) =
  ## Feed one raw BEP 29 timestamp difference into the rolling estimator.
  discard sock.recordDelay(delaySample, epochTime())

proc observeTimestamp*(sock: UtpSocket, timestamp: uint32, receivedAt = epochTime()) {.inline.} =
  ## Capture a peer timestamp at receipt without changing flow control.
  sock.lastPeerTimestamp = timestamp
  sock.replyMicros = microsAt(receivedAt) - timestamp
  sock.hasPeerTimestamp = true

proc computeTimestampDiff*(sock: UtpSocket): uint32 {.inline.} =
  ## Last receive-time measurement, zero before the first packet. Waiting
  ## to send an ACK, DATA or window update must not inflate this echo.
  sock.replyMicros

# Packet encoding/decoding

proc encodeDatagram(h: UtpPacketHeader, payload: openArray[char]): string =
  # Reserve the exact wire image once. The retransmit queue owns these
  # bytes, so neither the header nor a borrowed payload needs a temporary.
  when declared(newStringUninit):
    result = newStringUninit(UtpHeaderSize + payload.len)
  else:
    result = newString(UtpHeaderSize + payload.len)
  result[0] = char((h.packetType shl 4) or (h.version and 0x0F))
  result[1] = char(h.extension)
  bigEndian16(addr result[2], unsafeAddr h.connectionId)
  bigEndian32(addr result[4], unsafeAddr h.timestamp)
  bigEndian32(addr result[8], unsafeAddr h.timestampDiff)
  bigEndian32(addr result[12], unsafeAddr h.windowSize)
  bigEndian16(addr result[16], unsafeAddr h.seqNr)
  bigEndian16(addr result[18], unsafeAddr h.ackNr)
  if payload.len > 0:
    copyMem(addr result[UtpHeaderSize], unsafeAddr payload[0], payload.len)

proc encodeHeader*(h: UtpPacketHeader): string =
  ## Encode a uTP header to bytes (20 bytes).
  encodeDatagram(h, "")

proc decodeHeader*(data: string): UtpPacketHeader =
  ## Decode a uTP header from bytes.
  if data.len < UtpHeaderSize:
    raise newException(ValueError, "uTP packet too short: " & $data.len)

  result.packetType = (data[0].byte shr 4) and 0x0F
  result.version = data[0].byte and 0x0F
  result.extension = data[1].byte
  bigEndian16(addr result.connectionId, unsafeAddr data[2])
  bigEndian32(addr result.timestamp, unsafeAddr data[4])
  bigEndian32(addr result.timestampDiff, unsafeAddr data[8])
  bigEndian32(addr result.windowSize, unsafeAddr data[12])
  bigEndian16(addr result.seqNr, unsafeAddr data[16])
  bigEndian16(addr result.ackNr, unsafeAddr data[18])

proc decodePrefix(data: string, offset: var int): UtpPacket =
  # Validate the header and extension chain before borrowing any payload.
  result.header = decodeHeader(data)
  if result.header.version != UtpVersion:
    raise newException(ValueError, "unsupported uTP version: " & $result.header.version)

  offset = UtpHeaderSize

  # Parse extensions
  var extType = result.header.extension
  while extType != 0:
    if offset + 2 > data.len:
      raise newException(ValueError, "truncated uTP extension header")
    let nextExt = data[offset].byte
    let extLen = int(data[offset+1])
    offset += 2
    if offset + extLen > data.len:
      raise newException(ValueError, "truncated uTP extension")
    let extData = data.substr(offset, offset + extLen - 1)
    result.extensions.add((extType, extData))
    extType = nextExt
    offset += extLen

proc decodePacket*(data: string): UtpPacket =
  ## Decode a complete uTP packet.
  var offset: int
  result = decodePrefix(data, offset)
  if offset < data.len:
    result.payload = data.substr(offset)

proc encodePacket*(pkt: UtpPacket): string =
  ## Encode a complete uTP packet.
  ## Extension chain format: header.extension = first ext type,
  ## each ext starts with [next_ext_type, length, data].
  result = encodeHeader(pkt.header)
  # Extensions
  for i, ext in pkt.extensions:
    let nextType = if i + 1 < pkt.extensions.len: pkt.extensions[i + 1].kind
                   else: 0'u8
    result.add(char(nextType))
    result.add(char(ext.data.len.byte))
    result.add(ext.data)
  result.add(pkt.payload)

# Connection state machine

proc makePacketHeader(sock: UtpSocket, packetType: uint8,
                      connectionId: uint16,
                      ackNr: uint16): UtpPacketHeader {.inline.} =
  ## Build a uTP header with common fields filled from socket state.
  sock.advertisedWindow = sock.receiveWindow
  UtpPacketHeader(
    packetType: packetType,
    version: UtpVersion,
    connectionId: connectionId,
    timestamp: nowMicros(),
    timestampDiff: sock.computeTimestampDiff(),
    windowSize: sock.advertisedWindow.uint32,
    seqNr: sock.seqNr,
    ackNr: ackNr
  )

proc makeSynPacket*(sock: UtpSocket): string =
  ## Create a SYN packet to initiate connection.
  let hdr = sock.makePacketHeader(StSyn, sock.connectionId, ackNr = 0)
  sock.seqNr += 1
  sock.state = usSynSent
  return encodeHeader(hdr)

proc appendSack(sock: UtpSocket, data: var string) =
  # Never advertise a packet discarded by the receive budget. The omitted
  # ack_nr + 1 is the hole. Bit zero of byte zero represents ack_nr + 2.
  var mask: array[MaxSackBytes, byte]
  var size = 0
  template includeSeq(n: uint16) =
    let bit = int(n - sock.ackNr - 2'u16)
    if bit < MaxSackBytes * 8:
      let idx = bit shr 3
      mask[idx] = mask[idx] or (1'u8 shl (bit and 7))
      size = max(size, (idx or 3) + 1)
  for item in sock.inBuffer:
    if not sock.pendingFin or seqNrAfter(sock.finSeq, item.seqNr):
      includeSeq(item.seqNr)
  if sock.pendingFin: includeSeq(sock.finSeq)
  if size > 0:
    data[1] = char(UtpSelectiveAck)
    data.setLen(UtpHeaderSize + 2 + size)
    data[UtpHeaderSize] = '\0'
    data[UtpHeaderSize + 1] = char(size)
    copyMem(addr data[UtpHeaderSize + 2], addr mask[0], size)

proc makeStatePacket*(sock: UtpSocket): string =
  ## Create a STATE packet, including a selective ACK only across a gap.
  result = encodeHeader(sock.makePacketHeader(StState, sock.sendConnectionId, sock.ackNr))
  if sock.inBuffer.len > 0 or sock.pendingFin: sock.appendSack(result)

proc windowUpdate*(sock: UtpSocket): string =
  ## Low-level receive-side STATE to send after takeReceived, or empty.
  ## Reopen zero windows immediately. Coalesce smaller increases unless
  ## the peer just gained enough room for a full packet.
  if sock.state != usConnected: return ""
  let available = sock.receiveWindow
  if available > sock.advertisedWindow and
      (sock.advertisedWindow == 0 or
       (sock.advertisedWindow < MaxPacketSize and available >= MaxPacketSize) or
       available - sock.advertisedWindow >= min(16 * 1024, sock.receiveLimit div 4)):
    return sock.makeStatePacket()

proc queueDataPacket*(sock: UtpSocket, payload: openArray[char]) =
  ## Place a DATA packet in the retransmission queue. The newest entry
  ## owns the wire bytes so a synchronous send can borrow them directly.
  if sock.outBuffer.len >= MaxFlightPackets:
    raise newException(ValueError, "uTP sequence window is full")
  if sock.outBuffer.len == 0:
    sock.recovering = false
    sock.recoveryRto = 0
  let hdr = sock.makePacketHeader(StData, sock.sendConnectionId, sock.ackNr)
  var data = encodeDatagram(hdr, payload)
  sock.outBuffer.addLast(OutstandingPacket(
    seqNr: sock.seqNr,
    data: move(data),
    sentAt: epochTime()
  ))
  sock.seqNr += 1
  sock.curWindow += payload.len

proc makeDataPacket*(sock: UtpSocket, payload: string): string =
  ## Create a DATA packet and return a copy independent of the send queue.
  sock.queueDataPacket(payload)
  result = sock.outBuffer.peekLast().data

proc makeFinPacket*(sock: UtpSocket, releaseInput = false): string =
  ## Close the connection. Retries reuse the original FIN sequence number.
  ## Set releaseInput only when the local reader has been permanently
  ## detached. Keep just the unacknowledged flight for bounded recovery.
  if releaseInput:
    sock.receiveBuffer = ""
    sock.receiveOffset = 0
    sock.receiveWrap = 0
    sock.receiveLimit = 0
    sock.inBuffer = @[]
    sock.inPositions = default(Table[uint16, int])
    sock.reorderedBytes = 0
    sock.pendingFin = false
    # A formerly large send queue can still own thousands of empty slots.
    var pending = initDeque[OutstandingPacket](max(1, sock.outBuffer.len))
    while sock.outBuffer.len > 0: pending.addLast(sock.outBuffer.popFirst())
    sock.outBuffer = move(pending)
  var hdr = sock.makePacketHeader(StFin, sock.sendConnectionId, sock.ackNr)
  if sock.state == usFinSent:
    dec hdr.seqNr
  else:
    sock.seqNr += 1
    sock.state = usFinSent
  return encodeHeader(hdr)

proc makeResetPacket*(sock: UtpSocket): string =
  ## Create a RESET packet.
  let hdr = sock.makePacketHeader(StReset, sock.sendConnectionId, sock.ackNr)
  sock.state = usReset
  return encodeHeader(hdr)

proc credit(sock: UtpSocket, pkt: OutstandingPacket, now: float): int =
  if pkt.sacked: return
  result = pkt.data.len - UtpHeaderSize
  sock.curWindow -= result
  sock.bytesAcked += result
  if sock.beforeBackoff > 0:
    sock.rto = sock.beforeBackoff
    sock.beforeBackoff = 0
  # Karn's rule also covers a packet re-sent on a window update. A live
  # zero-window peer may reset the retry count without undoing that send.
  if pkt.retransmits > 0 or pkt.repeated or now <= pkt.sentAt: return
  let sample = max(1, int((now - pkt.sentAt) * 1_000_000))
  if sock.rtt == 0:
    sock.rtt = sample
    sock.rttVar = sample div 2
  else:
    sock.rttVar = (3 * sock.rttVar + abs(sock.rtt - sample)) div 4
    sock.rtt = (7 * sock.rtt + sample) div 8
  sock.rto = clamp((sock.rtt + 4 * sock.rttVar) div 1000, PacketLossTimeout, MaxRtoMs)

proc applySack(sock: UtpSocket, mask: string, ackNr: uint16, now: float): int =
  if mask.len < 4 or mask.len mod 4 != 0: return
  let base = ackNr + 2'u16 - sock.outBuffer[0].seqNr
  for i, octet in mask:
    var bits = octet.byte
    while bits != 0:
      let idx = int(base + uint16(i * 8 + countTrailingZeroBits(bits)))
      bits = bits and (bits - 1)
      if idx >= sock.outBuffer.len or sock.outBuffer[idx].sacked: continue
      let pkt = addr sock.outBuffer[idx]
      result += sock.credit(pkt[], now)
      pkt.sacked = true
      pkt.data = "" # Retain an indexable sequence slot, not the payload.
      sock.sackEnd = max(sock.sackEnd, idx + 1)

proc adjustWindow(sock: UtpSocket, gain: float) {.inline.} =
  # Carry sub-byte changes across ACKs. At either bound discard only
  # excess gain in that direction so the window can immediately reverse.
  # Bound the change before converting to an integer or adding bytes.
  let delta = gain + sock.windowFraction
  if delta <= float(MinCwndBytes - sock.maxWindow):
    sock.maxWindow = MinCwndBytes
    sock.windowFraction = 0
  elif delta >= float(MaxCwndBytes - sock.maxWindow):
    sock.maxWindow = MaxCwndBytes
    sock.windowFraction = 0
  else:
    let bytes = int(delta)
    sock.maxWindow += bytes
    sock.windowFraction = delta - bytes.float

proc processAck(sock: UtpSocket, pkt: UtpPacket, now: float, duplicate = false) =
  if sock.outBuffer.len == 0: return
  let ackNr = pkt.header.ackNr
  let timestampDiff = pkt.header.timestampDiff
  var totalBytesAcked = 0
  var removed = int(ackNr + 1'u16 - sock.outBuffer[0].seqNr)
  let sameAck = removed == 0
  if removed > sock.outBuffer.len:
    if sock.state == usFinSent and ackNr == sock.seqNr - 1:
      # FIN consumes sequence space but has no DATA slot.
      removed = sock.outBuffer.len
    elif removed >= 65536 - MaxSackBytes * 8:
      # A reordered ACK may still identify live slots in its mask.
      removed = 0
    else:
      return
  let advanced = removed > 0
  for i in 0 ..< removed:
    totalBytesAcked += sock.credit(sock.outBuffer.popFirst(), now)
  sock.sackEnd = max(0, sock.sackEnd - removed)

  var hasSack, newSack: bool
  if sock.outBuffer.len > 0:
    let before = totalBytesAcked
    for extension in pkt.extensions:
      if extension.kind == UtpSelectiveAck:
        hasSack = true
        totalBytesAcked += sock.applySack(extension.data, ackNr, now)
    newSack = totalBytesAcked > before
    # A cumulative ACK can stop just before previously SACKed packets.
    while sock.outBuffer.len > 0 and sock.outBuffer[0].sacked:
      discard sock.outBuffer.popFirst()
      dec sock.sackEnd
      inc removed

  if removed > 0:
    sock.duplicateAcks = 0
    sock.fastLimit = max(0, sock.fastLimit - removed)
    sock.fastCursor = max(0, sock.fastCursor - removed)
    if sock.recovering and (sock.outBuffer.len == 0 or
        seqNrAfter(sock.outBuffer[0].seqNr, sock.lastLossSeqNr)):
      sock.recovering = false
      sock.recoveryRto = 0
    elif advanced and sock.recoveryRto > 0 and sock.outBuffer.len > 0:
      # Consecutive losses at the tail provide no SACK evidence. A forward
      # ACK for the timed-out flight clocks one overdue head repair, never
      # a sweep. nextFast enforces the peer window and excludes retries.
      if now - sock.outBuffer[0].sentAt >= sock.recoveryRto.float / 1000:
        sock.fastLimit = max(sock.fastLimit, 1)
  if newSack:
    # Three distinct deliveries above a hole constitute loss evidence.
    # Replayed masks cannot count the same packet again. Every eligible
    # slot is scanned once by the repair cursor, even for multiple gaps.
    var above = 0
    for i in countdown(sock.sackEnd - 1, sock.fastLimit + 1):
      if sock.outBuffer[i].sacked:
        inc above
        if above == 3:
          sock.fastLimit = i
          break
  elif sameAck and duplicate and not hasSack and sock.outBuffer.len > 0 and
      sock.outBuffer[0].data.len - UtpHeaderSize <= sock.wndSize.int:
    sock.duplicateAcks = min(3, sock.duplicateAcks + 1)
    if sock.duplicateAcks == 3: sock.fastLimit = max(sock.fastLimit, 1)

  # Initial zero means no measurement. A running clock can legitimately
  # cross zero once a relative baseline has been established.
  if totalBytesAcked > 0 and (timestampDiff != 0 or sock.baseDelayValid != 0):
    let queuingDelay = sock.recordDelay(timestampDiff, now)
    if queuingDelay >= 0:
      if sock.slowStart:
        # Slow start: exponential growth until congestion signal
        if queuingDelay > DelayTarget:
          # Congestion detected — exit slow start
          sock.ssthresh = sock.maxWindow
          sock.slowStart = false
        elif sock.maxWindow >= sock.ssthresh:
          # Reached threshold — exit slow start
          sock.slowStart = false
        else:
          sock.adjustWindow(totalBytesAcked.float)  # ~doubles per RTT

      if not sock.slowStart:
        # LEDBAT: cwnd += MAX_CWND_INCREASE * (TARGET - qdelay) / TARGET * bytes_acked / cwnd
        let offTarget = clamp(
          (DelayTarget.float - queuingDelay.float) / DelayTarget.float,
          -1.0, 1.0)
        let scaledGain = MaxCwndIncrease.float * offTarget *
                         totalBytesAcked.float / max(1, sock.maxWindow).float
        sock.adjustWindow(scaledGain)

proc rememberPacket(sock: UtpSocket, seqNr: uint16, data: sink string) =
  # Never let a gap consume the space needed for its own retransmission.
  # Packets that do not fit remain unacknowledged, exactly like packet loss.
  if sock.inBuffer.len >= UtpMaxReorderPackets or
      sock.receiveWindow - data.len < UtpMaxDatagramSize - UtpHeaderSize or
      sock.inPositions.hasKey(seqNr):
    return
  sock.inPositions[seqNr] = sock.inBuffer.len
  sock.reorderedBytes += data.len
  sock.inBuffer.add((seqNr, move(data)))

proc receiveOrdered(sock: UtpSocket, data: string, offset: int, bufferPayload: bool): string =
  # The datagram is live until this call returns. Append its payload directly
  # to the ring instead of allocating and copying a temporary substring.
  inc sock.ackNr
  sock.bytesReceived += data.len - offset
  if offset < data.len:
    if bufferPayload:
      sock.queueReceived(data.toOpenArray(offset, data.high))
    else:
      result = data.substr(offset)

  # Each contiguous packet moves from the reorder index at most once.
  while sock.inBuffer.len > 0:
    let next = sock.ackNr + 1
    if sock.pendingFin and next == sock.finSeq: break
    let pos = sock.inPositions.getOrDefault(next, -1)
    if pos < 0: break
    var current = move(sock.inBuffer[pos].data)
    sock.reorderedBytes -= current.len
    sock.inPositions.del(next)
    sock.inBuffer.del(pos)
    if pos < sock.inBuffer.len:
      sock.inPositions[sock.inBuffer[pos].seqNr] = pos
    inc sock.ackNr
    sock.bytesReceived += current.len
    if bufferPayload:
      if sock.receiveBuffer.len == 0:
        sock.receiveBuffer = move(current)
      else:
        sock.queueReceived(current)
    elif result.len == 0:
      result = move(current)
    else:
      result.add(current)

proc refreshWindow(sock: UtpSocket, data: var string)

proc noteLoss(sock: UtpSocket, now: float) =
  if sock.recovering: return
  sock.recovering = true
  sock.lastLossSeqNr = sock.outBuffer.peekLast().seqNr
  sock.lastLossTime = now
  sock.maxWindow = max(MinCwndBytes, sock.maxWindow div 2)
  sock.windowFraction = 0
  if sock.slowStart:
    sock.ssthresh = sock.maxWindow
    sock.slowStart = false

proc retry(sock: UtpSocket, pkt: var OutstandingPacket, now: float): string =
  pkt.repeated = true
  pkt.sentAt = now
  sock.refreshWindow(pkt.data)
  pkt.data

proc nextFast(sock: UtpSocket, now: float): string =
  while sock.fastCursor < sock.fastLimit and sock.state in {usConnected, usFinSent}:
    let pkt = addr sock.outBuffer[sock.fastCursor]
    if not pkt.sacked and not pkt.repeated and pkt.retransmits == 0:
      if pkt.data.len - UtpHeaderSize > sock.wndSize.int: break
      inc sock.fastCursor
      inc pkt.retransmits
      sock.noteLoss(now)
      return sock.retry(pkt[], now)
    inc sock.fastCursor

proc takeFastRetransmits*(sock: UtpSocket): seq[string] =
  ## Drain a bounded batch of additional repairs after processIncoming.
  ## STATE returns its first repair directly. DATA still returns its ACK.
  ## checkTimeouts also drains outstanding repairs for low-level callers.
  if sock.fastCursor >= sock.fastLimit: return
  let now = epochTime()
  for i in 0 ..< FastRetryBurst:
    let packet = sock.nextFast(now)
    if packet.len == 0: break
    result.add(packet)

proc currentWindow(sock: UtpSocket, hdr: UtpPacketHeader, now: float): bool {.inline.} =
  # Window advertisements describe the sender's current receive queue.
  # A reordered report can still carry useful SACKs, but cannot undo a
  # newer pause or reopen. The live flight is shorter than one sequence
  # wrap, including the optional FIN just beyond the last DATA.
  if sock.state in {usConnected, usFinSent}:
    if hdr.packetType notin {StState, StData, StFin}: return false
    let behind = int(sock.seqNr - 1'u16 - hdr.ackNr)
    if behind > sock.outBuffer.len + ord(sock.state == usFinSent): return false
    # STATE consumes no sequence number. Compare sender timestamps modulo
    # 2^32 only for the same ACK. Equal clocks carry no ordering evidence.
    # After an idle interval or a clock reset, allow a fresh baseline.
    if hdr.ackNr == sock.windowAck and sock.windowReceived != 0 and
        cast[int32](hdr.timestamp - sock.windowTimestamp) < 0 and
        now - sock.windowReceived < MaxDelayMicros.float / 1e6:
      return false
    sock.windowAck = hdr.ackNr
    sock.windowTimestamp = hdr.timestamp
    sock.windowReceived = now
  true

proc processIncoming*(sock: UtpSocket, data: string, bufferPayload = false,
                      receivedAt = 0.0): tuple[
    response: string, payload: string, stateChanged: bool] =
  ## Process an incoming uTP packet.
  ## Returns: response packet to send (if any), extracted payload, whether state changed.
  ## Send any takeFastRetransmits results after this response.
  ## By default returned payload is considered consumed. For a slow low-level
  ## reader pass bufferPayload=true to queue it instead, charging it against
  ## the advertised receive window until takeReceived consumes it.
  let now = epochTime()
  var offset: int
  let pkt = decodePrefix(data, offset)
  let hdr = pkt.header

  # A delayed STATE or RESET must not decide a different dial or poison its
  # window, timing samples or receive sequence before the valid reply.
  if sock.state == usSynSent and hdr.packetType in {StState, StReset} and
      (hdr.connectionId != sock.connectionId or hdr.ackNr != sock.seqNr - 1'u16):
    return

  if hdr.packetType == StSyn and sock.state in {usConnected, usFinSent}:
    # Losing the first STATE must not shift the peer's stream start past
    # any DATA we queued in the meantime. Refresh only the timing fields
    # and receive credit. Never change the live send cursor.
    if sock.answeredSyn and hdr.connectionId == sock.sendConnectionId and
        hdr.seqNr == sock.ackNr and sock.bytesReceived == 0 and
        (sock.state == usConnected or hdr.timestamp == sock.synTimestamp):
      sock.observeTimestamp(hdr.timestamp, if receivedAt > 0: receivedAt else: now)
      var reply = sock.makePacketHeader(StState, sock.sendConnectionId, hdr.seqNr)
      reply.seqNr = sock.synReplySeq
      result.response = encodeHeader(reply)
    return

  sock.lastRecvTime = now
  sock.observeTimestamp(hdr.timestamp, if receivedAt > 0: receivedAt else: now)
  # If a blocked packet fits again, resend it before allowing new DATA
  # through. A probe that was refused must not create a gap for one RTO.
  let current = sock.currentWindow(hdr, now)
  let reopened = current and hdr.packetType == StState and sock.state in {usConnected, usFinSent} and
    sock.outBuffer.len > 0 and sock.outBuffer[0].seqNr == hdr.ackNr + 1 and
    sock.outBuffer[0].data.len - UtpHeaderSize > sock.wndSize.int and
    sock.outBuffer[0].data.len - UtpHeaderSize <= hdr.windowSize.int
  # A repeated ACK with unchanged credit still provides loss evidence
  # when reports arrive out of timestamp order. processAck checks its
  # sequence separately. A stale change in credit is never a duplicate.
  let duplicate = hdr.packetType == StState and
    (hdr.windowSize == sock.wndSize or (current and hdr.windowSize < sock.wndSize))
  if current: sock.wndSize = hdr.windowSize
  if hdr.packetType == StSyn and sock.state in {usIdle, usSynSent}:
    sock.synReplySeq = sock.seqNr
    sock.synTimestamp = hdr.timestamp
    sock.answeredSyn = true

  case sock.state
  of usIdle:
    if hdr.packetType == StSyn:
      # Incoming connection
      sock.connectionId = hdr.connectionId + 1
      sock.sendConnectionId = hdr.connectionId
      sock.ackNr = hdr.seqNr
      sock.state = usConnected
      result.response = sock.makeStatePacket()
      result.stateChanged = true

  of usSynSent:
    if hdr.packetType == StReset:
      # Only a RESET answering this SYN can end the wait early. The
      # peer may still retry TCP or accept a crossed inbound stream.
      sock.state = usReset
      result.stateChanged = true
    elif hdr.packetType == StState:
      # SYN-ACK received — STATE doesn't consume a sequence number
      sock.ackNr = hdr.seqNr - 1
      sock.state = usConnected
      sock.processAck(pkt, now)
      result.stateChanged = true
    elif hdr.packetType == StSyn:
      # Simultaneous open (BEP 55 holepunch race): both sides sent SYN.
      # SYN consumes a sequence number, so ackNr = seqNr (not seqNr - 1).
      sock.ackNr = hdr.seqNr
      sock.connectionId = hdr.connectionId + 1
      sock.sendConnectionId = hdr.connectionId
      sock.state = usConnected
      result.response = sock.makeStatePacket()
      result.stateChanged = true

  of usConnected, usFinSent:
    case hdr.packetType
    of StData, StFin:
      let expectedSeq = sock.ackNr + 1
      if hdr.packetType == StFin:
        # FIN consumes sequence space. A reordered FIN is a boundary,
        # not permission to skip over the tail of the stream.
        if seqNrAfter(hdr.seqNr, sock.ackNr) and not sock.pendingFin:
          sock.pendingFin = true
          sock.finSeq = hdr.seqNr
      elif hdr.seqNr == expectedSeq:
        if data.len - offset <= sock.receiveWindow:
          result.payload = sock.receiveOrdered(data, offset, bufferPayload)
      elif seqNrAfter(hdr.seqNr, expectedSeq) and
          (not sock.pendingFin or seqNrAfter(sock.finSeq, hdr.seqNr)):
        sock.rememberPacket(hdr.seqNr, data.substr(offset))
      if sock.pendingFin and sock.ackNr + 1 == sock.finSeq:
        sock.ackNr = sock.finSeq
        sock.pendingFin = false
        sock.inBuffer = @[]
        sock.inPositions = default(Table[uint16, int])
        sock.reorderedBytes = 0
        sock.state = usDestroyed
        result.stateChanged = true
      result.response = sock.makeStatePacket()
      sock.processAck(pkt, now)

    of StState:
      # ACK only
      sock.processAck(pkt, now, duplicate)
      if reopened:
        result.response = sock.retry(sock.outBuffer[0], now)
      elif sock.state == usFinSent and hdr.ackNr == sock.seqNr - 1 and not sock.pendingFin:
        sock.state = usDestroyed
        result.stateChanged = true
      elif sock.fastCursor < sock.fastLimit:
        result.response = sock.nextFast(now)

    of StReset:
      sock.state = usReset
      result.stateChanged = true

    else:
      discard

  else:
    discard

proc canSend*(sock: UtpSocket): bool =
  ## Check if we can send more data (window allows it).
  sock.state == usConnected and
  sock.outBuffer.len < MaxFlightPackets and
  sock.curWindow < sock.maxWindow and
  sock.curWindow < sock.wndSize.int

proc sendWindowAvailable*(sock: UtpSocket): int =
  ## How many bytes we can send right now.
  if not sock.canSend():
    return 0
  min(sock.maxWindow - sock.curWindow, sock.wndSize.int - sock.curWindow)

proc refreshWindow(sock: UtpSocket, data: var string) =
  # A retransmission must not reopen an old receive window or re-advertise
  # zero after a reader has caught up. Keep the sequence and payload but
  # report current timing. A SYN retains its simultaneous-open tie break.
  if data.len >= UtpHeaderSize and data[0].byte shr 4 == StData:
    let stamp = nowMicros()
    let delay = sock.computeTimestampDiff()
    for i in 0 ..< 4:
      data[4 + i] = char((stamp shr (24 - 8 * i)) and 255)
      data[8 + i] = char((delay shr (24 - 8 * i)) and 255)
    let available = sock.receiveWindow
    data[12] = char((available shr 24) and 255)
    data[13] = char((available shr 16) and 255)
    data[14] = char((available shr 8) and 255)
    data[15] = char(available and 255)
    data[18] = char(sock.ackNr shr 8)
    data[19] = char(sock.ackNr and 255)
    sock.advertisedWindow = available

proc checkTimeouts*(sock: UtpSocket): seq[string] =
  ## Repair known losses first. On expiry retry only the oldest hole,
  ## doubling the timeout until forward progress or the retry limit.
  if sock.outBuffer.len == 0 or sock.state in {usReset, usDestroyed}: return
  let now = epochTime()
  let timeoutSec = sock.rto.float / 1000.0
  let maxRetx = if sock.maxRetransmit > 0: sock.maxRetransmit else: MaxRetransmit
  let first = addr sock.outBuffer[0]

  # A live peer with insufficient space for the first outstanding packet
  # is applying backpressure. Probe only that packet and leave the loss
  # counters and congestion window alone. A silent peer still times out.
  if sock.state in {usConnected, usFinSent} and first.data.len - UtpHeaderSize > sock.wndSize.int:
    if now - first.sentAt >= max(1.0, timeoutSec):
      if sock.lastRecvTime >= first.sentAt:
        first.retransmits = 0
      else:
        inc first.retransmits
      if first.retransmits > maxRetx:
        sock.state = usReset
        return
      result.add(sock.retry(first[], now))
    return
  result = sock.takeFastRetransmits()
  if result.len != 0 or now - first.sentAt < timeoutSec: return
  if first.retransmits >= maxRetx:
    sock.state = usReset
    return
  inc first.retransmits
  if sock.beforeBackoff == 0: sock.beforeBackoff = sock.rto
  sock.recoveryRto = sock.beforeBackoff
  sock.rto = min(MaxRtoMs, clamp(sock.rto, 1, MaxRtoMs) * 2)
  sock.noteLoss(now)
  result.add(sock.retry(first[], now))
