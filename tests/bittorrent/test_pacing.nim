## In-memory peer streams and a shared bandwidth budget. No sockets or disk.
import std/strutils
include cps/bittorrent/peer
import cps/mt/mtruntime

proc tokens(limiter: BandwidthLimiter, dir: Direction): float =
  withSpinLock(limiter.lock):
    result = limiter.buckets[dir].tokens

proc testFifo(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 1024, percent = 100)
  await lim.consume(MinBurstBytes, Download)
  let first = lim.consume(8192, Download)
  let middle = lim.consume(4096, Download)
  let last = lim.consume(2048, Download)
  let barrier = lim.waitForBudget(Download)
  doAssert not first.finished and not middle.finished and not last.finished
  # A later cancellation must never return the earlier consumer's debit.
  middle.cancel()
  await cpsYield()
  doAssert middle.isCancelled and lim.tokens(Download) < -7500
  lim.refund(8192, Download)
  doAssert first.finished and not last.finished and not barrier.finished
  let next = lim.consume(8192, Download)
  lim.refund(2048, Download)
  doAssert last.finished and barrier.finished and not next.finished
  next.cancel()
  while lim.tokens(Download) < 0: await cpsYield()
  doAssert lim.tokens(Download) < 1024
  echo "PASS: FIFO grants, waiting cancellation and independent budget barriers"

proc testRateChanges(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(uploadBps = 1024, percent = 100)
  await lim.consume(MinBurstBytes, Upload)
  let first = lim.reserveBandwidth(8192, Upload)
  let waiting = first.waitForBudget()
  let second = lim.reserveBandwidth(4096, Upload)
  let tail = second.waitForBudget()
  # A settings save that leaves this rate unchanged cannot refill the burst.
  lim.updateLimits(uploadBps = 1024, percent = 100)
  doAssert lim.tokens(Upload) < -7500 and not waiting.finished
  lim.updateLimits(percent = 50)
  doAssert lim.effectiveRate(Upload) == 512 and lim.tokens(Upload) < -7500
  first.refund()
  first.refund()
  doAssert waiting.finished and not tail.finished and lim.tokens(Upload) < -3500
  lim.updateLimits(uploadBps = 256 * 1024)
  await withTimeout(tail, 700)
  doAssert lim.tokens(Upload) > -132
  let third = lim.consume(512 * 1024, Upload)
  let fourth = lim.consume(BlockSize, Upload)
  lim.updateLimits(uploadBps = -1)
  doAssert third.finished and fourth.finished and not lim.isLimited(Upload)
  lim.updateLimits(uploadBps = 1024)
  await lim.consume(MinBurstBytes, Upload)
  let balance = lim.tokens(Upload)
  second.refund()
  doAssert lim.tokens(Upload) == balance
  echo "PASS: refunds are exact, live rate changes preserve debt and disabling wakes waiters"

type Receipts = ref object
  ids: seq[int]

proc repeatCharge(lim: BandwidthLimiter, id: int, receipts: Receipts): CpsVoidFuture {.cps.} =
  for i in 0 ..< 3:
    await lim.consume(BlockSize, Download)
    receipts.ids.add(id)

proc testRepeatingPeers(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 512 * 1024, percent = 100)
  await lim.consume(128 * 1024, Download)
  let receipts = Receipts()
  let a = lim.repeatCharge(1, receipts)
  let b = lim.repeatCharge(2, receipts)
  let c = lim.repeatCharge(3, receipts)
  await waitAll([a, b, c])
  doAssert receipts.ids == @[1, 2, 3, 1, 2, 3, 1, 2, 3], $receipts.ids
  echo "PASS: repeat consumers share successive slots without postponing one another"

proc testPeer(lim: BandwidthLimiter): PeerConn =
  result = newPeerConn("127.0.0.1", 6110, default(array[20, byte]),
    default(array[20, byte]), newAsyncChannel[PeerEvent]())
  result.state = psActive
  result.bandwidthLimiter = lim
  result.stream = newBufferStream()
  result.reader = newBufferedReader(result.stream, ReadQuantum)

proc testStoppedHandshake(incoming: bool): CpsVoidFuture {.cps.} =
  let root = newBandwidthLimiter(uploadBps = 1, downloadBps = 1, percent = 100)
  let lane = newTransferLimiter(root, uploadBps = 1)
  await root.consume(MinBurstBytes - 32, Upload)
  let p = testPeer(lane)
  p.state = psHandshaking
  var dial: CpsFuture[string]
  var reply: CpsVoidFuture
  if incoming:
    var remote: array[20, byte]
    remote[0] = 1
    await p.stream.write(encodeHandshake(p.infoHash, remote))
    reply = p.runIncoming(p.stream, MseCryptoPlaintext)
  else:
    dial = p.performHandshake()
  while root.tokens(Upload) > -30: await cpsYield()
  let other = root.consume(16, Upload)
  doAssert not other.finished
  p.commands.close()
  p.closeStream()
  p.closeStream()
  await withTimeout(other, 500)
  if incoming:
    await reply
    # The remote greeting already arrived. Only the reply was unsent.
    doAssert root.tokens(Download) == (MinBurstBytes - HandshakeLength).float
  else:
    let failure = await dial
    doAssert failure.len > 0 and root.tokens(Download) == MinBurstBytes.float
  doAssert root.tokens(Upload) >= 16 and root.tokens(Upload) < 20
  doAssert lane.tokens(Upload) == MinBurstBytes.float and not p.hasPendingUpload
  echo "PASS: stopping a blocked handshake refunds the unsent greeting exactly once, incoming=", incoming

proc testSentHandshake(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(uploadBps = 1, downloadBps = 1, percent = 100)
  # An immediate grant can still meet an already closed carrier. No
  # closeStream callback has withdrawn this reservation on our behalf.
  let closed = testPeer(lim)
  closed.state = psHandshaking
  closed.stream.close()
  let unsent = await closed.performHandshake()
  doAssert unsent.len > 0 and not closed.hasPendingUpload
  doAssert lim.tokens(Upload) == MinBurstBytes.float
  closed.closeStream()
  let p = testPeer(lim)
  p.state = psHandshaking
  var otherSwarm: array[20, byte]
  otherSwarm[0] = 1
  await p.stream.write(encodeHandshake(otherSwarm, p.peerId))
  let failure = await p.performHandshake()
  doAssert failure == "info hash mismatch"
  p.closeStream()
  for direction in [Upload, Download]:
    doAssert lim.tokens(direction) == (MinBurstBytes - HandshakeLength).float
  echo "PASS: rejecting a mismatched swarm preserves both handshake charges"

proc testIdlePeers(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 1024, percent = 100)
  var readers: seq[CpsVoidFuture] = @[]
  var peers: seq[PeerConn] = @[]
  for i in 0 ..< 32:
    let peer = testPeer(lim)
    readers.add(peer.readLoop())
    peers.add(peer)
  await cpsYield()
  doAssert lim.tokens(Download) == MinBurstBytes.float
  let other = testPeer(lim)
  await other.stream.write(encodeKeepAlive() & encodeMessage(interestedMsg()))
  let ka = await other.readMessage()
  let msg = await other.readMessage()
  doAssert ka.isKeepAlive and msg.msg.id == msgInterested
  doAssert lim.tokens(Download) >= MinBurstBytes.float - 9
  for i in 0 ..< peers.len:
    readers[i].cancel()
    peers[i].closeStream()
  doAssert lim.consume(4, Download).finished
  other.closeStream()
  echo "PASS: 32 idle readers and their cancellation do not spend another transfer's budget"

const testRecordBoundary = declared(readExactOrEof)

proc testFrameEof(): CpsVoidFuture {.cps.} =
  # A normal seed disconnect may follow a complete frame. A partial header
  # or a payload that never arrives must retain the short-read diagnosis.
  let records = [encodeKeepAlive(), "\0\0", "\0\0\0\4", "\0\0\0\4x"]
  var index = 0
  while index < records.len:
    let peer = testPeer(nil)
    await peer.stream.write(records[index])
    BufferStream(peer.stream).signalEof()
    let read = peer.readLoop()
    await waitAll(read)
    if index == 0:
      doAssert not read.hasError
    else:
      doAssert read.hasError and read.getError of ConnectionClosedError
    peer.closeStream()
    inc index
  echo "PASS: ordinary peer close is distinct from truncated header and payload"

proc testBufferedFrameOwnership(): CpsVoidFuture {.cps.} =
  # These frames cross a reader fill and reuse the reader's storage. Keep
  # the first block alive through control frames, the next block and EOF.
  let p = testPeer(nil)
  let first = repeat('a', 303)
  let last = repeat('z', BlockSize)
  await p.stream.write(encodeMessage(pieceMsg(0x10203040'u32, 0x50607080'u32, first)) &
    encodeKeepAlive() & encodeMessage(requestMsg(7, 9, 123)) &
    encodeMessage(pieceMsg(1234, BlockSize, last)))
  BufferStream(p.stream).signalEof()
  await p.readLoop()
  let a = await p.events.recv()
  let b = await p.events.recv()
  let c = await p.events.recv()
  doAssert a.kind == pekBlock and a.blockIndex == 0x10203040'u32
  doAssert a.blockBegin == 0x50607080'u32 and a.blockData == first
  doAssert b.kind == pekRequest and b.reqIndex == 7 and b.reqBegin == 9 and b.reqLength == 123
  doAssert c.kind == pekBlock and c.blockIndex == 1234 and c.blockData == last
  doAssert p.events.isEmpty and p.bytesDownloaded == first.len + last.len
  p.closeStream()
  echo "PASS: buffered frames retain their own payload across refills and control messages"

proc testStreamProgress(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
  let now = epochTime()
  p.trackRequest(2, 0, now, BlockSize)
  p.trackRequest(3, 0, now, 493)
  p.trackStreamProgress(true)
  let data = encodeMessage(pieceMsg(2, 0, repeat('x', BlockSize)))
  await p.stream.write(data[0 ..< 13 + 1000])
  let reading = p.readMessage()
  while p.outstandingBytes == BlockSize + 493: await cpsYield()
  doAssert p.outstandingBytes == BlockSize - 1000 + 493
  # A cancel while the read loop is parked must not credit the next block.
  p.dropRequestAt(0)
  doAssert p.outstandingBytes == 493
  await p.stream.write(data[13 + 1000 .. ^1])
  let frame = await reading
  doAssert frame.msg.blockData.len == BlockSize and p.outstandingBytes == 493
  p.dropRequestAt(0)
  doAssert p.outstandingBytes == 0
  p.closeStream()
  echo "PASS: streaming subtracts partial wire payload only for a matching live request"

proc testInterruptedFrame(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 1024, percent = 100)
  await lim.consume(MinBurstBytes - 512, Download)
  let p = testPeer(lim)
  let data = encodeMessage(pieceMsg(0, 0, repeat('x', BlockSize)))
  await p.stream.write(data[0 ..< 4])
  let read = p.readLoop()
  while lim.tokens(Download) > -15000 or p.readWaitAt == 0: await cpsSleep(1)
  let blocked = p.requestClock(epochTime())
  doAssert p.requestClock(epochTime() + 180) == blocked
  let other = lim.consume(100, Download)
  doAssert not other.finished
  p.closeStream()
  p.closeStream()
  await waitAll([read, other])
  doAssert read.hasError and not other.hasError
  doAssert lim.tokens(Download) >= 408 and lim.tokens(Download) < 800
  echo "PASS: closing a partial frame returns the unused payload and releases the next peer"

proc testReadDeadline(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 1, percent = 100)
  await lim.consume(MinBurstBytes, Download)
  let p = testPeer(lim)
  let data = encodeMessage(pieceMsg(0, 0, repeat('x', BlockSize)))
  await p.stream.write(data[0 ..< 4])
  let read = p.readMessage()
  # Delay each grant independently. No limiter credit may mask a stalled
  # socket after the permits have actually been granted.
  while p.readWaitAt == 0: await cpsYield()
  doAssert p.requestClock(epochTime() + 180) == p.readWaitAt
  lim.refund(4, Download)
  while lim.tokens(Download) > -15000 or p.readWaitAt == 0: await cpsYield()
  doAssert p.requestClock(epochTime() + 180) == p.requestClock(epochTime())
  lim.refund(data.len - 4, Download)
  while p.readWaitAt > 0: await cpsYield()
  let now = epochTime()
  doAssert not read.finished and p.readWaited > 0
  doAssert p.requestClock(now + 31) - p.requestClock(now) == 31
  await p.stream.write(data[4 .. ^1])
  let frame = await read
  doAssert frame.msg.blockData.len == BlockSize
  p.closeStream()
  echo "PASS: both header and payload budget waits suspend deadlines, socket reads resume them"

proc testFrameBudget(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(downloadBps = 1, percent = 100)
  await lim.consume(MinBurstBytes, Download)
  let p = testPeer(lim)
  let data = encodeMessage(pieceMsg(0, 0, repeat('x', BlockSize)))
  await p.stream.write(data & data)
  BufferStream(p.stream).signalEof()
  let reader = p.readLoop()
  while p.readWaitAt == 0: await cpsYield()
  await cpsSleep(2)
  lim.updateLimits(downloadBps = -1)
  let first = await p.events.recv()
  let next = await p.events.recv()
  await reader
  doAssert first.kind == pekBlock and first.blockBudgetWait > 0
  doAssert next.kind == pekBlock and next.blockBudgetWait == 0
  p.closeStream()
  echo "PASS: download waits follow only the frame billed by the limiter"

proc testLargeFrame(): CpsVoidFuture {.cps.} =
  let p = testPeer(newBandwidthLimiter(downloadBps = 512 * 1024, percent = 100))
  var data = newSeq[byte](ReadQuantum * 3 + 17)
  data[0] = 17
  data[ReadQuantum] = 33
  data[^1] = 57
  await p.stream.write(encodeMessage(bitfieldMsg(data)) & encodeMessage(chokeMsg()))
  let bits = await p.readMessage()
  let choke = await p.readMessage()
  doAssert bits.msg.bitfield == data and choke.msg.id == msgChoke
  p.closeStream()
  echo "PASS: multi-slice bitfield and following frame retain exact boundaries"

proc testPeerEventPressure(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
  p.trackInboxBlocks = true
  p.events = newAsyncChannel[PeerEvent](1)
  for i in 0 ..< 3:
    await p.stream.write(encodeMessage(pieceMsg(i.uint32, 0, repeat(char(ord('a') + i), BlockSize))))
  await p.stream.write(encodeMessage(chokeMsg()))
  let reader = p.readLoop()
  # One event is buffered and one sender is waiting. The reader must
  # leave the third frame alone until the consumer frees a slot.
  while p.bytesDownloaded < 2 * BlockSize or p.readWaitAt == 0: await cpsYield()
  doAssert p.events.isFull and p.bytesDownloaded == 2 * BlockSize and p.inboxBlocks == 2
  doAssert p.requestClock(epochTime() + 180) == p.requestClock(epochTime())
  for i in 0 ..< 3:
    let evt = await p.events.recv()
    doAssert evt.kind == pekBlock and evt.blockIndex == i.uint32
    doAssert evt.blockBudgetWait == 0
    doAssert evt.blockData == repeat(char(ord('a') + i), BlockSize)
  let control = await p.events.recv()
  doAssert control.kind == pekChoke and p.events.isEmpty

  # A close may land after the final error or disconnect report has
  # already parked. These notifications no longer have a consumer.
  doAssert p.events.trySend(PeerEvent(kind: pekConnected))
  let reporting = p.emitEvent(PeerEvent(kind: pekError, errMsg: "closed"))
  let leaving = p.emitEvent(PeerEvent(kind: pekDisconnected))
  await p.stream.write(encodeMessage(pieceMsg(3, 0, "tail")))
  while p.bytesDownloaded < 3 * BlockSize + 4: await cpsYield()
  doAssert not reader.finished and not reporting.finished and not leaving.finished
  p.events.close()
  await waitAll([reader, reporting, leaving])
  doAssert reader.hasError and reader.getError() of ChannelClosed
  doAssert not reporting.hasError and not leaving.hasError
  p.closeStream()
  echo "PASS: full peer inbox pauses reads, preserves frame order and releases senders on close"

type SlowStream = ref object of AsyncStream
  parked: CpsVoidFuture
  wire, tail: string
  sizes: seq[int]
  mixed: bool
  uploaded: int64

proc stall(stream: AsyncStream, data: string): CpsVoidFuture =
  let s = SlowStream(stream)
  s.sizes.add(data.len)
  if s.parked == nil:
    s.parked = newCpsVoidFuture()
    s.wire.add(data[0 ..< 2])
    s.tail = data[2 .. ^1]
    return s.parked
  if not s.parked.finished: s.mixed = true
  s.wire.add(data)
  completedVoidFuture()

proc testWritingPayload(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  doAssert p.receipts == nil
  await p.sendPieceBlock(0, 0, "data", 10.0)
  let queued = p.uploadStatus()
  doAssert queued.pending.len == 1 and queued.pending[0].stage == "Queued"
  doAssert queued.pending[0].requestedAt == 10.0 and queued.recent.len == 0
  let msg = p.commands.tryRecv().unsafeGet()
  let writing = p.sendMessage(msg)
  while stream.parked == nil: await cpsYield()
  # The writer has taken the frame out of the queue, but the transport
  # still owns it. A limit reduction must not truncate this upload.
  doAssert p.queuedUploadBlocks.len == 0 and p.hasPendingUpload
  let pending = p.uploadStatus()
  doAssert pending.pending.len == 1 and pending.pending[0].stage == "Writing"
  doAssert pending.sent == 0 and pending.firstSentAt == 0
  doAssert not p.cancelUpload(0, 0, 4)
  stream.parked.complete()
  await writing
  doAssert not p.hasPendingUpload and p.bytesUploaded == 4
  let sent = p.uploadStatus()
  doAssert sent.pending.len == 0 and sent.sent == 1 and sent.recent.len == 1
  doAssert sent.recent[0].requestedAt == 10.0 and sent.recent[0].sentAt == sent.firstSentAt
  for i in 1 .. 2 * RecentPeerBlockCount:
    await p.sendPieceBlock(i.uint32, 256, "data", float(i))
    await p.sendMessage(p.commands.tryRecv().unsafeGet())
  let wrapped = p.uploadStatus()
  doAssert wrapped.sent == 2 * RecentPeerBlockCount + 1 and wrapped.firstSentAt == sent.firstSentAt
  doAssert wrapped.recent.len == RecentPeerBlockCount and wrapped.pending.len == 0
  for i, item in wrapped.recent:
    doAssert item.piece == 2 * RecentPeerBlockCount - i and item.offset == 256
    doAssert item.length == 4 and item.stage == "Sent" and item.requestedAt == item.piece.float
  doAssert sent.recent[0].piece == 0 and pending.pending[0].stage == "Writing"
  p.closeStream()
  echo "PASS: partial writes remain visible and completed block history is bounded and newest first"

proc testUnsentPayload(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  await p.sendPieceBlock(0, 0, "data")
  doAssert p.cancelUpload(0, 0, 4)
  doAssert not p.cancelUpload(0, 0, 4)
  doAssert p.uploadStatus.pending.len == 0
  p.peerSupportsFastExt = false
  await p.sendMessage(p.commands.tryRecv().unsafeGet())
  await p.sendPieceBlock(1, 0, "data")
  let writer = p.sendMessage(p.commands.tryRecv().unsafeGet())
  while stream.parked == nil: await cpsYield()
  stream.parked.fail(newException(AsyncIoError, "partial payload write"))
  await waitAll([writer])
  doAssert writer.hasError and not p.hasPendingUpload
  let up = p.uploadStatus()
  doAssert up.sent == 0 and up.recent.len == 0 and up.pending.len == 0
  doAssert p.receipts == nil and p.bytesUploaded == 0
  p.closeStream()
  echo "PASS: cancelled or failed writes never produce a completed block receipt"

proc testUploadBurst(size: int, fail, disconnect: bool,
                     transport = ptTcp): CpsVoidFuture {.cps.} =
  let p = testPeer(newBandwidthLimiter())
  p.transport = transport
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.peerSupportsFastExt = true
  p.torrentWireUploaded = addr stream.uploaded
  p.uploadBudget = newUploadBudget()
  let count = if transport == ptUtp: 1 else: min(MaxUploadFrames, MaxUploadPayload div size)
  var expected = ""
  for i in 0 ..< count + 2:
    let data = repeat(char(65 + i), size)
    await p.sendPieceBlock(i.uint32, 7, data, 100.0 + i.float)
    if i == count:
      expected.appendMessage(rejectRequestMsg(i.uint32, 7, size.uint32))
    else:
      expected.appendMessage(pieceMsg(i.uint32, 7, data))
  doAssert p.commands.trySend(keepAliveMsg())
  expected.add(encodeKeepAlive())
  await p.sendPieceBlock(99, 0, "tail")
  expected.appendMessage(pieceMsg(99, 0, "tail"))
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  let up = p.uploadStatus()
  doAssert stream.sizes == @[count * (size + 13)]
  doAssert up.sent == 0 and up.pending.len == count + 3
  let credit = if count == 1: 0 else: count * size
  doAssert p.uploadBudget.queuedBytes == credit + 2 * size + 4
  for i, b in up.pending:
    doAssert b.stage == (if i < count: "Writing" else: "Queued")
    if i < count: doAssert b.piece == i and b.requestedAt == 100.0 + i.float
  doAssert not p.cancelUpload((count - 1).uint32, 7, size.uint32)
  doAssert p.cancelUpload(count.uint32, 7, size.uint32)
  if disconnect:
    p.closeStream()
    doAssert p.uploadBudget.queuedBytes == 0
  if fail:
    stream.parked.fail(newException(AsyncIoError, "short upload burst"))
    await waitAll([writer])
    doAssert writer.hasError and p.uploadStatus().sent == 0
    doAssert p.bytesUploaded == 0 and stream.uploaded == 0
    if not disconnect:
      doAssert p.uploadBudget.queuedBytes == 2 * size + 4
      p.closeStream()
  else:
    stream.wire.add(stream.tail)
    stream.parked.complete()
    while stream.uploaded < expected.len: await cpsYield()
    doAssert not stream.mixed and stream.wire == expected
    doAssert stream.sizes == @[count * (size + 13), 17, size + 13, 4, 17]
    doAssert p.bytesUploaded == (count + 1) * size + 4
    let complete = p.uploadStatus()
    doAssert complete.sent == count + 2 and complete.pending.len == 0
    doAssert complete.recent[0].piece == 99 and complete.recent[1].piece == count + 1
    for i in 0 ..< count:
      doAssert complete.recent[i + 2].piece == count - 1 - i
    p.closeStream()
    await waitAll([writer])
    doAssert not writer.hasError
  doAssert p.uploadBudget.queuedBytes == 0 and not p.hasPendingUpload
  echo "PASS: ", transport, " upload burst size=", size, " failure=", fail, " disconnect=", disconnect

proc testUploadLimitChange(): CpsVoidFuture {.cps.} =
  let shared = newBandwidthLimiter(percent = 100)
  let p = testPeer(newTransferLimiter(shared))
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.uploadBudget = newUploadBudget()
  p.torrentWireUploaded = addr stream.uploaded
  p.peerSupportsFastExt = false
  var expected = ""
  for i in 0 ..< MaxUploadFrames + 4:
    let data = repeat(char(65 + i), BlockSize)
    if i != MaxUploadFrames: expected.appendMessage(pieceMsg(i.uint32, 0, data))
    await p.sendPieceBlock(i.uint32, 0, data)
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  shared.updateLimits(uploadBps = 1)
  await shared.consume(MinBurstBytes, Upload)
  stream.wire.add(stream.tail)
  stream.parked.complete()
  while shared.tokens(Upload) > -BlockSize.float: await cpsYield()
  # A cap enabled mid-write applies to the very next block. Only one
  # ticket can be waiting and its block remains cancellable.
  doAssert stream.sizes == @[MaxUploadFrames * (BlockSize + 13)]
  doAssert p.uploadBudget.queuedBytes == 4 * BlockSize
  doAssert p.cancelUpload(MaxUploadFrames, 0, BlockSize)
  shared.updateLimits(uploadBps = -1)
  while stream.uploaded < expected.len: await cpsYield()
  doAssert stream.wire == expected and not stream.mixed
  doAssert p.uploadStatus().sent == MaxUploadFrames + 3
  doAssert p.uploadBudget.queuedBytes == 0 and not p.hasPendingUpload
  p.closeStream()
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: switching limits between upload batches preserves order, credit and cancellation"

proc testKeepAlive(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  doAssert keepAliveMsg().wireSize() == 4 and encodeMessage(keepAliveMsg()) == encodeKeepAlive()
  doAssert p.commands.trySend(haveMsg(42))
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  let heartbeat = p.keepAliveLoop(5)
  while p.commands.len == 0 and not stream.mixed: await cpsSleep(1)
  doAssert not stream.mixed and stream.wire.len == 2
  doAssert p.commands.trySend(unchokeMsg())
  stream.wire.add(stream.tail)
  stream.parked.complete()
  let expected = encodeMessage(haveMsg(42)) & encodeKeepAlive() & encodeMessage(unchokeMsg())
  while stream.uploaded < expected.len: await cpsSleep(1)
  doAssert stream.wire.startsWith(expected) and not stream.mixed
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer, heartbeat])
  doAssert not writer.hasError and not heartbeat.hasError
  echo "PASS: keep-alives wait behind partial writes and use exactly four zero bytes"

proc testIdleDisconnect(): CpsVoidFuture {.cps.} =
  # EOF can win the race with a receiver parked on an empty command
  # channel and the heartbeat still 90 seconds away. Neither wait may
  # retain its own session after the outer CPS futures are cancelled.
  let p = testPeer(nil)
  let loops = raceCancel(p.readLoop(), p.writeLoop(), p.keepAliveLoop())
  while p.stopHeartbeat == nil: await cpsYield()
  let stop = p.stopHeartbeat
  doAssert not stop.finished and p.commands.isEmpty
  BufferStream(p.stream).signalEof()
  await waitAll(loops)
  p.closeStream()
  p.closeStream()
  doAssert stop.finished and p.stopHeartbeat == nil
  doAssert p.commands.isClosed and p.commands.isEmpty
  doAssert not p.events.isClosed
  let queued = testPeer(nil)
  doAssert queued.commands.trySend(haveMsg(1))
  queued.closeStream()
  doAssert queued.commands.isClosed and queued.commands.isEmpty
  await queued.keepAliveLoop()
  doAssert queued.stopHeartbeat == nil
  echo "PASS: idle disconnect releases writer and heartbeat without closing the shared inbox"

proc testIdleWriter(rate: int): CpsVoidFuture {.cps.} =
  let lane = newTransferLimiter(newBandwidthLimiter(uploadBps = rate, percent = 100))
  let p = testPeer(lane)
  let stream = SlowStream(writeProc: stall, parked: completedVoidFuture())
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  let writer = p.writeLoop()
  await cpsYield()
  var expected = ""
  for burst in 0 ..< 8:
    for i in 0 ..< 8:
      let index = uint32(burst * 8 + i)
      expected.add(encodeMessage(haveMsg(index)))
      var msg = haveMsg(index)
      msg.startsHaveBatch = i == 0
      doAssert p.commands.trySend(msg)
    while stream.uploaded < expected.len: await cpsYield()
    doAssert stream.wire == expected and stream.sizes.len == burst + 1
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: idle writer preserves eight HAVE frames per write at ", rate, " B/s"

proc testControlWindow(shared, local, percent, perWrite: int): CpsVoidFuture {.cps.} =
  let root = newBandwidthLimiter(uploadBps = shared, percent = percent)
  let lane = newTransferLimiter(root, uploadBps = local)
  let p = testPeer(lane)
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  const count = 128
  var expected = ""
  for i in 0 ..< count:
    let m = requestMsg(i.uint32, 0, BlockSize)
    expected.add(encodeMessage(m))
    doAssert p.commands.trySend(m)
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  # At the first write no later reservation can have refilled either bucket.
  for budget in [root, lane]:
    let bucket = budget.buckets[Upload]
    if bucket.rate > 0:
      doAssert bucket.capacity - bucket.tokens == stream.sizes[0].float
  stream.wire.add(stream.tail)
  stream.parked.complete()
  while stream.uploaded < expected.len: await cpsYield()
  doAssert stream.wire == expected and not stream.mixed and stream.uploaded == expected.len
  echo "Control writes: ", count, " requests at ", lane.effectiveRate(Upload).int,
    " B/s in ", stream.sizes.len, " writes"
  doAssert stream.sizes.len == (count + perWrite - 1) div perWrite
  for i, size in stream.sizes:
    doAssert size == min(perWrite, count - i * perWrite) * 17
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError

proc testControlBatch(rate: int): CpsVoidFuture {.cps.} =
  let limited = rate > 0
  let lim = newBandwidthLimiter(uploadBps = rate, percent = 100)
  let p = testPeer(newTransferLimiter(lim))
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  var expected = ""
  var lengths: seq[int]
  for i in 0 ..< MaxControlFrames + 1:
    let m = requestMsg(i.uint32, 0, BlockSize.uint32)
    expected.add(encodeMessage(m))
    lengths.add(m.wireSize)
    doAssert p.commands.trySend(m)
  for m in [keepAliveMsg(), extendedMsg(55, "ext"), haveMsg(33), interestedMsg()]:
    expected.add(encodeMessage(m))
    lengths.add(m.wireSize)
    doAssert p.commands.trySend(m)
  await p.sendPieceBlock(0, 0, "data")
  let piece = pieceMsg(0, 0, "data")
  let cancel = cancelMsg(2, 0, 4096)
  doAssert p.commands.trySend(cancel)
  # The earlier request for piece 2 must still precede its cancel.
  # Only the unrelated upload of piece 0 may yield under a cap.
  for m in (if limited: [cancel, piece] else: [piece, cancel]):
    expected.add(encodeMessage(m))
    lengths.add(m.wireSize)
  for m in [bitfieldMsg(@[0x80'u8]), chokeMsg(), haveMsg(99)]:
    expected.add(encodeMessage(m))
    lengths.add(m.wireSize)
    doAssert p.commands.trySend(m)
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  doAssert stream.uploaded == 0 and p.bytesUploaded == 0 and p.hasPendingUpload
  stream.wire.add(stream.tail)
  stream.parked.complete()
  while stream.uploaded < expected.len: await cpsYield()
  doAssert not stream.mixed and stream.wire == expected
  doAssert stream.uploaded == expected.len and p.bytesUploaded == 4 and not p.hasPendingUpload
  if rate == 1:
    doAssert stream.sizes == lengths
  else:
    doAssert stream.sizes == @[17 * MaxControlFrames, 17 + 4, 9, 9 + 5, 17, 17, 6, 5 + 9]
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: ordered control bursts with payload and extension boundaries, B/s=", rate

proc testControlWriteFailure(count: int): CpsVoidFuture {.cps.} =
  let p = testPeer(newTransferLimiter(newBandwidthLimiter()))
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  for i in 0 ..< count:
    doAssert p.commands.trySend(haveMsg(i.uint32))
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  doAssert p.commands.trySend(unchokeMsg())
  stream.parked.fail(newException(AsyncIoError, "partial control write"))
  await waitAll([writer])
  doAssert writer.hasError and writer.getError.msg == "partial control write"
  doAssert stream.sizes == @[9 * count] and stream.uploaded == 0
  doAssert p.commands.len == 1 and p.bytesUploaded == 0 and not p.hasPendingUpload
  p.closeStream()
  echo "PASS: failed control write stops the writer without claiming bytes, frames=", count

proc testCancelBehindBatch(lim: BandwidthLimiter): CpsVoidFuture {.cps.} =
  let p = testPeer(lim)
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  p.peerSupportsFastExt = true
  doAssert p.commands.trySend(unchokeMsg())
  doAssert p.commands.trySend(haveMsg(8))
  await p.sendPieceBlock(8, 0, "data")
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  # The writer already looked at the next PIECE. A cancel while the
  # controls are blocked must still replace that PIECE with one reject.
  doAssert p.commands.len == 0 and p.hasPendingUpload
  p.cancelUpload(8, 0, 4)
  stream.wire.add(stream.tail)
  stream.parked.complete()
  let expected = encodeMessage(unchokeMsg()) & encodeMessage(haveMsg(8)) &
    encodeMessage(rejectRequestMsg(8, 0, 4))
  while stream.uploaded < expected.len: await cpsYield()
  doAssert stream.wire == expected and not stream.mixed and stream.sizes == @[14, 17]
  doAssert p.bytesUploaded == 0 and not p.hasPendingUpload
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: cancellation during a blocked control batch preserves the fast reject"

proc testDuplexPacing(shared: bool): CpsVoidFuture {.cps.} =
  # A one-byte clock lets the test return exactly one frame's allowance
  # without relying on the machine's network speed or sleep granularity.
  let root = newBandwidthLimiter(uploadBps = (if shared: 1 else: 0), percent = 100)
  let lane = newTransferLimiter(root, uploadBps = (if shared: 0 else: 1))
  let budget = if shared: root else: lane
  await lane.consume(MinBurstBytes, Upload)
  let p = testPeer(lane)
  p.uploadBudget = UploadBudget()
  let stream = SlowStream(writeProc: stall, parked: completedVoidFuture())
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  let data = repeat('u', BlockSize)
  let first = encodeMessage(pieceMsg(0, 0, data))
  await p.sendPieceBlock(0, 0, data)
  let writer = p.writeLoop()
  while budget.tokens(Upload) > -BlockSize.float: await cpsYield()
  for index in 1 ..< MaxQueuedUploads:
    await p.sendPieceBlock(index.uint32, 0, data)
  let request = requestMsg(1234, 0, BlockSize)
  let cancel = cancelMsg(1234, 0, BlockSize)
  let have = haveMsg(987)
  let controls = encodeMessage(have) & encodeMessage(request) & encodeMessage(cancel)
  doAssert p.commands.trySend(have)
  doAssert p.commands.trySend(request)
  doAssert p.commands.trySend(cancel)
  budget.refund(first.len, Upload)
  while stream.uploaded == 0 or budget.tokens(Upload) >= 0: await cpsYield()
  doAssert stream.wire == first
  let nextDebit = -budget.tokens(Upload)
  doAssert nextDebit > controls.len.float - 1 and nextDebit <= controls.len.float,
    "Expected a queued request and cancel, next debit was " & $nextDebit
  budget.refund(controls.len, Upload)
  while budget.tokens(Upload) > -BlockSize.float: await cpsYield()
  doAssert stream.wire == first & controls
  doAssert stream.uploaded == first.len + controls.len
  doAssert p.bytesUploaded == BlockSize
  doAssert p.uploadBudget.queued.load(moRelaxed) == (MaxQueuedUploads - 1) * BlockSize
  var other: CpsVoidFuture
  if shared:
    other = newTransferLimiter(root).consume(1024, Upload)
    doAssert not other.finished
  p.closeStream()
  await waitAll([writer])
  doAssert not writer.hasError and not p.hasPendingUpload
  doAssert p.uploadBudget.queued.load(moRelaxed) == 0
  if shared:
    # Closing the writer frees its own reservations, not another torrent's.
    doAssert not other.finished and budget.tokens(Upload) < -1023
    budget.refund(1024, Upload)
    await other
  doAssert budget.tokens(Upload) >= 0 and budget.tokens(Upload) < 1
  echo "PASS: paid request and cancel pass a full upload backlog after one frame, shared=", shared

proc testDuplexOrdering(): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(uploadBps = 1, percent = 100)
  let p = testPeer(lim)
  p.peerSupportsFastExt = true
  p.uploadBudget = UploadBudget()
  let stream = SlowStream(writeProc: stall)
  p.stream = stream
  p.torrentWireUploaded = addr stream.uploaded
  await p.sendPieceBlock(0, 0, "a")
  await p.sendPieceBlock(1, 0, "bb")
  var expected = ""
  for i in 0 ..< MaxControlFrames:
    let request = requestMsg(i.uint32, 0, BlockSize)
    doAssert p.commands.trySend(request)
    expected.add(encodeMessage(request))
  await p.sendPieceBlock(2, 0, "ccc")
  let cancel = cancelMsg(1, 0, BlockSize)
  let afterChoke = requestMsg(100, 0, BlockSize)
  let bits = bitfieldMsg(@[0x80'u8])
  let afterBits = requestMsg(101, 0, BlockSize)
  for item in [cancel, chokeMsg(), afterChoke]:
    doAssert p.commands.trySend(item)
  await p.sendPieceBlock(3, 0, "dddd")
  doAssert p.commands.trySend(bits)
  doAssert p.commands.trySend(afterBits)
  let writer = p.writeLoop()
  while stream.parked == nil: await cpsYield()
  doAssert stream.sizes == @[17 * MaxControlFrames]
  doAssert p.commands.len == 7 and p.uploadBudget.queued.load(moRelaxed) == 10
  # A CANCEL received while the control burst is in flight still owns
  # the deferred slot. It must turn into exactly one BEP 6 reject.
  p.cancelUpload(1, 0, 2)
  stream.wire.add(stream.tail)
  stream.parked.complete()
  for item in [pieceMsg(0, 0, "a"), cancel, rejectRequestMsg(1, 0, 2),
               pieceMsg(2, 0, "ccc"), chokeMsg(), afterChoke,
               pieceMsg(3, 0, "dddd"), bits, afterBits]:
    expected.add(encodeMessage(item))
  while stream.uploaded < expected.len: await cpsYield()
  doAssert stream.wire == expected and not stream.mixed
  doAssert stream.uploaded == expected.len and p.bytesUploaded == 8
  doAssert p.uploadBudget.queued.load(moRelaxed) == 0 and not p.hasPendingUpload
  let charged = MinBurstBytes.float - lim.tokens(Upload)
  doAssert charged > expected.len.float - 1 and charged <= expected.len.float
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: capped bursts yield to uploads, honor barriers and preserve canceled upload slots"

proc runPacing(): CpsVoidFuture {.cps.} =
  await cpsYield()
  await testFifo()
  await testRateChanges()
  await testRepeatingPeers()
  await testStoppedHandshake(false)
  await testStoppedHandshake(true)
  await testSentHandshake()
  await testIdlePeers()
  if testRecordBoundary:
    await testFrameEof()
    await testBufferedFrameOwnership()
  await testStreamProgress()
  await testInterruptedFrame()
  await testReadDeadline()
  await testFrameBudget()
  await testLargeFrame()
  await testPeerEventPressure()
  await testWritingPayload()
  await testUnsentPayload()
  await testUploadBurst(BlockSize, false, false)
  await testUploadBurst(BlockSize, false, false, ptUtp)
  await testUploadBurst(BlockSize, false, false, ptWebRtc)
  await testUploadBurst(MaxBlockSize, false, false)
  await testUploadBurst(BlockSize, true, false)
  await testUploadBurst(BlockSize, true, true)
  await testUploadLimitChange()
  await testKeepAlive()
  await testIdleDisconnect()
  await testIdleWriter(0)
  await testIdleWriter(16 * 1024 * 1024)
  await testControlWindow(16 * 1024 * 1024, 0, 100, 32)
  await testControlWindow(13600, 64000, 50, 4)
  await testControlWindow(64000, 6700, 100, 3)
  await testControlWindow(0, 1024, 100, 1)
  await testControlBatch(0)
  await testControlBatch(1)
  await testControlBatch(128 * 1024)
  await testControlWriteFailure(1)
  await testControlWriteFailure(MaxControlFrames)
  await testCancelBehindBatch(nil)
  await testCancelBehindBatch(newTransferLimiter(newBandwidthLimiter(uploadBps = 8192)))
  await testDuplexPacing(true)
  await testDuplexPacing(false)
  await testDuplexOrdering()

when defined(testPacingMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
try:
  let checks = withTimeout(runPacing(), 5000)
  runCps(checks)
  checks.read()
finally:
  when defined(testPacingMt): shutdownMtRuntime(loop)
