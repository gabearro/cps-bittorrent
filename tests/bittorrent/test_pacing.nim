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
  await p.sendPieceBlock(0, 0, "data")
  let msg = p.commands.tryRecv().unsafeGet()
  let writing = p.sendMessage(msg)
  while stream.parked == nil: await cpsYield()
  # The writer has taken the frame out of the queue, but the transport
  # still owns it. A limit reduction must not truncate this upload.
  doAssert p.queuedUploadBlocks.len == 0 and p.hasPendingUpload
  stream.parked.complete()
  await writing
  doAssert not p.hasPendingUpload and p.bytesUploaded == 4
  p.closeStream()
  echo "PASS: partial payload writes keep the current connection busy"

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

proc testControlBatch(limited: bool): CpsVoidFuture {.cps.} =
  let lim = newBandwidthLimiter(uploadBps = (if limited: 128 * 1024 else: 0))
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
  expected.add(encodeMessage(piece))
  lengths.add(piece.wireSize)
  for m in [cancelMsg(2, 0, 4096), bitfieldMsg(@[0x80'u8]), chokeMsg(), haveMsg(99)]:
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
  if limited:
    doAssert stream.sizes == lengths
  else:
    doAssert stream.sizes == @[17 * MaxControlFrames, 17 + 4, 9, 9 + 5, 17, 17, 6, 5 + 9]
  p.closeStream()
  discard p.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError
  echo "PASS: ordered control bursts with payload and extension boundaries, paced=", limited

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

proc testCancelBehindBatch(): CpsVoidFuture {.cps.} =
  let p = testPeer(nil)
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

proc runPacing(): CpsVoidFuture {.cps.} =
  await cpsYield()
  await testFifo()
  await testRateChanges()
  await testRepeatingPeers()
  await testIdlePeers()
  if testRecordBoundary:
    await testFrameEof()
  await testInterruptedFrame()
  await testReadDeadline()
  await testLargeFrame()
  await testPeerEventPressure()
  await testWritingPayload()
  await testKeepAlive()
  await testControlBatch(false)
  await testControlBatch(true)
  await testControlWriteFailure(1)
  await testControlWriteFailure(MaxControlFrames)
  await testCancelBehindBatch()

when defined(testPacingMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
try:
  let checks = withTimeout(runPacing(), 5000)
  runCps(checks)
  checks.read()
finally:
  when defined(testPacingMt): shutdownMtRuntime(loop)
