## Synthetic peer requests and temporary payloads only. Run with -d:testDiskMt
## to force independent pool jobs and deterministic saturation.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/[tempfiles, options]

proc payload(pi, length: int): string =
  repeat(char(ord('a') + pi mod 26), length)

proc fixture(dir: string, count = 4, length = BlockSize, queue = 4): TorrentClient =
  var info = TorrentInfo(name: "demo", totalLength: length * count, pieceLength: length,
    files: @[FileEntry(path: "payload", length: length * count)])
  for i in 0 ..< count:
    for b in sha1mod.sha1(payload(i, length)): info.pieces.add(char(b))
  var cfg = defaultConfig()
  cfg.enableDiskPipeline = true
  cfg.enableOptimisticVerification = true
  cfg.diskQueueBytes = length * queue
  cfg.diskHashWorkers = 2
  cfg.downloadDir = dir
  result = newTorrentClient(TorrentMetainfo(info: info), cfg)
  result.storageMgr = newStorageManager(info, dir)
  result.storageMgr.openFiles()
  result.initialCheckComplete = true
  result.trackerCompleted = newCpsVoidFuture()
  result.state = csDownloading

proc source(tc: TorrentClient, port: uint16 = 5001): PeerConn =
  result = newPeerConn("127.0.0.1", port, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  result.state = psActive
  result.peerSupportsFastExt = true
  result.amChoking = false
  tc.setPeer(result.cachedAddr, result)

proc closeFixture(tc: TorrentClient) =
  doAssert tc.diskStats.queueBytes == 0 and tc.diskStats.queueDepth == 0
  doAssert tc.diskStats.readQueueDepth == 0 and tc.diskStats.hashing == 0
  doAssert tc.disk.ordinaryBytes == 0 and tc.disk.abandonedCandidates == 0
  tc.stop()
  tc.releaseTransfers()

proc queuePiece(tc: TorrentClient, pi: int, bad = false, optimistic = false) =
  let pm = tc.pieceMgr
  for b in pm.pieces[pi].blocks:
    discard pm.receiveBlock(pi, b.offset, payload(if bad: pi + 1 else: pi, b.length))
  doAssert pm.pieces[pi].state == psComplete
  if optimistic: pm.markOptimistic(pi)
  tc.disk.noteSource(pi, "127.0.0.1:5001")
  discard tc.queueDiskPiece(pi, "127.0.0.2:5002")

proc expectUnavailable(tc: TorrentClient, offset: int64, size: int,
                       retryable: bool = false): CpsVoidFuture {.cps.} =
  var failed = false
  try:
    discard await tc.readPlayback(0, offset, size)
  except StorageError as problem:
    doAssert (problem of PlaybackPendingError) == retryable
    if retryable: doAssert problem.msg == "Playback data has not been verified"
    failed = true
  doAssert failed

proc testPlaybackAdmission(dir: string, queued: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 2)
  let queue = tc.disk
  if not queued: tc.disk = nil
  tc.storageMgr.writePiece(0, payload(0, BlockSize))
  tc.restoreVerifiedPieces(@[true, false])
  await tc.expectUnavailable(BlockSize - 1, 2, retryable = true)
  await tc.expectUnavailable(0, 0)
  await tc.expectUnavailable(-1, 1)
  await tc.expectUnavailable(1, 65537)
  await lock(tc.mtx)
  let cancelled = tc.readPlayback(0, 0, 1024)
  cancelled.cancel()
  unlock(tc.mtx)
  let data = await tc.readPlayback(0, BlockSize - 31, 31)
  doAssert cancelled.isCancelled and data == payload(0, 31)
  await tc.drainDisk()
  doAssert not tc.mtx.isLocked and tc.diskStats.readQueueDepth == 0
  var readBytes = 0'i64
  for bucket in queue.rates: readBytes += bucket.read
  doAssert readBytes == (if queued: 31 else: 0)
  tc.disk = queue
  tc.closeFixture()
  return true

proc testBatch(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 2, length = 8 * BlockSize)
  let peer = tc.source()
  let pm = tc.pieceMgr
  await tc.expectUnavailable(0, 1, retryable = true)
  await lock(tc.mtx)
  tc.queuePiece(1, optimistic = true)
  tc.queuePiece(0)
  # Hold publication while two overlapping hash results are ready to write.
  tc.disk.issueHashes()
  doAssert tc.diskStats.hashing == 2 and tc.diskStats.queueDepth == 2
  await waitAll([tc.disk.jobs[0].hash, tc.disk.jobs[1].hash])
  await tc.diskTurn()
  doAssert tc.disk.batch.len == 2 and tc.disk.batch[0].payload.index == 0
  doAssert tc.diskStats.writeBatches == 1
  doAssert pm.verifiedCount == 0 and not tc.wantedComplete
  doAssert pm.pieces[0].state == psComplete and pm.pieces[1].state == psOptimistic
  doAssert peer.commands.len == 0 and tc.events.len == 0
  doAssert not hasPiece(pm.generateBitfield(), 0) and not tc.trackerCompleted.finished
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.state == csSeeding and pm.verifiedCount == 2 and pm.optimisticVerified == 1
  doAssert pm.optimisticCount == 0 and tc.trackerCompleted.finished
  doAssert peer.commands.tryRecv().get().id == msgHave
  doAssert peer.commands.tryRecv().get().id == msgHave
  let size = 8 * BlockSize
  doAssert readFile(dir / "payload") == payload(0, size) & payload(1, size)
  let records = tc.recentVerifications()
  doAssert records.len == 2 and records[0].pieceIndex == 1 and records[0].optimistic
  doAssert records[0].valid and records[0].contributors == @["127.0.0.1:5001", "127.0.0.2:5002"]
  doAssert records[0].hashMs >= 0 and records[0].writeMs >= 0 and records[0].waitMs >= 0
  doAssert tc.diskStats.hashBytesPerSec > 0 and tc.diskStats.writeBytesPerSec > 0

  let range = await tc.readPlayback(0, size - 5, 15)
  doAssert range == payload(0, 5) & payload(1, 10)
  await tc.expectUnavailable(size * 2 - 5, 10)
  await tc.expectUnavailable(-1, 1)
  await tc.expectUnavailable(0, 65537)
  await lock(tc.mtx)
  for i in 0 ..< 4:
    await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: peer.cachedAddr,
      reqIndex: 0, reqBegin: (i * BlockSize).uint32, reqLength: BlockSize))
  await tc.handlePeerEvent(PeerEvent(kind: pekCancel, peerAddr: peer.cachedAddr,
    reqIndex: 0, reqBegin: BlockSize, reqLength: BlockSize))
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.diskStats.cacheHits == 2 and tc.diskStats.cacheMisses == 1
  doAssert tc.diskStats.readBytesPerSec > 0
  doAssert peer.commands.tryRecv().get().id == msgRejectRequest
  for blockIndex in [0, 2, 3]:
    let msg = peer.commands.tryRecv().get()
    doAssert msg.id == msgPiece and msg.blockBegin == (blockIndex * BlockSize).uint32
    doAssert msg.blockData == payload(0, BlockSize)
  doAssert peer.commands.len == 0 and pm.uploaded == 0
  writeFile(dir / "payload", repeat('x', size * 2))
  await tc.recheckAllPieces()
  doAssert pm.verifiedCount == 0 and tc.disk.cache[0].data.len == 0
  await tc.expectUnavailable(0, 1, retryable = true)
  tc.closeFixture()
  return true

proc testUploadTurns(dir: string): CpsFuture[bool] {.cps.} =
  const
    Size = 1024
    Span = Size * MaxQueuedUploads
  let tc = fixture(dir, count = 3, length = Span)
  for piece in 0 ..< 3: tc.storageMgr.writePiece(piece, payload(piece, Span))
  tc.restoreVerifiedPieces(@[true, true, true])
  tc.state = csSeeding
  let a = tc.source()
  let b = tc.source(5002)
  let c = tc.source(5003)
  let q = tc.disk
  # The worker waits on the mutex. Drive the first disk turns explicitly
  # so ordering and cancellation can be checked without sleeps.
  await lock(tc.mtx)
  for i in 0 ..< MaxQueuedUploads:
    tc.queueDiskRead(a, 0, i * Size, Size)
  tc.queueDiskRead(a, 0, 0, Size)
  doAssert a.commands.tryRecv().get().id == msgRejectRequest
  for i in 0 ..< MaxQueuedUploads:
    tc.queueDiskRead(b, 1, i * Size, Size)
  doAssert q.uploads.len == DiskReadPressure
  tc.issueReads()
  doAssert q.reading != nil and q.uploads.peekFirst().peer == a
  # Only the submitted read needs a tombstone. Replace a middle read in
  # another peer's full FIFO immediately, before the first read returns.
  doAssert tc.cancelQueuedRead(a, 0, 0, Size)
  doAssert tc.cancelQueuedRead(b, 1, 3 * Size, Size)
  doAssert q.uploads.len == DiskReadPressure - 1 and q.uploads.peekFirst().cancelled
  doAssert a.commands.tryRecv().get().id == msgRejectRequest
  doAssert b.commands.tryRecv().get().id == msgRejectRequest
  tc.queueDiskRead(b, 1, 3 * Size, Size)
  # Allowed-fast traffic cannot use the extra grant capacity. Every
  # regular recipient can submit its advertised window, even in one burst.
  c.amChoking = true
  doAssert not q.canQueueDiskRead(c)
  var newcomers: seq[PeerConn]
  for i in 2 ..< MaxUploadSlots:
    let p = tc.source(uint16(5100 + i))
    p.peerSupportsFastExt = false
    for j in 0 ..< MaxQueuedUploads: tc.queueDiskRead(p, 2, j * Size, Size)
    doAssert p.commands.len == 0 and not p.amChoking
    newcomers.add(p)
  doAssert q.uploads.len == MaxDiskReads and tc.uploadBudget.queuedBytes == 0
  let legacy = tc.source(5200)
  legacy.peerSupportsFastExt = false
  doAssert not q.canQueueDiskRead(legacy)
  tc.queueDiskRead(legacy, 2, 0, Size)
  doAssert legacy.amChoking and legacy.uploadRetrySize == Size
  doAssert legacy.commands.tryRecv().get().id == msgChoke
  for p in newcomers: tc.delPeer(p.cachedAddr)
  c.amChoking = false
  tc.queueDiskRead(c, 2, 0, Size)
  doAssert q.uploads.len == DiskReadPressure + 1 and q.uploads.peers.len == 3
  await tc.finishRead()
  doAssert a.commands.len == 0 and q.uploads.peekFirst().offset == Size
  for step in 0 .. 2 * DiskReadBurst:
    if c.commands.len != 0: break
    tc.issueReads()
    if q.reading != nil: await tc.finishRead()
  doAssert c.commands.len == 1
  doAssert a.commands.len in 1 .. DiskReadBurst and b.commands.len in 1 .. DiskReadBurst
  doAssert c.commands.tryRecv().get().blockData == payload(2, Size)
  unlock(tc.mtx)
  await tc.drainDisk()
  for i in 1 ..< MaxQueuedUploads:
    doAssert a.commands.tryRecv().get().blockBegin == uint32(i * Size)
  for i in 0 ..< MaxQueuedUploads:
    if i != 3: doAssert b.commands.tryRecv().get().blockBegin == uint32(i * Size)
  doAssert b.commands.tryRecv().get().blockBegin == 3 * Size
  doAssert a.commands.len == 0 and b.commands.len == 0 and c.commands.len == 0
  doAssert q.uploads.peers.len == 0 and q.uploads.turns.head == nil
  doAssert q.canQueueDiskRead(legacy)
  doAssert tc.diskStats.cacheHits > MaxQueuedUploads
  # Reusing an endpoint while a read is submitted keeps only its tombstone.
  await lock(tc.mtx)
  q.clearReadCache()
  tc.queueDiskRead(c, 2, 0, Size)
  tc.queueDiskRead(c, 2, Size, Size)
  tc.issueReads()
  doAssert q.reading != nil
  let replacement = tc.source(5003)
  doAssert q.uploads.len == 1 and not q.hasUploadRead(c)
  doAssert tc.peerUploadSnapshot(replacement).pending.len == 0
  tc.queueDiskRead(replacement, 1, 0, Size)
  let replacementPending = tc.peerUploadSnapshot(replacement).pending
  doAssert replacementPending.len == 1 and replacementPending[0].piece == 1
  doAssert replacementPending[0].stage == "Reading"
  await tc.finishRead()
  doAssert c.commands.len == 0 and q.uploads.peekFirst().peer == replacement
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert replacement.commands.tryRecv().get().blockData == payload(1, Size)
  tc.closeFixture()
  return true

proc testReadOverlap(dir: string): CpsFuture[bool] {.cps.} =
  const size = 4 * BlockSize
  let tc = fixture(dir, count = 2, length = size)
  let q = tc.disk
  for i in 0 .. 1: tc.storageMgr.writePiece(i, payload(i, size))
  tc.restoreVerifiedPieces(@[true, true])
  tc.state = csSeeding
  let p = tc.source()
  await lock(tc.mtx)
  q.cacheWindow(ReadWindow(index: 0, data: payload(0, size)))
  for i in 0 .. 3: tc.queueDiskRead(p, 0, i * BlockSize, BlockSize)
  doAssert q.worker == nil and q.uploads.len == 0 and p.commands.len == 4
  tc.queueDiskRead(p, 1, 0, BlockSize)
  tc.issueReads()
  # The network can drain four replies while only the fifth still owns
  # the submitted read. No polling, second file owner or timer is needed.
  doAssert p.commands.len == 4 and q.reading != nil and q.uploads.len == 1
  doAssert q.uploads.peekFirst().index == 1 and q.stats.cacheHits == 4
  doAssert tc.cancelQueuedRead(p, 1, 0, BlockSize)
  await tc.finishRead()
  doAssert q.reading == nil and q.uploads.len == 0
  for i in 0 .. 3:
    let msg = p.commands.tryRecv().get()
    doAssert msg.id == msgPiece and msg.blockBegin == uint32(i * BlockSize)
    doAssert msg.blockData == payload(0, BlockSize)
  doAssert p.commands.tryRecv().get().id == msgRejectRequest
  doAssert p.commands.len == 0
  unlock(tc.mtx)
  await tc.drainDisk()
  tc.closeFixture()
  return true

proc testIdleCachedUpload(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 2)
  let q = tc.disk
  let p = tc.source()
  for i in 0 .. 1: tc.storageMgr.writePiece(i, payload(i, BlockSize))
  tc.restoreVerifiedPieces(@[true, true])
  tc.state = csSeeding
  q.resources = newDiskResources(cacheBytes = 4 * BlockSize)
  q.owner = q.resources.newWindowOwner()
  await lock(tc.mtx)
  q.cacheWindow(ReadWindow(index: 0, data: payload(0, BlockSize)))
  # A replacement connection at the same endpoint owns neither the old
  # peer's inbox entry nor its upload requests.
  p.inboxBlocks = 1
  await tc.handlePeerEvent(PeerEvent(kind: pekBlock, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration + 1, blockIndex: 0, blockData: "stale"))
  await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration + 1, reqIndex: 0, reqLength: BlockSize.uint32))
  doAssert p.inboxBlocks == 1 and p.timeline.requested == 0 and p.commands.len == 0
  p.inboxBlocks = 0
  await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: p.cachedAddr,
    reqIndex: 0, reqLength: BlockSize.uint32))
  doAssert q.worker == nil and q.uploads.len == 0 and p.commands.len == 1
  doAssert q.stats.cacheHits == 1 and tc.uploadBudget.queuedBytes == BlockSize
  doAssert tc.peerUploadSnapshot(p).pending[0].stage == "Queued"
  await tc.handlePeerEvent(PeerEvent(kind: pekCancel, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration + 1, reqIndex: 0, reqLength: BlockSize.uint32))
  doAssert p.timeline.cancelled == 0
  await tc.handlePeerEvent(PeerEvent(kind: pekCancel, peerAddr: p.cachedAddr,
    reqIndex: 0, reqLength: BlockSize.uint32))
  doAssert p.timeline.cancelled == 1 and not p.cancelUpload(0, 0, BlockSize.uint32)
  doAssert p.commands.tryRecv().get().blockData == payload(0, BlockSize)
  # A later hit must never jump ahead of a miss, even for the same peer.
  tc.queueDiskRead(p, 1, 0, BlockSize)
  tc.queueDiskRead(p, 0, 0, BlockSize)
  doAssert q.worker != nil and q.uploads.len == 2 and p.commands.len == 0
  doAssert q.resources.diskResourceStats().cacheMisses == 0 and q.coldReads == 0
  unlock(tc.mtx)
  await tc.drainDisk()
  for i in [1, 0]:
    let msg = p.commands.tryRecv().get()
    doAssert msg.id == msgPiece and msg.blockData == payload(i, BlockSize)
  let stats = q.resources.diskResourceStats()
  doAssert stats.cacheMisses == 1 and stats.cacheHits == 2
  doAssert q.stats.cacheMisses == 1 and q.stats.cacheHits == 2
  doAssert tc.pieceMgr.uploaded == 0
  tc.closeFixture()
  return true

proc testReadRetirement(dir: string): CpsFuture[bool] {.cps.} =
  const length = 4 * BlockSize
  let tc = fixture(dir, count = 2, length = length)
  let q = tc.disk
  let p = tc.source()
  tc.restoreVerifiedPieces(@[true, true])
  tc.state = csSeeding
  await lock(tc.mtx)
  for useCache in [true, false]:
    q.resources = newDiskResources(cacheBytes = if useCache: 4 * length else: 0)
    q.owner = q.resources.newWindowOwner()
    let content = payload(0, BlockSize) & payload(1, BlockSize) & payload(2, BlockSize) & payload(3, BlockSize)
    let reply = DiskRead(data: if useCache: content else: content.substr(0, BlockSize - 1))
    tc.queueDiskRead(p, 0, 0, BlockSize)
    q.reading = completedFuture(reply)
    tc.retireRead()
    doAssert q.reading == nil and reply.data.len == 0
    doAssert q.uploads.len == 0 and p.commands.len == 1
    let received = p.commands.tryRecv().get()
    doAssert received.id == msgPiece and received.blockData == payload(0, BlockSize)
    if useCache:
      for i in 1..3:
        tc.queueDiskRead(p, 0, i * BlockSize, BlockSize)
      tc.issueReads()
      doAssert q.reading == nil and q.uploads.len == 0
      q.clearReadCache()
      for i in 1..3:
        let cached = p.commands.tryRecv().get()
        doAssert cached.id == msgPiece and cached.blockData == payload(i, BlockSize)
    doAssert q.resources.diskResourceStats().cacheBytes == 0
  unlock(tc.mtx)
  await tc.drainDisk()
  tc.closeFixture()
  return true

proc testUncachedRun(dir: string): CpsFuture[bool] {.cps.} =
  const size = 8 * BlockSize
  let tc = fixture(dir, count = 1, length = size)
  let q = tc.disk
  q.resources = newDiskResources(cacheBytes = 0)
  q.owner = q.resources.newWindowOwner()
  var content = ""
  for i in 0 .. 7: content.add(payload(i, BlockSize))
  tc.storageMgr.writePiece(0, content)
  tc.restoreVerifiedPieces(@[true])
  tc.state = csSeeding
  let p = tc.source()
  await lock(tc.mtx)
  for i in [0, 1, 2, 4, 5, 6, 7]: tc.queueDiskRead(p, 0, i * BlockSize, BlockSize)
  doAssert q.readExtent(q.uploads.peekFirst(), 2 * BlockSize - 1) == BlockSize
  doAssert q.readExtent(q.uploads.peekFirst(), MaxQueuedUploadBytes) == 3 * BlockSize
  tc.issueReads()
  await tc.finishRead()
  doAssert p.commands.len == 3 and q.uploads.len == 4
  doAssert q.readExtent(q.uploads.peekFirst(), MaxQueuedUploadBytes) == 4 * BlockSize
  tc.issueReads()
  doAssert tc.cancelQueuedRead(p, 0, 5 * BlockSize, BlockSize)
  await tc.finishRead()
  doAssert q.uploads.len == 2 and q.uploads.peekFirst().offset == 6 * BlockSize
  unlock(tc.mtx)
  await tc.drainDisk()
  for i in [0, 1, 2, 5, 4, 6, 7]:
    let msg = p.commands.tryRecv().get()
    if i == 5:
      doAssert msg.id == msgRejectRequest and msg.reqBegin == 5 * BlockSize
    else:
      doAssert msg.id == msgPiece and msg.blockBegin == uint32(i * BlockSize)
      doAssert msg.blockData == payload(i, BlockSize)
  doAssert p.commands.len == 0 and q.stats.cacheMisses == 3
  doAssert q.resources.diskResourceStats().cacheBytes == 0
  tc.closeFixture()
  return true

proc testUploadBackpressure(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 1)
  tc.storageMgr.writePiece(0, payload(0, BlockSize))
  tc.restoreVerifiedPieces(@[true])
  tc.state = csSeeding
  let data = repeat('x', MaxBlockSize)
  var writers: seq[PeerConn]
  for i in 0 ..< MaxQueuedUploadBytes div (MaxQueuedUploads * MaxBlockSize):
    let p = tc.source(uint16(5300 + i))
    for j in 0 ..< MaxQueuedUploads:
      await p.sendPieceBlock(0, j.uint32, data)
    writers.add(p)
  doAssert tc.uploadBudget.queuedBytes == MaxQueuedUploadBytes
  let waiting = tc.source(5500)
  waiting.peerSupportsFastExt = false
  waiting.peerInterested = true
  let q = tc.disk
  await lock(tc.mtx)
  # A legal request behind a full writer queue must wait as metadata.
  # The same peer can cancel while parked, without any disk or wire I/O.
  for i in 0 .. 1:
    await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: waiting.cachedAddr,
      reqIndex: 0, reqBegin: uint32(i * 1024), reqLength: 1024))
  await tc.diskTurn()
  doAssert not waiting.amChoking and waiting.commands.len == 0
  doAssert q.uploads.len == 2 and q.reading == nil and not q.wake.isSet()
  let parked = tc.peerUploadSnapshot(waiting)
  doAssert parked.requested == 2 and parked.sent == 0 and parked.pending.len == 2
  doAssert parked.firstRequestAt > 0 and parked.pending[0].requestedAt == parked.firstRequestAt
  doAssert parked.pending[1].offset == 1024 and parked.pending[1].stage == "Reading"
  for i in 0 .. 1:
    await tc.handlePeerEvent(PeerEvent(kind: pekCancel, peerAddr: waiting.cachedAddr,
      reqIndex: 0, reqBegin: 0, reqLength: 1024))
  let afterCancel = tc.peerUploadSnapshot(waiting)
  doAssert afterCancel.cancelled == 1 and afterCancel.pending.len == 1
  doAssert afterCancel.pending[0].offset == 1024 and afterCancel.declined == 0
  await tc.diskTurn()
  doAssert q.uploads.len == 1 and not q.wake.isSet() and tc.diskStats.cacheMisses == 0
  writers[0].retirePeer()
  doAssert q.wake.isSet() and tc.uploadBudget.queuedBytes < MaxQueuedUploadBytes
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert waiting.commands.len == 1 and not waiting.amChoking
  let ready = tc.peerUploadSnapshot(waiting)
  doAssert ready.pending.len == 1 and ready.pending[0].stage == "Queued"
  doAssert ready.pending[0].requestedAt == parked.pending[1].requestedAt
  doAssert ready.requested == 2 and ready.cancelled == 1 and ready.sent == 0
  let reply = waiting.commands.tryRecv().get()
  doAssert reply.id == msgPiece and reply.blockBegin == 1024 and reply.blockData.len == 1024
  await lock(tc.mtx)
  # With one block of credit left, the second cache hit must stay on
  # disk's queue. It must neither overbook the budget nor be rejected.
  let filler = tc.source(5501)
  for j in 0 ..< MaxQueuedUploads - 1:
    await filler.sendPieceBlock(0, j.uint32, data)
  await filler.sendPieceBlock(0, 100, newString(MaxBlockSize - 2048))
  doAssert tc.uploadBudget.queuedBytes == MaxQueuedUploadBytes - 1024
  let follower = tc.source(5502)
  q.cacheWindow(ReadWindow(index: 0, data: payload(0, BlockSize)))
  for i in 0 .. 1: tc.queueDiskRead(follower, 0, i * 1024, 1024)
  tc.issueReads()
  doAssert tc.uploadBudget.queuedBytes == MaxQueuedUploadBytes
  doAssert follower.commands.len == 1 and q.uploads.len == 1 and q.reading == nil
  await tc.diskTurn()
  doAssert not q.wake.isSet() and q.uploads.peekFirst().offset == 1024
  filler.retirePeer()
  doAssert q.wake.isSet()
  await tc.diskTurn()
  doAssert q.uploads.len == 0 and follower.commands.len == 2
  for i in 0 .. 1:
    let m = follower.commands.tryRecv().get()
    doAssert m.id == msgPiece and m.blockBegin == uint32(i * 1024)
  # The queued reply and disk reads share one per-peer request window.
  for i in 1 ..< MaxQueuedUploads: tc.queueDiskRead(waiting, 0, i, 1)
  doAssert not q.canQueueDiskRead(waiting)
  doAssert tc.cancelQueuedRead(waiting, 0, 2, 1) and q.canQueueDiskRead(waiting)
  tc.delPeer(waiting.cachedAddr)
  waiting.retirePeer()
  unlock(tc.mtx)
  await tc.drainDisk()
  tc.closeFixture()
  doAssert tc.uploadBudget.queuedBytes == 0
  return true

proc testInvalidation(dir: string, reason: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 2)
  await lock(tc.mtx)
  # The invalidating operation acquires the mutex before publication.
  var change: CpsVoidFuture
  if reason == "skip": change = tc.setFilePriority(0, "skip")
  if reason == "recheck": change = tc.recheckAllPieces()
  tc.queuePiece(0)
  tc.queuePiece(1, optimistic = true)
  tc.disk.issueHashes()
  if reason == "stop": tc.stop()
  unlock(tc.mtx)
  if change != nil: await change
  if reason == "skip": await tc.setFilePriority(0, "normal")
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == 0 and tc.pieceMgr.optimisticCount == 0
  doAssert tc.pieceMgr.optimisticFailed == 0 and tc.pieceMgr.downloaded == 0
  doAssert readFile(dir / "payload") == newString(2 * BlockSize)
  doAssert not tc.trackerCompleted.finished and tc.storageFailure == nil
  tc.closeFixture()
  return true

proc testFailure(dir: string, offline: bool): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 1)
  let peer = tc.source()
  await lock(tc.mtx)
  if offline: tc.storageMgr.closeFiles()
  tc.queuePiece(0, bad = not offline, optimistic = true)
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == 0 and tc.pieceMgr.optimisticCount == 0
  doAssert tc.pieceMgr.optimisticFailed == 1 and tc.pieceMgr.downloaded == 0
  doAssert peer.commands.len == 0 and not tc.trackerCompleted.finished
  doAssert (tc.storageFailure != nil) == offline
  doAssert tc.state == (if offline: csStopping else: csDownloading)
  doAssert not tc.recentVerifications()[0].valid
  tc.closeFixture()
  return true

when defined(posix):
  proc testReplacedPayload(dir: string): CpsFuture[bool] {.cps.} =
    let tc = fixture(dir, count = 1)
    let peer = tc.source()
    writeFile(dir / "incoming", repeat('x', BlockSize))
    moveFile(dir / "incoming", dir / "payload")
    await lock(tc.mtx)
    tc.queuePiece(0)
    unlock(tc.mtx)
    await tc.drainDisk()
    doAssert tc.storageFailure != nil and tc.state == csStopping
    doAssert tc.pieceMgr.verifiedCount == 0 and tc.pieceMgr.downloaded == 0
    doAssert peer.commands.len == 0 and not tc.trackerCompleted.finished
    doAssert tc.events.tryRecv().get().kind == cekError
    doAssert readFile(dir / "payload") == repeat('x', BlockSize)
    tc.closeFixture()
    return true

proc testPartialAdmission(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 2, length = 3 * BlockSize, queue = 1)
  let peer = tc.source()
  await lock(tc.mtx)
  for i in 0 .. 2:
    doAssert tc.queueBlock(peer, peer.cachedAddr, 1, i * BlockSize, BlockSize)
  # Hold publication behind the same lock as the event consumer.
  tc.queuePiece(0)
  doAssert tc.storagePressure == 1 and tc.requestTarget(peer) == 0
  var evt = PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
    blockIndex: 1, blockData: payload(1, BlockSize))
  for i in 0 .. 1:
    evt.blockBegin = uint32(i * BlockSize)
    doAssert tc.pieceAdmission(1, BlockSize, false, evt) == nil
    await tc.handlePeerEvent(evt)
  doAssert tc.pieceMgr.pieces[1].receivedBytes == 2 * BlockSize
  doAssert tc.diskStats.queueBytes == 3 * BlockSize and peer.pendingRequests == 1
  # A duplicate the size of the remaining hole needs no reservation.
  doAssert tc.pieceAdmission(1, BlockSize, false, evt) == nil
  evt.blockBegin = 2 * BlockSize
  let ready = tc.pieceAdmission(1, BlockSize, false, evt)
  doAssert ready != nil and not ready.finished
  unlock(tc.mtx)
  await ready
  await lock(tc.mtx)
  doAssert tc.pieceAdmission(1, BlockSize, false, evt) == nil
  await tc.handlePeerEvent(evt)
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == 2 and peer.pendingRequests == 0
  tc.closeFixture()
  return true

proc testStopAfterWrite(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 1, queue = 1)
  let peer = tc.source()
  await lock(tc.mtx)
  tc.queuePiece(0)
  tc.disk.issueHashes()
  await waitAll([tc.disk.jobs[0].hash])
  await tc.diskTurn()
  await waitAll([tc.disk.writing])
  doAssert tc.pieceMgr.verifiedCount == 0 and tc.storagePressure == 1
  tc.stop()
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == 1 and tc.storagePressure == 0
  doAssert peer.commands.len == 0 and not tc.trackerCompleted.finished
  doAssert readFile(dir / "payload") == payload(0, BlockSize)
  await tc.expectUnavailable(0, 1)
  tc.closeFixture()
  return true

proc testWebSeed(dir: string, listener: TcpListener): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = 1, queue = 1)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/demo")
  for valid in [false, true]:
    let download = tc.downloadWebPiece(ws)
    let conn = await listener.accept()
    let reader = newBufferedReader(conn.AsyncStream)
    discard await reader.readUntilHeaderEnd()
    let content = payload(if valid: 0 else: 1, BlockSize)
    await conn.write("HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Length: " &
                     $content.len & "\r\n\r\n" & content)
    conn.close()
    let progress = await download
    doAssert progress == valid and tc.wantedComplete == valid
    doAssert tc.recentVerifications(1)[0].contributors == @["Web seed"]
  doAssert tc.webSeedFailures == 1 and tc.pieceMgr.verifiedCount == 1
  await tc.drainDisk()
  tc.closeFixture()
  return true

proc testCheckpoint(dir: string, listener: TcpListener): CpsFuture[bool] {.cps.} =
  let config = ClientConfig(downloadDir: dir, resumeDir: dir / "cache",
    sharedListener: listener, sharedNatMgr: NatManager(), enableDiskPipeline: true)
  var info = TorrentInfo(name: "demo", totalLength: 2 * BlockSize, pieceLength: BlockSize,
    files: @[FileEntry(path: "head", length: 10), FileEntry(path: "tail", length: 2 * BlockSize - 10)])
  for i in 0 ..< 2:
    for b in sha1mod.sha1(payload(i, BlockSize)): info.pieces.add(char(b))
  let tc = newTorrentClient(TorrentMetainfo(info: info), config)
  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted
  await lock(tc.mtx)
  tc.queuePiece(0)
  tc.queuePiece(1)
  tc.disk.issueHashes()
  await waitAll([tc.disk.jobs[0].hash, tc.disk.jobs[1].hash])
  await tc.diskTurn()
  await waitAll([tc.disk.writing])
  # Pause after the file flush but before the worker can publish its results.
  doAssert tc.pieceMgr.verifiedCount == 0
  tc.stop()
  unlock(tc.mtx)
  await running
  doAssert tc.pieceMgr.verifiedCount == 2 and tc.storageMgr.resumeStats().checkpointSaved
  let resumed = newTorrentClient(TorrentMetainfo(info: info), config)
  let next = resumed.start()
  let restored = await resumed.events.recv()
  doAssert restored.kind == cekStarted and resumed.state == csSeeding
  let stats = resumed.storageMgr.resumeStats()
  doAssert stats.hits == 2 and stats.bytesHashed == 0
  let range = await resumed.readPlayback(1, BlockSize - 15, 10)
  doAssert range == payload(0, 5) & payload(1, 5)
  resumed.stop()
  await next
  return true

const SustainedPieces = MaxRecentPieces + 32

proc testSustained(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, count = SustainedPieces, queue = 4)
  let peer = tc.source()
  let events = tc.eventLoop()
  await lock(tc.mtx)
  for pi in 0 ..< SustainedPieces:
    doAssert tc.queueBlock(peer, peer.cachedAddr, pi, 0, BlockSize)
    doAssert peer.commands.tryRecv().get().id == msgRequest
    doAssert tc.peerEvents.trySend(PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
      blockIndex: pi.uint32, blockData: payload(pi, BlockSize)))
  unlock(tc.mtx)
  while tc.state == csDownloading:
    let stats = tc.diskStats()
    doAssert stats.queueBytes <= stats.queueLimit and stats.queueDepth <= 4
    await cpsSleep(1)
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == SustainedPieces and tc.wantedComplete
  doAssert tc.recentVerifications(SustainedPieces).len == MaxRecentPieces
  doAssert tc.diskStats.writeBatches > 1 and tc.diskStats.hashBytesPerSec > 0
  tc.stop()
  await events
  tc.closeFixture()
  return true

when defined(testDiskMt):
  type Gate = ref object
    ready: Atomic[int]
    release: Atomic[bool]

  proc holdPool(gate: Gate): CpsFuture[bool] =
    spawnBlocking(proc(): bool {.gcsafe.} =
      discard gate.ready.fetchAdd(1, moAcquireRelease)
      for i in 0 ..< 5000:
        if gate.release.load(moAcquire): return true
        sleep(1)
      false)

  proc testPressure(dir: string): CpsFuture[bool] {.cps.} =
    let tc = fixture(dir, count = 3, queue = 2)
    let peer = tc.source()
    let gate = Gate()
    let a = holdPool(gate)
    let b = holdPool(gate)
    while gate.ready.load(moAcquire) < 2: await cpsSleep(1)
    let events = tc.eventLoop()
    for pi in 0 ..< 3:
      doAssert tc.queueBlock(peer, peer.cachedAddr, pi, 0, BlockSize)
      doAssert peer.commands.tryRecv().get().id == msgRequest
      inc peer.inboxBlocks  # The real wire reader counts this before channel.send.
      await tc.peerEvents.send(PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
        blockIndex: pi.uint32, blockData: payload(pi, BlockSize)))
    while tc.diskStats.hashing < 2: await cpsSleep(1)
    await lock(tc.mtx)
    doAssert tc.storagePressure == 1 and tc.diskStats.queueBytes == 2 * BlockSize
    doAssert tc.diskStats.queueDepth == 2 and tc.diskStats.queueBytes == tc.diskStats.queueLimit
    doAssert tc.pieceMgr.verifiedCount == 0 and tc.pieceMgr.completedCount == 2
    doAssert peer.inboxBlocks == 1 and peer.pendingRequests == 1
    tc.refreshRequests(epochTime() + StaleRequestTimeoutSec + 1)
    doAssert peer.activeRequests == @[(2, 0)] and peer.requestRetryAt == 0
    doAssert peer.commands.len == 0 and tc.events.len == 0
    unlock(tc.mtx)
    let cancelled = tc.drainDisk()
    cancelled.cancel()
    doAssert cancelled.isCancelled
    gate.release.store(true, moRelease)
    let first = await a
    let second = await b
    doAssert first and second
    while tc.state == csDownloading: await cpsSleep(1)
    await tc.drainDisk()
    doAssert tc.storagePressure == 0 and tc.pieceMgr.verifiedCount == 3
    doAssert peer.inboxBlocks == 0 and peer.pendingRequests == 0
    doAssert tc.diskStats.waitMs > 0
    tc.stop()
    await events
    tc.closeFixture()
    return true

  proc testReadCancellation(dir: string): CpsFuture[bool] {.cps.} =
    let tc = fixture(dir, count = 1)
    await lock(tc.mtx)
    tc.queuePiece(0)
    unlock(tc.mtx)
    await tc.drainDisk()
    let gate = Gate()
    let a = holdPool(gate)
    let b = holdPool(gate)
    while gate.ready.load(moAcquire) < 2: await cpsSleep(1)
    let reading = tc.readPlayback(0, 0, 16)
    while tc.disk.playing == nil: await cpsSleep(1)
    doAssert not reading.finished
    reading.cancel()
    await cpsYield()
    doAssert reading.isCancelled and not tc.mtx.isLocked
    let interrupted = tc.readPlayback(0, 0, 12)
    while tc.disk.playback.len < 2: await cpsYield()
    let obsolete = tc.readPlayback(0, 0, 32)
    obsolete.cancel()
    let scan = tc.recheckAllPieces()
    await waitAll([interrupted])
    doAssert interrupted.hasError and interrupted.getError() of PlaybackPendingError
    doAssert interrupted.getError().msg == "Playback was interrupted"
    doAssert not scan.finished
    gate.release.store(true, moRelease)
    let first = await a
    let second = await b
    doAssert first and second
    await scan
    doAssert tc.wantedComplete and not tc.mtx.isLocked
    var bytes = 0'i64
    for bucket in tc.disk.rates: bytes += bucket.read
    doAssert bytes == 16
    let retry = await tc.readPlayback(0, 0, 12)
    doAssert retry == payload(0, 12)
    await tc.drainDisk()
    tc.closeFixture()
    return true

proc runListening(test: proc(dir: string, listener: TcpListener): CpsFuture[bool], dir: string) =
  let listener = tcpListen("127.0.0.1", 0)
  defer: listener.close()
  doAssert runCps(withTimeout(test(dir, listener), 10000))

block cacheBytes:
  let q = DiskQueue()
  let base = BlockSize + 37
  var window = newString(ReadAheadBytes)
  for i in 0 ..< window.len: window[i] = char((i xor (i shr 8)) and 255)
  q.cache[3] = ReadWindow(index: 3, offset: base, data: window)
  for (start, length) in [(0, 1), (255, 257), (777, BlockSize),
                          (window.len - BlockSize, BlockSize), (window.high, 1)]:
    let response = q.cached(DiskUpload(index: 3, offset: base + start, length: length))
    doAssert response.len == length
    for i, value in response: doAssert value == window[start + i]
  for offset in [base - 1, base + window.len - BlockSize + 1]:
    doAssert q.cached(DiskUpload(index: 3, offset: offset, length: BlockSize)).len == 0
  doAssert q.cached(DiskUpload(index: 3 + q.cache.len, offset: base, length: 1)).len == 0
  echo "PASS: exact binary reads at cache edges, misses for partial overlaps and colliding indices"

when defined(testDiskMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
else:
  let loop = getEventLoop()
let directory = createTempDir("cps-disk-", "")
try:
  for queued in [true, false]:
    doAssert runCps(withTimeout(testPlaybackAdmission(directory / ("play-" & $queued), queued), 10000))
    echo "PASS: playback rejects unverified ranges and cancellation before admission, queued=", queued
  block ownedWriteBatch:
    let tc = fixture(directory / "partial-batch", count = 3)
    var inputs = @[DiskInput(index: 0, data: payload(0, BlockSize)),
                   DiskInput(index: 1, data: "short"),
                   DiskInput(index: 2, data: payload(2, BlockSize))]
    let writing = submitBatch(tc.storageMgr, move(inputs), tc.stopSignal)
    let outcome = runCps(withTimeout(writing, 10000))
    doAssert outcome.wrote == 1 and "invalid piece index or length" in outcome.failure
    doAssert tc.storageMgr.verifyExistingFiles(tc.storageMgr.info) == @[true, false, false]
    tc.closeFixture()
    echo "PASS: an owned write batch stops at the first failure and reports only flushed pieces"
  doAssert runCps(withTimeout(testBatch(directory / "batch"), 10000))
  echo "PASS: overlap, checked batch, HAVE, playback, read-ahead, CANCEL and recheck"
  doAssert runCps(withTimeout(testUploadTurns(directory / "turns"), 10000))
  echo "PASS: bounded upload turns, per-peer order and cancellation during a read"
  doAssert runCps(withTimeout(testReadOverlap(directory / "read-overlap"), 10000))
  echo "PASS: ready replies drain alongside a cancellable disk miss"
  doAssert runCps(withTimeout(testIdleCachedUpload(directory / "idle-cache"), 10000))
  echo "PASS: idle cache hits skip the worker, stay cancellable and preserve miss order"
  doAssert runCps(withTimeout(testReadRetirement(directory / "retire"), 10000))
  echo "PASS: upload cache and writer own independent bytes after retiring a disk read"
  doAssert runCps(withTimeout(testUncachedRun(directory / "uncached-run"), 10000))
  echo "PASS: uncached reads coalesce actual demand without crossing gaps or stale requests"
  doAssert runCps(withTimeout(testUploadBackpressure(directory / "pressure"), 10000))
  echo "PASS: upload reads park without polling and resume when payload capacity returns"
  for reason in ["skip", "recheck", "stop"]:
    doAssert runCps(withTimeout(testInvalidation(directory / reason, reason), 10000))
    echo "PASS: ", reason, " invalidates outstanding hashes"
  for offline in [false, true]:
    doAssert runCps(withTimeout(testFailure(directory / $offline, offline), 10000))
    echo "PASS: ", (if offline: "write failure" else: "hash mismatch"), " stays private"
  when defined(posix):
    doAssert runCps(withTimeout(testReplacedPayload(directory / "replaced"), 10000))
    echo "PASS: replacing the target stops the disk worker before HAVE or completion"
  doAssert runCps(withTimeout(testPartialAdmission(directory / "partial"), 10000))
  echo "PASS: a full disk queue accepts pending partial blocks and waits at completion"
  doAssert runCps(withTimeout(testStopAfterWrite(directory / "written"), 10000))
  echo "PASS: stop preserves completed writes without announcing to peers"
  runListening(testWebSeed, directory / "web")
  echo "PASS: web seeds wait for the real hash and commit result"
  runListening(testCheckpoint, directory / "checkpoint")
  echo "PASS: paused batch drains before fast resume, file-relative playback crosses pieces"
  doAssert runCps(withTimeout(testSustained(directory / "sustained"), 10000))
  echo "PASS: sustained peer backlog drains within byte, job and diagnostic limits"
  when defined(testDiskMt):
    doAssert runCps(withTimeout(testPressure(directory / "pressure"), 10000))
    echo "PASS: bounded peer backlog, concurrent verification and cancellable drain waiter"
    doAssert runCps(withTimeout(testReadCancellation(directory / "cancel"), 10000))
    echo "PASS: cancelled playback cannot race storage rechecks or handle release"
finally:
  when defined(testDiskMt): shutdownMtRuntime(loop)
  removeDir(directory)
