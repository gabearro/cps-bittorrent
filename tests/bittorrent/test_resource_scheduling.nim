## Deterministic cache, permit and peer-history checks. Synthetic endpoints
## are never dialed. The web seed and lifecycle cases use a loopback listener.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/tempfiles

const PieceBytes = 4 * BlockSize

proc payload(index: int): string =
  repeat(char(1 + index mod 252), PieceBytes)

proc metadata(count = 4, private = false, size = PieceBytes): TorrentInfo =
  result = TorrentInfo(name: "demo", totalLength: count * size, pieceLength: size,
    isPrivate: private, files: @[FileEntry(path: "data", length: count * size)])
  for i in 0 ..< count:
    for b in sha1mod.sha1(repeat(char(1 + i mod 252), size)): result.pieces.add(char(b))
  result.infoHash = sha1mod.sha1(result.pieces)

proc fixture(directory: string, r: DiskResources, info: TorrentInfo): TorrentClient =
  let config = ClientConfig(downloadDir: directory, sharedDisk: r, diskHashWorkers: 4,
                            peerCacheDir: directory / "Peers", maxPeers: 24)
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.storageMgr = newStorageManager(info, directory / info.name)
  result.storageMgr.openFiles()
  result.initialCheckComplete = true
  result.state = csDownloading

proc fixture(directory: string, r: DiskResources, count = 4, private = false,
             size = PieceBytes): TorrentClient =
  fixture(directory, r, metadata(count, private, size))

proc closeFixture(tc: TorrentClient) =
  doAssert tc.diskStats.queueBytes == 0
  tc.stop()
  tc.releaseTransfers()

proc queue(tc: TorrentClient, index: int, source = "", bad = false) =
  let pm = tc.pieceMgr
  for offset in countup(0, PieceBytes - 1, BlockSize):
    discard pm.receiveBlock(index, offset, repeat(char(1 + index + int(bad)), BlockSize))
  doAssert pm.pieces[index].state == psComplete
  discard tc.queueDiskPiece(index, source)

proc lookup(q: DiskQueue, index: int, offset = 0): string =
  q.cached(DiskUpload(index: index, offset: offset, length: BlockSize))

proc populate(q: DiskQueue, index: int, value: char) =
  q.cacheWindow(ReadWindow(index: index, data: repeat(value, BlockSize)))

proc testCache() =
  let local = newDiskQueue(0, 0)
  local.populate(7, 'l')
  doAssert local.lookup(7) == repeat('l', BlockSize)
  let r = newDiskResources(cacheBytes = 2 * BlockSize)
  let a = newDiskQueue(0, 0, r)
  let b = newDiskQueue(0, 0, r)
  a.populate(0, 'a')
  b.populate(0, 'b')
  doAssert a.lookup(0) == repeat('a', BlockSize)
  b.populate(8, 'c')
  doAssert b.lookup(0).len == 0
  doAssert b.lookup(8) == repeat('c', BlockSize) and a.lookup(0) == repeat('a', BlockSize)
  let stats = r.diskResourceStats()
  doAssert stats.cacheBytes == 2 * BlockSize and stats.cacheLimit == 2 * BlockSize
  doAssert stats.cacheEntries == 2 and stats.cacheEvictions == 1
  doAssert stats.cacheHits == 3 and stats.cacheMisses == 1
  a.clearReadCache()
  doAssert a.lookup(0).len == 0 and b.lookup(8).len == BlockSize
  b.invalidateWindow(8)
  doAssert r.diskResourceStats().cacheBytes == 0
  let disabled = newDiskQueue(0, 0, newDiskResources(cacheBytes = 0))
  disabled.populate(1, 'a')
  doAssert disabled.speculativeBytes == 0 and disabled.lookup(1).len == 0
  let c = newDiskQueue(0, 0, newDiskResources())
  for i in 1 .. 12: discard c.lookup(i)
  doAssert c.speculativeBytes == BlockSize
  for i in 1 .. 4: discard c.lookup(12, i * BlockSize)
  doAssert c.speculativeBytes == 2 * ReadAheadBytes
  for i in 0 ..< 1024:
    c.populate(i, 'a')
    doAssert c.lookup(i).len == BlockSize
  c.clearReadCache()
  doAssert c.resources.diskResourceStats().cacheEntries == 0
  echo "PASS: adaptive read-ahead, byte-bounded LRU, isolation and owner invalidation"

proc testReadLocality() =
  const capacity = 8 * 1024 * 1024
  let r = newDiskResources(cacheBytes = capacity)
  let a = newDiskQueue(0, 0, r)
  let b = newDiskQueue(0, 0, r)
  proc stream(q: DiskQueue, first, count: int) =
    for i in first ..< first + count:
      q.cacheWindow(ReadWindow(index: i, data: repeat('s', ReadAheadBytes)), BlockSize)
      for step in 1 ..< ReadAheadBytes div BlockSize:
        doAssert q.lookup(i, step * BlockSize)[0] == 's'
  # A first read of the speculative tail must not protect an entire scan.
  # The same piece number in another torrent has a distinct owner.
  a.populate(0, 'a')
  doAssert a.lookup(0)[0] == 'a'
  b.stream(0, 128)
  var stats = r.diskResourceStats()
  doAssert stats.cacheProtectedBytes == BlockSize and stats.cachePromotions == 1
  doAssert stats.cacheTargetBytes == capacity div 2 + BlockSize
  doAssert stats.cacheBytes <= stats.cacheTargetBytes and a.lookup(0)[0] == 'a'
  # A second pass beyond the recent queue can still grow the working set.
  doAssert b.lookup(80).len == 0
  b.populate(80, 'b')
  doAssert r.diskResourceStats.cacheProtectedBytes == 2 * BlockSize
  b.invalidateWindow(80)
  doAssert b.lookup(80).len == 0 and a.lookup(0)[0] == 'a'
  # Switch which torrent is hot. No permanent partition or idle pinning.
  b.populate(400, 'b')
  doAssert b.lookup(400)[0] == 'b'
  for step in 0 ..< 6:
    a.stream(1 + step * 64, 64)
    doAssert b.lookup(400)[0] == 'b'
  doAssert a.lookup(0).len == 0
  doAssert r.diskResourceStats.cacheProtectedBytes == BlockSize
  b.clearReadCache()
  a.clearReadCache()
  stats = r.diskResourceStats()
  doAssert stats.cacheBytes == 0 and stats.cacheProtectedBytes == 0
  doAssert stats.cacheTargetBytes == capacity and stats.cacheEntries == 0
  # Rechecking must invalidate nonresident hints as well as payloads.
  a.populate(350, 'n')
  doAssert r.diskResourceStats.cacheProtectedBytes == 0
  a.clearReadCache()
  # Interleaved sequential uploaders recover from a scattered read phase.
  for i in 0 ..< 16: discard a.lookup(i)
  doAssert a.speculativeBytes == BlockSize
  for i in 0 ..< 8: discard a.lookup(i, BlockSize)
  doAssert a.speculativeBytes == 2 * ReadAheadBytes
  doAssert a.speculativeBytes(1) == 16
  # An overlapping request can be unaligned and smaller than a block.
  a.cacheWindow(ReadWindow(index: 5, offset: 7, data: "abcdefgh"), 2)
  doAssert a.cached(DiskUpload(index: 5, offset: 9, length: 1)) == "c"
  doAssert r.diskResourceStats.cacheProtectedBytes == 0
  doAssert a.cached(DiskUpload(index: 5, offset: 8, length: 4)) == "bcde"
  doAssert r.diskResourceStats.cacheProtectedBytes == 8
  a.cacheWindow(ReadWindow(index: 5, offset: 99, data: "xy"), 2)
  doAssert a.cached(DiskUpload(index: 5, offset: 8, length: 4)) == ""
  doAssert r.diskResourceStats.cacheBytes == 2 and r.diskResourceStats.cacheProtectedBytes == 0
  a.clearReadCache()
  for limit in [0, 1, BlockSize - 1, BlockSize, BlockSize * 2]:
    let tiny = newDiskResources(cacheBytes = limit)
    let q = newDiskQueue(0, 0, tiny)
    q.populate(1, 'a')
    doAssert (q.lookup(1).len > 0) == (limit >= BlockSize)
    q.cacheWindow(ReadWindow(index: 2, data: repeat('b', 2 * BlockSize)), 2 * BlockSize)
    doAssert tiny.diskResourceStats.cacheBytes <= limit
    doAssert (q.lookup(2).len > 0) == (limit >= 2 * BlockSize)
    q.clearReadCache()
    doAssert tiny.diskResourceStats.cacheEntries == 0
  echo "PASS: scan resistance, working-set growth and aging, interleaved readers and small budgets"

proc testMultiWindow() =
  let r = newDiskResources(cacheBytes = 4 * SharedWindowBytes)
  let a = newDiskQueue(0, 0, r)
  let b = newDiskQueue(0, 0, r)
  proc fill(q: DiskQueue, region: int, value: char) =
    q.cacheWindow(ReadWindow(index: 42, offset: region * SharedWindowBytes,
      data: repeat(value, SharedWindowBytes)), BlockSize)
  for i in 0 ..< 4: a.fill(i, char(i + 1))
  # Protect both ends. Evict a middle and then replace a resident
  # segment of the same piece without disturbing either sibling.
  doAssert a.lookup(42)[0] == char(1)
  doAssert a.lookup(42, 3 * SharedWindowBytes)[0] == char(4)
  b.fill(1, 'b')
  doAssert a.lookup(42, SharedWindowBytes).len == 0
  a.fill(2, 'n')
  doAssert a.lookup(42, 2 * SharedWindowBytes)[0] == 'n'
  doAssert a.lookup(42, 3 * SharedWindowBytes)[0] == char(4)
  doAssert a.lookup(42)[0] == char(1)
  doAssert r.diskResourceStats().cacheEntries == 4
  doAssert a.speculativeBytes(BlockSize, SharedWindowBytes - 5) == 5
  a.invalidateWindow(42)
  for i in 0 ..< 4: doAssert a.lookup(42, i * SharedWindowBytes).len == 0
  doAssert b.lookup(42, SharedWindowBytes)[0] == 'b'
  doAssert r.diskResourceStats().cacheBytes == SharedWindowBytes
  # A real request can straddle the boundary. It remains readable in
  # full and must never return the neighbor's unrelated prefix.
  let start = SharedWindowBytes - 3
  a.cacheWindow(ReadWindow(index: 42, offset: start, data: "123456"), 6)
  doAssert a.cached(DiskUpload(index: 42, offset: start, length: 6)) == "123456"
  doAssert a.cached(DiskUpload(index: 42, offset: start + 3, length: 3)).len == 0
  a.fill(1, 'z')
  a.clearReadCache()
  doAssert r.diskResourceStats().cacheEntries == 1
  b.clearReadCache()
  doAssert r.diskResourceStats().cacheBytes == 0
  # A sequence of evictions from one piece must remember more than the
  # final segment. The first two ranges return after losing their data.
  for i in 0 ..< 4: a.fill(i, 'a')
  for i in 0 ..< 4: b.fill(i, 'b')
  for i in 0 ..< 2: a.fill(i, 'a')
  doAssert r.diskResourceStats().cacheProtectedBytes == 2 * SharedWindowBytes
  # A write invalidates the other two nonresident hints in one operation.
  a.invalidateWindow(42)
  for i in 2 ..< 4: a.fill(i, 'n')
  doAssert r.diskResourceStats().cacheProtectedBytes == 0
  a.clearReadCache()
  b.clearReadCache()
  echo "PASS: independent ranges of large pieces, middle eviction, replacement and recheck"

when defined(testDiskMt):
  proc exerciseOwner(r: DiskResources, tag: char): CpsFuture[bool] =
    let q = newDiskQueue(0, 0, r)
    spawnBlocking(proc(): bool {.gcsafe.} =
      for i in 0 ..< 512:
        let piece = i mod 11
        q.populate(piece, tag)
        let hit = q.lookup(piece)
        # A concurrent owner may evict the range, never supply its bytes.
        if hit.len > 0 and (hit[0] != tag or hit[^1] != tag): return false
        if i mod 17 == 0: q.invalidateWindow(piece)
        if i mod 71 == 0: q.clearReadCache()
        let s = r.diskResourceStats()
        if s.cacheProtectedBytes notin 0 .. s.cacheBytes or s.cacheBytes > s.cacheLimit:
          return false
      q.clearReadCache()
      true)

  proc testConcurrentCache(): CpsFuture[bool] {.cps.} =
    let shared = newDiskResources(cacheBytes = 8 * BlockSize)
    let first = shared.exerciseOwner('a')
    let second = shared.exerciseOwner('b')
    let third = shared.exerciseOwner('c')
    await waitAll([first, second, third])
    let s = shared.diskResourceStats()
    doAssert first.read() and second.read() and third.read()
    doAssert s.cacheEntries == 0 and s.cacheBytes == 0 and s.cacheProtectedBytes == 0
    doAssert s.cacheHits + s.cacheMisses == 1536 and s.cacheEvictions > 0
    return true

proc testFifo() =
  let r = newDiskResources(verifyWorkers = 1, writeWorkers = 1)
  let first = newDiskQueue(0, 0, r)
  let next = newDiskQueue(0, 0, r)
  let last = newDiskQueue(0, 0, r)
  for writing in [false, true]:
    let gate = if writing: r.writes else: r.hashes
    doAssert first.takeDiskSlot(writing)
    doAssert not next.takeDiskSlot(writing) and not last.takeDiskSlot(writing)
    gate.release()
    doAssert not last.takeDiskSlot(writing)
    # The pending owner leaves just after the handoff.
    next.withdrawSlots()
    doAssert last.takeDiskSlot(writing)
    gate.release()
    doAssert gate.availablePermits == 1
  echo "PASS: FIFO piece and batch scheduling, including cancellation after handoff"

when defined(benchmarkDiskResources):
  proc benchCache(shared: bool): tuple[misses: int, readBytes: int64] =
    # Four torrents, two currently serving requests. Each hot torrent has
    # twelve 128 KiB pieces with repeated runs of four adjacent blocks.
    # Both configurations allow 4 MiB in aggregate, all data is synthetic.
    let r = if shared: newDiskResources(cacheBytes = 4 * 1024 * 1024) else: nil
    var queues: array[4, DiskQueue]
    for q in queues.mitems: q = newDiskQueue(0, 0, r)
    let started = getMonoTime()
    for turn in 0 ..< 2400:
      let q = queues[turn and 1]
      let index = (turn div 2) mod 12
      for b in 0 ..< 4:
        let offset = b * BlockSize
        let data = q.lookup(index, offset)
        if data.len == 0:
          inc result.misses
          let n = min(ReadAheadBytes - offset, q.speculativeBytes())
          result.readBytes += n
          q.cacheWindow(ReadWindow(index: index, offset: offset, data: repeat(char(index), n)))
        else:
          doAssert data[0] == char(index)
    echo "BENCH: shared=", shared, ", 9600 requests, ", result.misses,
      " simulated disk reads, ", result.readBytes, " bytes, ", elapsedMs(started), " ms"
    if shared: doAssert r.diskResourceStats().cacheBytes <= 4 * 1024 * 1024
    for q in queues: q.clearReadCache()

proc testInterrupted(dir: string): CpsFuture[bool] {.cps.} =
  let r = newDiskResources(verifyWorkers = 1, writeWorkers = 1)
  for writing in [false, true]:
    let tc = fixture(dir / $writing, r)
    let gate = if writing: r.writes else: r.hashes
    doAssert gate.tryAcquire()
    if writing:
      tc.storageMgr.writePiece(1, payload(1))
      tc.restoreVerifiedPieces(@[false, true, false, false])
    tc.queue(0)
    while tc.disk.hashGrant == nil and tc.disk.writeGrant == nil: await cpsYield()
    var pending: CpsFuture[string]
    if writing:
      await lock(tc.mtx)
      pending = newCpsFuture[string]()
      let ticket = PlaybackTicket(response: pending)
      discard tc.beginPlaybackRead(0, PieceBytes, 16, ticket)
      await tc.diskTurn()
      doAssert tc.disk.playing == nil and not pending.finished
      unlock(tc.mtx)
    tc.stop()
    await tc.drainDisk()
    if writing: doAssert pending.finished and pending.hasError
    doAssert tc.diskStats.queueDepth == 0 and tc.diskStats.hashing == 0
    doAssert tc.pieceMgr.verifiedCount == int(writing) and gate.availablePermits == 0
    gate.release()
    doAssert gate.availablePermits == 1
    tc.closeFixture()
  let scan = fixture(dir / "scan", r)
  doAssert r.hashes.tryAcquire()
  let waiting = scan.scanStorage()
  while r.scans.availablePermits != 0: await cpsYield()
  scan.stop()
  let bits = await waiting
  doAssert bits.len == 0 and r.scans.availablePermits == 1
  r.hashes.release()
  scan.closeFixture()
  let failed = fixture(dir / "failed", r)
  failed.storageMgr.closeFiles()
  let checking = failed.scanStorage()
  await waitAll([checking])
  doAssert checking.hasError
  doAssert r.hashes.availablePermits == 1 and r.scans.availablePermits == 1
  failed.closeFixture()
  let promotion = fixture(dir / "promotion", r)
  promotion.storageMgr.writePiece(0, payload(0))
  promotion.restoreVerifiedPieces(@[true, false, false, false])
  await promotion.setFilePriority(0, "skip")
  doAssert r.writes.tryAcquire()
  let applying = promotion.setFilePriority(0, "normal")
  while r.hashes.availablePermits != 0: await cpsYield()
  promotion.stop()
  await applying
  doAssert r.hashes.availablePermits == 1 and r.scans.availablePermits == 1
  doAssert r.writes.availablePermits == 0
  r.writes.release()
  promotion.closeFixture()
  let fenced = fixture(dir / "fenced", r)
  doAssert r.hashes.tryAcquire()
  doAssert not fenced.disk.takeDiskSlot(false)
  r.hashes.release()
  # A queued handoff to this very torrent cannot block its own recheck.
  await fenced.recheckAllPieces()
  doAssert r.hashes.availablePermits == 1 and r.scans.availablePermits == 1
  fenced.closeFixture()
  return true

proc testShared(dir: string): CpsFuture[bool] {.cps.} =
  const count = 24
  let r = newDiskResources(cacheBytes = 4 * PieceBytes, verifyWorkers = 2, writeWorkers = 1)
  var clients: seq[TorrentClient]
  for t in 0 ..< 4: clients.add(fixture(dir / $t, r, count))
  let started = getMonoTime()
  for tc in clients:
    await lock(tc.mtx)
    for i in 0 ..< count: tc.queue(i)
    unlock(tc.mtx)
  for tc in clients:
    await tc.drainDisk()
    doAssert tc.pieceMgr.verifiedCount == count
    doAssert tc.diskStats.queueDepth == 0 and tc.diskStats.writeBatches > 0
    doAssert tc.storageMgr.readBlock(count - 1, 0, PieceBytes) == payload(count - 1)
  let stats = r.diskResourceStats()
  doAssert stats.verifying == 0 and stats.writing == 0 and stats.scanning == 0
  doAssert stats.verifyLimit == 2 and stats.writeLimit == 1 and stats.scanLimit == 1
  echo "BENCH: committed ", 4 * count, " pieces (", 4 * count * PieceBytes,
    " bytes) in ", elapsedMs(started), " ms, hash waits ", stats.verificationWaits,
    ", write waits ", stats.writeWaits
  for tc in clients:
    let peer = newPeerConn("127.0.0.1", 5001, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
    peer.state = psActive
    peer.amChoking = false
    tc.setPeer(peer.cachedAddr, peer)
    await lock(tc.mtx)
    for i in 0 .. 3: tc.queueDiskRead(peer, 1, i * BlockSize, BlockSize)
    unlock(tc.mtx)
    await tc.drainDisk()
    doAssert tc.diskStats.cacheHits == 3 and tc.diskStats.cacheMisses == 1
  doAssert r.diskResourceStats.cacheBytes == 4 * PieceBytes
  await clients[0].recheckAllPieces()
  doAssert r.diskResourceStats.cacheBytes == 3 * PieceBytes
  for tc in clients: tc.closeFixture()
  doAssert r.diskResourceStats.cacheBytes == 0
  return true

proc testPendingFifo() =
  let r = newDiskResources(pendingBytes = 2 * BlockSize)
  let a = newDiskQueue(0, 0, r)
  let b = newDiskQueue(0, 0, r)
  let c = newDiskQueue(0, 0, r)
  # A single active transfer can borrow the whole pool. Later small
  # pieces cannot keep a larger piece at the head waiting indefinitely.
  doAssert r.reservePending(a.tickets[false], BlockSize) == nil
  doAssert r.reservePending(a.tickets[false], BlockSize) == nil
  let large = r.reservePending(b.tickets[false], BlockSize * 4)
  let small = r.reservePending(c.tickets[true], 64)
  r.returnPending(BlockSize)
  doAssert not large.finished and not small.finished
  r.returnPending(BlockSize)
  doAssert large.finished and not small.finished
  doAssert r.diskResourceStats().pendingBytes == 4 * BlockSize
  b.dropTicket(false) # A granted handoff must be refunded on stop.
  doAssert small.finished and r.diskResourceStats().pendingWaiters == 0
  doAssert r.reservePending(c.tickets[true], 64) == nil
  doAssert r.diskResourceStats().pendingBytes == 64
  let head = r.reservePending(a.tickets[false], 2 * BlockSize)
  let middle = r.reservePending(b.tickets[true], 1)
  let last = r.reservePending(c.tickets[false], 1)
  b.dropTicket(true)
  doAssert middle.finished and not last.finished
  a.dropTicket(false)
  doAssert head.finished and last.finished
  doAssert r.diskResourceStats().pendingBytes == 65
  c.dropTicket(false)
  r.returnPending(64)
  let stats = r.diskResourceStats()
  doAssert stats.pendingWaiters == 0 and stats.pendingBytes == 0 and stats.pendingWaits == 5
  echo "PASS: shared bytes, whole oversized pieces, FIFO and pre/post-grant cancellation"

proc receivePieces(tc: TorrentClient, count: int): CpsVoidFuture =
  # The real inbox, final-block path and async disk worker with a synthetic
  # transport. Enqueue first to make the burst independent of test timing.
  let peer = newPeerConn("127.0.0.1", 5001, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  peer.state = psActive
  tc.setPeer(peer.cachedAddr, peer)
  for index in 0 ..< count:
    for offset in countup(0, tc.pieceMgr.pieces[index].totalLength - 1, BlockSize):
      doAssert tc.queueBlock(peer, peer.cachedAddr, index, offset, BlockSize)
      discard peer.commands.tryRecv()
      inc peer.inboxBlocks
      doAssert tc.peerEvents.trySend(PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
        blockIndex: index.uint32, blockBegin: offset.uint32, blockData: repeat(char(index + 1), BlockSize)))
  tc.eventLoop()

proc testPendingInterrupt(dir: string): CpsFuture[bool] {.cps.} =
  let r = newDiskResources(pendingBytes = PieceBytes)
  doAssert r.writes.tryAcquire()
  let first = fixture(dir / "first", r)
  let sending = first.receivePieces(1)
  while first.disk.writeGrant == nil: await cpsYield()
  # A request for a different block must never let a stray one-block
  # response, an invalid offset or an empty block wait on a saturated pool.
  let stale = fixture(dir / "stale", r, size = BlockSize)
  let ignored = stale.receivePieces(0)
  let peer = stale.peers[stale.peerKeysCached[0]]
  doAssert stale.queueBlock(peer, peer.cachedAddr, 1, 0, BlockSize)
  for begin in [0'u32, 1, BlockSize, high(uint32)]:
    inc peer.inboxBlocks
    doAssert stale.peerEvents.trySend(PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
      blockIndex: 0, blockBegin: begin, blockData: repeat('x', BlockSize)))
  inc peer.inboxBlocks
  doAssert stale.peerEvents.trySend(PeerEvent(kind: pekBlock, peerAddr: peer.cachedAddr,
    blockIndex: 0, blockBegin: high(uint32), blockData: ""))
  while peer.inboxBlocks != 0: await cpsYield()
  doAssert stale.pieceMgr.downloaded == 0 and r.diskResourceStats().pendingWaiters == 0
  stale.stop()
  await ignored
  stale.closeFixture()
  let stopped = fixture(dir / "stop", r)
  let stopping = stopped.receivePieces(1)
  while r.diskResourceStats().pendingWaiters < 1: await cpsYield()
  doAssert stopped.storagePressure > 0 and not stopped.mtx.isLocked
  doAssert stopped.pieceMgr.pieces[0].receivedBytes == PieceBytes - BlockSize
  stopped.stop()
  await stopping
  doAssert r.diskResourceStats().pendingWaiters == 0
  stopped.closeFixture()
  let scan = fixture(dir / "scan", r, size = BlockSize)
  let scanning = scan.receivePieces(1)
  while r.diskResourceStats().pendingWaiters < 1: await cpsYield()
  await scan.recheckAllPieces()
  await cpsYield() # Let the old one-block event try admission again.
  doAssert scan.pieceMgr.verifiedCount == 0 and not scan.mtx.isLocked
  doAssert r.diskResourceStats().pendingWaiters == 0
  scan.stop()
  await scanning
  scan.closeFixture()
  let departing = fixture(dir / "cancel", r)
  let cancelled = departing.receivePieces(1)
  while r.diskResourceStats().pendingWaiters < 1: await cpsYield()
  let failed = fixture(dir / "failed", r)
  failed.storageMgr.closeFiles()
  let failing = failed.receivePieces(1)
  while r.diskResourceStats().pendingWaiters < 2: await cpsYield()
  let last = fixture(dir / "last", r)
  let receiving = last.receivePieces(1)
  while r.diskResourceStats().pendingWaiters < 3: await cpsYield()
  # Cancel after a grant while the recipient is still waiting for its lock.
  await lock(departing.mtx)
  r.writes.release()
  await first.drainDisk()
  doAssert r.diskResourceStats().pendingWaiters == 2
  cancelled.cancel()
  unlock(departing.mtx)
  while last.pieceMgr.verifiedCount != 1: await cpsYield()
  await last.drainDisk()
  doAssert failed.storageFailure != nil and failed.pieceMgr.verifiedCount == 0
  doAssert not departing.mtx.isLocked and departing.diskStats.queueBytes == 0
  doAssert r.diskResourceStats().pendingBytes == 0 and r.diskResourceStats().pendingWaiters == 0
  first.stop()
  last.stop()
  await sending
  await failing
  await receiving
  for tc in [first, departing, failed, last]: tc.closeFixture()
  return true

proc paddedInfo(data: string): TorrentInfo =
  let root = bDict()
  let info = bDict()
  let file = bDict()
  let pad = bDict()
  file["length"] = bInt(data.len)
  file["path"] = bList(bStr("data"))
  pad["length"] = bInt(PieceBytes - data.len)
  pad["attr"] = bStr("p")
  info["files"] = bList(file, pad)
  info["name"] = bStr("demo")
  info["piece length"] = bInt(PieceBytes)
  let hash = sha1mod.sha1(data & newString(PieceBytes - data.len))
  var encoded = ""
  for b in hash: encoded.add(char(b))
  info["pieces"] = bStr(encoded)
  root["info"] = info
  parseTorrent(encode(root)).info

proc testWebPending(dir: string, listener: TcpListener): CpsFuture[bool] {.cps.} =
  let r = newDiskResources(pendingBytes = 0)
  for scenario in 0 .. 2:
    let stopEarly = scenario == 0
    let padded = scenario == 2
    let data = if padded: repeat('p', PieceBytes - 137) else: payload(0)
    let info = if padded: paddedInfo(data) else: metadata(1)
    let tc = fixture(dir / $scenario, r, info)
    tc.config.enableWebSeed = true
    doAssert r.reservePending(tc.disk.tickets[false], 1) == nil
    let seed = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/demo",
      if padded: wskHttpSeed else: wskUrlList)
    let download = tc.downloadWebPiece(seed)
    let conn = await listener.accept()
    let reader = newBufferedReader(conn.AsyncStream)
    let request = await reader.readUntilHeaderEnd()
    if padded:
      doAssert info.pieceSpanSize(0) == PieceBytes and info.pieceSize(0) == data.len
      doAssert "&ranges=0-" & $(data.len - 1) & " " in request
    let code = if padded: "200 OK" else: "206 Partial Content"
    await conn.write("HTTP/1.1 " & code & "\r\nConnection: close\r\nContent-Length: " &
                      $data.len & "\r\n\r\n" & data)
    conn.close()
    while r.diskResourceStats().pendingWaiters == 0: await cpsYield()
    doAssert not tc.mtx.isLocked and tc.pieceMgr.completedCount == 0
    doAssert tc.disk.tickets[true].bytes == data.len
    if stopEarly: tc.stop()
    r.returnPending(1)
    let resultOK = await download
    doAssert resultOK == not stopEarly
    await tc.drainDisk()
    doAssert tc.pieceMgr.verifiedCount == int(not stopEarly)
    if not stopEarly: doAssert tc.storageMgr.readBlock(0, 0, data.len) == data
    doAssert r.diskResourceStats().pendingBytes == 0 and r.diskResourceStats().pendingWaiters == 0
    tc.closeFixture()
  return true

proc testPendingBurst(dir: string, budget, torrents, pieces: int,
                      saturate: bool = true): CpsFuture[bool] {.cps.} =
  let r = newDiskResources(pendingBytes = budget)
  if saturate: doAssert r.writes.tryAcquire()
  var clients: seq[TorrentClient]
  var workers: seq[CpsVoidFuture]
  for i in 0 ..< torrents: clients.add(fixture(dir / $i, r, count = pieces))
  let start = getMonoTime()
  for tc in clients: workers.add(tc.receivePieces(pieces))
  let expected = min(torrents * pieces * PieceBytes, max(PieceBytes, budget))
  var peak = 0
  # For the progress regression, hold the writer until the queue is full.
  # Timed comparisons allow writes from the outset in every configuration.
  if saturate:
    while r.diskResourceStats().pendingBytes < expected: await cpsYield()
    peak = r.diskResourceStats().pendingBytes
    doAssert peak == expected
    r.writes.release()
  for tc in clients:
    while tc.state == csDownloading:
      peak = max(peak, r.diskResourceStats().pendingBytes)
      doAssert peak <= expected
      await cpsSleep(1)
    await tc.drainDisk()
    doAssert tc.pieceMgr.verifiedCount == pieces
    doAssert tc.storageMgr.readBlock(pieces - 1, 0, PieceBytes) == payload(pieces - 1)
    tc.stop()
  for job in workers: await job
  let stats = r.diskResourceStats()
  doAssert stats.pendingWaiters == 0 and stats.pendingBytes == 0
  echo "BENCH: transfers=", torrents, ", bytes=", pieces * torrents * PieceBytes,
    ", peak sampled pending=", peak, ", waits=", stats.pendingWaits, ", ms=", elapsedMs(start)
  for tc in clients: tc.closeFixture()
  return true

proc testHistoryFormat() =
  let key = metadata().peerCacheKey()
  let now = getTime().toUnix
  var hints = @[PeerHint(address: ("2001:db8::f", 8999'u16), alternate: true, seen: now, confirmed: 5)]
  for i in 1 .. 100:
    hints.add(PeerHint(address: ("203.0.113." & $i, 1234'u16), seen: now, confirmed: 1))
  let raw = encodePeerHistory(key, hints, now)
  let decoded = decodePeerHistory(key, raw, now)
  doAssert decoded.found and decoded.peers.len == MaxPeerHistory and decoded.peers[0] == hints[0]
  doAssert decodePeerHistory(key, raw, now + PeerHistoryLifetime - 1).peers.len == MaxPeerHistory
  doAssert decodePeerHistory(key, raw, now + PeerHistoryLifetime).peers.len == 0
  doAssert decodePeerHistory(key, raw, now - 1).peers.len == 0
  var changed = raw
  changed[^5] = char(ord(changed[^5]) xor 1)
  doAssert not decodePeerHistory(key, changed, now).found
  doAssert not decodePeerHistory(metadata(3).peerCacheKey(), raw, now).found
  for i in 0 ..< raw.len: doAssert not decodePeerHistory(key, raw[0 ..< i], now).found
  doAssert metadata(private = true).peerCacheKey.len == 0
  echo "PASS: bounded IPv4/IPv6 history, identity, checksum, expiration and clock reversal"

proc testPeers(dir: string): CpsFuture[bool] {.cps.} =
  let r = newDiskResources()
  let tc = fixture(dir, r)
  let peer = newPeerConn("203.0.113.8", 5512, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  peer.state = psActive
  peer.wasConnected = true
  peer.bytesDownloaded = PieceBytes
  peer.source = srcTracker
  tc.setPeer(peer.cachedAddr, peer)
  tc.queue(0, peer.cachedAddr, bad = true)
  await tc.drainDisk()
  doAssert tc.peerHints.len == 0
  peer.inbound = true
  tc.rememberContributor(peer.cachedAddr)
  doAssert tc.peerHints.len == 0
  peer.inbound = false
  tc.queue(0, peer.cachedAddr)
  await tc.drainDisk()
  doAssert tc.peerHints.len == 1 and tc.pieceMgr.verifiedCount == 1
  let key = tc.metainfo.info.peerCacheKey()
  let path = peerCachePath(tc.config.peerCacheDir, key)
  await tc.savePeerHistory()
  doAssert fileExists(path)
  let timestamp = tc.peerHints[(peer.ip, peer.port)].seen
  tc.closeFixture()
  let saved = readFile(path)
  let private = fixture(dir, r, private = true)
  await private.restorePeerHistory()
  doAssert private.pendingPeers.len == 0 and private.peerHints.len == 0
  private.historyDirty = true
  await private.savePeerHistory()
  doAssert readFile(path) == saved
  private.closeFixture()
  let magnet = newMagnetClient(tc.metainfo.info.infoHash, @[], config = tc.config)
  await magnet.restorePeerHistory()
  doAssert magnet.pendingPeers.len == 0 and magnet.peerHints.len == 0
  magnet.stop()
  let banned = fixture(dir, r)
  banned.forgetCachedPeer("203.0.113.8", 5512)
  await banned.restorePeerHistory()
  doAssert banned.pendingPeers.len == 0 and banned.peerHints.len == 0
  banned.closeFixture()
  let stale = fixture(dir, r)
  await stale.restorePeerHistory()
  stale.peerHints[(peer.ip, peer.port)].seen -= PeerHistoryLifetime
  doAssert not stale.historyDialAllowed(peer.ip, peer.port)
  doAssert stale.pendingPeers.len == 0 and stale.peerHints.len == 0
  stale.closeFixture()
  let restored = fixture(dir, r)
  await restored.restorePeerHistory()
  doAssert restored.pendingPeers.len == 1 and restored.peerHints.len == 1
  doAssert restored.peerHints[(peer.ip, peer.port)].seen == timestamp
  restored.forgetCachedPeer("::ffff:203.0.113.8")
  doAssert restored.peerHints.len == 0 and restored.pendingPeers.len == 0
  restored.setPeer(peer.cachedAddr, peer)
  restored.rememberContributor(peer.cachedAddr)
  doAssert restored.peerHints.len == 0
  await restored.savePeerHistory()
  doAssert not fileExists(path)
  restored.closeFixture()
  return true

when defined(testDiskMt) and defined(macosx) and defined(gcAtomicArc):
  proc testScanWorkers(): CpsFuture[bool] {.cps.} =
    let r = newDiskResources(verifyWorkers = 4)
    let permit = r.extraScanWorker()
    doAssert permit != nil and newDiskResources(verifyWorkers = 2).extraScanWorker() == nil
    # Simulate the scanner's base grant and two borrowed workers. The last
    # hash permit must remain available for an incoming download.
    doAssert r.scans.tryAcquire() and r.hashes.tryAcquire()
    doAssert permit(true) and permit(true) and not permit(true)
    doAssert r.hashes.tryAcquire()
    let scanWaiter = r.scans.acquire()
    let hashWaiter = r.hashes.acquire()
    doAssert not scanWaiter.finished and not hashWaiter.finished
    let ready = waitAll([scanWaiter, hashWaiter])
    await spawnBlocking(proc() {.gcsafe.} = discard permit(false))
    await ready
    scanWaiter.read()
    hashWaiter.read()
    # A FIFO handoff must win over the next batch from the same scanner.
    doAssert not permit(true)
    r.scans.release()
    doAssert not permit(true) and r.scans.availablePermits == 1
    r.hashes.release()
    r.hashes.release()
    discard permit(false)
    r.scans.release()
    r.hashes.release()
    doAssert r.diskResourceStats().scanning == 0 and r.diskResourceStats().verifying == 0
    return true

proc testLifecycle(dir: string, listener: TcpListener): CpsFuture[bool] {.cps.} =
  let r = newDiskResources(verifyWorkers = 2, writeWorkers = 1)
  let config = ClientConfig(downloadDir: dir, sharedDisk: r, peerCacheDir: dir / "Peers",
    sharedListener: listener, sharedNatMgr: NatManager(), maxPeers: 4)
  let tc = newTorrentClient(TorrentMetainfo(info: metadata()), config)
  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted and tc.initialCheckComplete
  await lock(tc.mtx)
  tc.queue(0)
  unlock(tc.mtx)
  await tc.drainDisk()
  doAssert tc.pieceMgr.verifiedCount == 1
  tc.stop()
  await running
  let resumed = newTorrentClient(TorrentMetainfo(info: metadata()), config)
  let again = resumed.start()
  let restarted = await resumed.events.recv()
  doAssert restarted.kind == cekStarted and resumed.pieceMgr.verifiedCount == 1
  resumed.stop()
  await again
  let stats = r.diskResourceStats()
  doAssert stats.verifying == 0 and stats.scanning == 0 and stats.writing == 0
  doAssert stats.cacheBytes == 0 and not dirExists(config.peerCacheDir)
  return true

when defined(testDiskMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 3)
else:
  let loop = getEventLoop()
let directory = createTempDir("cps-resource-", "")
try:
  testCache()
  testReadLocality()
  testMultiWindow()
  when defined(testDiskMt):
    when defined(macosx) and defined(gcAtomicArc):
      doAssert runCps(withTimeout(testScanWorkers(), 10000))
      echo "PASS: scan helpers preserve download capacity and yield to queued work"
    doAssert runCps(withTimeout(testConcurrentCache(), 15000))
    echo "PASS: concurrent owner isolation, cache eviction and invalidation on three pool threads"
  testFifo()
  testPendingFifo()
  when defined(benchmarkDiskResources):
    let localCache = benchCache(false)
    let sharedCache = benchCache(true)
    doAssert sharedCache.readBytes < localCache.readBytes
    doAssert sharedCache.misses < localCache.misses
  testHistoryFormat()
  doAssert runCps(withTimeout(testPendingInterrupt(directory / "pending"), 15000))
  echo "PASS: queued transfer stop, recheck, cancellation and write failure release bytes"
  doAssert runCps(withTimeout(testPendingBurst(directory / "oversize", 1, 8, 3), 15000))
  echo "PASS: eight simultaneous transfers progress one oversized piece at a time"
  when defined(benchmarkDiskResources):
    for (label, budget) in [("wide", high(int)), ("bounded", 4 * PieceBytes), ("serial", 1)]:
      doAssert runCps(withTimeout(testPendingBurst(directory / label, budget, 8, 24, false), 30000))
  doAssert runCps(withTimeout(testInterrupted(directory / "stops"), 15000))
  echo "PASS: waiting hashes, batches and scans stop cleanly and failed scans refund slots"
  doAssert runCps(withTimeout(testShared(directory / "shared"), 30000))
  echo "PASS: shared pipeline, cached uploads, recheck and idle cleanup"
  doAssert runCps(withTimeout(testPeers(directory / "history"), 10000))
  echo "PASS: verified contacts only, no private or unresolved magnets, restart and forget"
  let listener = tcpListen("127.0.0.1", 0)
  defer: listener.close()
  doAssert runCps(withTimeout(testWebPending(directory / "web", listener), 15000))
  echo "PASS: loopback web seeds obey capacity for regular and padded pieces and pause"
  doAssert runCps(withTimeout(testLifecycle(directory / "lifecycle", listener), 15000))
  echo "PASS: full startup, verified commit, stop and reopen on shared resources"
finally:
  when defined(testDiskMt): shutdownMtRuntime(loop)
  removeDir(directory)
