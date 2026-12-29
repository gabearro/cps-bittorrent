## Exercise delivery windows, disk pressure, sampling and playback on the
## real request queues. Loopback labels only, no sockets or payload files.
include cps/bittorrent/client

proc finish(f: CpsVoidFuture) =
  runCps(f)
  f.read()

proc clientFixture(count = 64): TorrentClient =
  let total = BlockSize * count
  let info = TorrentInfo(name: "demo", totalLength: total, pieceLength: BlockSize,
    files: @[FileEntry(path: "intro", length: BlockSize div 2),
             FileEntry(path: "movie", length: total - BlockSize * 2),
             FileEntry(path: "credits", length: BlockSize * 3 div 2)],
    pieces: repeat('x', count * 20))
  result = newTorrentClient(TorrentMetainfo(info: info))
  result.state = csDownloading

proc source(tc: TorrentClient, port, cap: int): PeerConn =
  result = newPeerConn("127.0.0.1", port.uint16, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  result.state = psActive
  result.peerChoking = false
  result.extensions.reqq = cap
  result.peerBitfield = newBitfield(tc.pieceMgr.totalPieces)
  for pi in 0 ..< tc.pieceMgr.totalPieces: result.peerBitfield.setPiece(pi)
  tc.setPeer(result.cachedAddr, result)

discard getEventLoop()

block coldBudget:
  let tc = clientFixture(512) # 8 MiB
  let p = tc.source(5000, 64)
  tc.connectedPeerCount = 4
  doAssert tc.requestTarget(p) == 16
  tc.connectedPeerCount = 16
  doAssert tc.requestTarget(p) == 8
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 8
  p.requestDepth = 48
  doAssert tc.requestTarget(p) == 48
  p.extensions.reqq = 3
  doAssert tc.requestTarget(p) == 3
  let large = clientFixture(4096)
  large.connectedPeerCount = 16
  doAssert large.requestTarget(large.source(5001, 64)) == 16
  echo "PASS: small swarms reserve work for later sources without clipping a measured depth"

block target:
  let tc = clientFixture(1024)
  let p = tc.source(5001, 2000)
  doAssert tc.requestTarget(p) == 16
  tc.connectedPeerCount = 64
  doAssert tc.requestTarget(p) == 8
  p.startDeliveryWindow(100.0)
  for n in 1..5: p.recordDelivery(100.0 + n.float * 0.051)
  doAssert tc.requestTarget(p) in 10..14
  p.startDeliveryWindow(3000.0) # Long idle time must not dilute active rates.
  for n in 1..1000: p.recordDelivery(3000.0 + n.float * 0.0004)
  doAssert tc.requestTarget(p) == MaxPendingRequests
  p.extensions.reqq = 80
  doAssert tc.requestTarget(p) == 80
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  tc.disk.maxPiece = BlockSize
  tc.disk.jobs.add(DiskPiece())
  tc.disk.stats.queueBytes = 2 * BlockSize
  doAssert tc.storagePressure == 0.5 and tc.requestTarget(p) == 40
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 40
  tc.disk.stats.queueBytes = 4 * BlockSize
  doAssert tc.requestTarget(p) == 0
  let q = tc.source(5002, 20)
  tc.refillPeerQueues()
  doAssert p.pendingRequests == 40 and q.pendingRequests == 0
  tc.disk.jobs.setLen(0)
  tc.disk.stats.queueBytes = 0
  tc.refillPeerQueues()
  doAssert p.pendingRequests == 80 and q.pendingRequests == 8
  let stat = tc.requestStats()
  doAssert stat.pendingRequests == 88 and stat.targetRequests == 88
  let stale = epochTime() - StaleRequestTimeoutSec - 1
  p.requestProgressAt = stale
  tc.disk.jobs.add(DiskPiece())
  tc.disk.stats.queueBytes = 4 * BlockSize
  # Local pressure stops refills but must not turn a remote timeout into
  # a permanent one-slot pipeline.
  doAssert tc.requestTarget(p) == 0
  tc.refreshRequests(epochTime())
  doAssert p.pendingRequests == 0 and p.requestDepth == 40
  tc.disk.jobs.setLen(0)
  tc.disk.stats.queueBytes = 0
  q.requestRetryAt = 0
  let first = q.activeRequests[0]
  finish(tc.handlePeerEvent(PeerEvent(kind: pekRejectRequest, peerAddr: q.cachedAddr,
    reqIndex: first.pieceIdx.uint32, reqBegin: first.offset.uint32, reqLength: BlockSize)))
  doAssert q.requestDepth == 4 and q.requestRetryAt > 0
  q.reduceRequestDepth(2)
  doAssert tc.requestTarget(q) == 1
  for i in 0..30:
    let start = 10_000.0 + i.float * 0.01
    q.startDeliveryWindow(start)
    q.recordDelivery(start + 0.005)
  doAssert tc.requestTarget(q) == 20
  echo "PASS: adaptive depth, pressure pause, remote cap and cooldown feedback"

block bandwidthContention:
  let tc = clientFixture(1024)
  let p = tc.source(5023, 512)
  let app = newBandwidthLimiter(downloadBps = 2 * 1024 * 1024, percent = 100)
  p.bandwidthLimiter = newTransferLimiter(app, weight = 1)
  p.requestDepth = 256
  # 120 KiB/s of a shared 2 MiB/s budget with a fast remote peer.
  doAssert p.bandwidthLimiter.effectiveRate(Download) == 2 * 1024 * 1024
  for i in 1 .. 4: p.recordDownloadWait(16 / 120)
  doAssert tc.requestTarget(p) == 12 and tc.networkTarget(p) == 256
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 12
  p.extensions.reqq = 5
  doAssert tc.requestTarget(p) == 5
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 12  # No spurious CANCEL on a smaller allowance.
  p.extensions.reqq = 512
  p.recordDownloadWait(2.0)
  doAssert tc.requestTarget(p) == 8
  for i in 1 .. 8: p.recordDownloadWait(0)
  doAssert tc.requestTarget(p) == 256 and p.requestDepth == 256
  for i in 1 .. 8: p.recordDownloadWait(0.000001)
  doAssert tc.requestTarget(p) == 256
  echo "PASS: measured per-peer bandwidth limits backlog without reducing learned network depth"

block coldDelivery:
  let tc = clientFixture(1024)
  let p = tc.source(5021, 2000)
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 16
  # A slow FIFO seed can drain the initial queue before a native media
  # request times out. A peer cap always wins over a measured increase.
  p.startDeliveryWindow(100.0)
  for i in 1..4: p.recordDelivery(100.0 + i.float * 0.18)
  doAssert tc.requestTarget(p) in 4..6
  let fast = tc.source(5022, 128)
  fast.startDeliveryWindow(100.0)
  for i in 1..64:
    fast.recordDelivery(100.0 + i.float * 0.0005)
    if i < 16: doAssert tc.requestTarget(fast) == 16
    elif i < 32: doAssert tc.requestTarget(fast) == 32
    elif i < 64: doAssert tc.requestTarget(fast) == 64
  doAssert tc.requestTarget(fast) == 128
  fast.extensions.reqq = 4
  doAssert tc.requestTarget(fast) == 4
  echo "PASS: bounded cold requests and fast delivery ramp before the first full sample"

block spacing:
  let tc = clientFixture()
  doAssert tc.sampleSpacing == 32
  for i in 1..5:
    tc.requestMetrics.sampleRequests += 24
    tc.adaptSampling()
  doAssert tc.sampleSpacing == 256
  for i in 1..4:
    tc.requestMetrics.sampleRequests += 24
    tc.pieceMgr.sampledVerified += 6
    tc.requestMetrics.sampledBytes += BlockSize * 24
    tc.requestMetrics.duplicateBytes += BlockSize * 24
    tc.peerBlockBytes += BlockSize * 1024
    tc.adaptSampling()
  doAssert tc.sampleSpacing == 32
  tc.requestMetrics.sampleRequests += 24
  tc.pieceMgr.sampledVerified += 8
  tc.requestMetrics.sampledBytes += BlockSize * 24
  tc.requestMetrics.duplicateBytes += BlockSize * 24
  tc.peerBlockBytes += BlockSize * 96
  tc.adaptSampling()
  doAssert tc.sampleSpacing == 64
  echo "PASS: sampling backs off on low benefit or high duplicate cost and recovers"

block boundaries:
  let tc = clientFixture()
  let pm = tc.pieceMgr
  finish(tc.setPlaybackWindow(1, 100, 2 * BlockSize))
  doAssert tc.playbackWindow.active and tc.playbackWindow.readyBytes == 0
  pm.restoreVerifiedPiece(0)
  pm.restoreVerifiedPiece(2)
  doAssert tc.playbackWindow.readyBytes == BlockSize div 2 - 100
  doAssert pm.receiveBlock(1, 0, repeat('a', BlockSize))
  pm.markOptimistic(1)
  doAssert tc.playbackWindow.readyBytes == BlockSize div 2 - 100
  pm.applyVerification(1, true)
  doAssert tc.playbackWindow.readyBytes == 2 * BlockSize
  pm.resetPiece(0)
  doAssert tc.playbackWindow.readyBytes == 0
  finish(tc.setPlaybackWindow(1, BlockSize * 62 - 9, high(int64)))
  doAssert tc.playbackWindow.length == 9
  var rejected = false
  try: finish(tc.setPlaybackWindow(1, BlockSize * 62, 42))
  except ValueError: rejected = true
  doAssert rejected and tc.playbackWindow.length == 9
  finish(tc.setFilePriority(1, "skip"))
  doAssert not tc.playbackWindow.active
  rejected = false
  try: finish(tc.setPlaybackWindow(1, 0, 42))
  except ValueError: rejected = true
  doAssert rejected
  finish(tc.clearPlaybackWindow())
  echo "PASS: playback clips shared boundaries, exposes only committed bytes and rejects skipped files"

block seek:
  let tc = clientFixture()
  tc.filePriorities[1] = "sequential"
  tc.buildSelectedPiecesMask()
  let p = tc.source(5010, 8)
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 8 and p.activeRequests[0].pieceIdx == 0
  finish(tc.setPlaybackWindow(1, 32 * BlockSize, 8 * BlockSize, BlockSize))
  doAssert p.pendingRequests == 8 and tc.pieceMgr.raceTracker.raced.len == 8
  doAssert tc.pieceRequests(32).peers == @[p.cachedAddr]
  doAssert tc.pieceRequests(33).requestCount == 1
  doAssert tc.pieceRequests(34).requestCount == 0
  doAssert tc.playbackDue(34, tc.playback.started)
  doAssert not tc.playbackDue(35, tc.playback.started)
  doAssert tc.playbackDue(35, tc.playback.started + 1)
  let before = p.activeRequests
  finish(tc.setPlaybackWindow(1, 32 * BlockSize + 1, 8 * BlockSize, BlockSize))
  doAssert p.activeRequests == before
  finish(tc.clearPlaybackWindow())
  doAssert not tc.playbackWindow.active and tc.filePriorities[1] == "sequential"
  echo "PASS: seek preempts a bounded tail, overlapping updates keep requests and ordinary priorities"

block fair:
  let tc = clientFixture()
  finish(tc.setPlaybackWindow(1, 8 * BlockSize, 32 * BlockSize, 100 * BlockSize))
  let p = tc.source(5020, 1)
  for i in 0..7:
    tc.requestBlocks(p)
    doAssert p.pendingRequests == 1
    let pi = p.activeRequests[0].pieceIdx
    if i mod 4 == 3: doAssert not tc.inPlayback(pi)
    else: doAssert pi == 8 + i - i div 4
    discard tc.releaseRequests(p, p.cachedAddr)
    tc.pieceMgr.restoreVerifiedPiece(pi)
    let detail = tc.pieceRequests(pi)
    doAssert detail.receivedBlocks == 1 and detail.totalBlocks == 1 and detail.peers.len == 0
  for i in 0..3:
    let pi = tc.reserveWebPiece()
    doAssert tc.inPlayback(pi) == (i != 3)
    tc.pieceMgr.restoreVerifiedPiece(pi)
  p.peerChoking = true
  p.allowedFastSet = @[49'u32]
  tc.requestBlocks(p)
  doAssert p.activeRequests == @[(49, 0)]
  echo "PASS: reqq 1 and web seeds retain background service, allowed-fast restrictions survive playback"

block sequentialPlayback:
  let info = TorrentInfo(name: "demo", totalLength: 64 * BlockSize,
    pieceLength: BlockSize, pieces: repeat('x', 64 * 20),
    files: @[FileEntry(path: "movie", length: 48 * BlockSize),
             FileEntry(path: "other", length: 16 * BlockSize)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = csDownloading
  tc.filePriorities[0] = "sequential"
  tc.buildSelectedPiecesMask()
  finish(tc.setPlaybackWindow(0, 16 * BlockSize, 12 * BlockSize))
  let p = tc.source(5021, 4)
  tc.requestBlocks(p)
  doAssert p.activeRequests[0].pieceIdx == 16 and p.activeRequests[3].pieceIdx >= 48
  let limited = tc.source(5022, 4)
  for i in 48..63: limited.peerBitfield.clearPiece(i)
  tc.requestBlocks(limited)
  doAssert limited.pendingRequests == 4 and limited.activeRequests[3].pieceIdx == 0
  for i in 0..3:
    let pi = tc.reserveWebPiece()
    if i == 3: doAssert pi >= 48
    else: doAssert tc.inPlayback(pi)
    tc.pieceMgr.restoreVerifiedPiece(pi)
  echo "PASS: sequential streaming reserves service for other files, then reuses missing capacity"

block races:
  let tc = clientFixture()
  tc.config.raceSlowPeerSec = 20
  finish(tc.setPlaybackWindow(1, 10 * BlockSize, 8 * BlockSize, 100 * BlockSize))
  let owner = tc.source(5030, 4)
  tc.requestBlocks(owner)
  let helper = tc.source(5031, 2)
  tc.refreshRequests(epochTime() + 1.5)
  doAssert helper.activeRequests == @[(10, 0)]
  let d = tc.pieceRequests(10)
  doAssert d.requestCount == 2 and d.peers == @[owner.cachedAddr, helper.cachedAddr]
  let endgame = clientFixture(8)
  let seed = endgame.source(5040, 8)
  endgame.requestBlocks(seed)
  finish(endgame.setPlaybackWindow(1, 3 * BlockSize, 2 * BlockSize))
  let backup = endgame.source(5041, 1)
  endgame.requestBlocks(backup)
  doAssert backup.activeRequests == @[(3, 0)]
  echo "PASS: one early race for imminent playback and endgame duplicates honor playhead order"

include "./streaming_cases.nim.inc"
