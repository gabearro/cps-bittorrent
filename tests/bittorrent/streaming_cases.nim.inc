# Deterministic peer queues and clocks. Include in test_adaptive_scheduler.
proc streamFixture(count, blocks: int, config = defaultConfig()): TorrentClient =
  let length = blocks * BlockSize
  let info = TorrentInfo(name: "demo", totalLength: count * length, pieceLength: length,
    pieces: repeat('x', count * 20), files: @[FileEntry(path: "movie", length: count * length)])
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.state = csDownloading

proc streamPeer(tc: TorrentClient, port, cap: int): PeerConn =
  result = tc.source(port, cap)
  result.amInterested = true
  result.remotePeerId[0] = byte(port and 255)

proc command(p: PeerConn, kind: MessageId, pi, offset: int) =
  let item = p.commands.tryRecv()
  doAssert item.isSome
  let msg = item.unsafeGet
  doAssert msg.id == kind and msg.reqIndex.int == pi and msg.reqBegin.int == offset

block pieceFirst:
  let tc = streamFixture(8, 4)
  let a = tc.streamPeer(6200, 3)
  let b = tc.streamPeer(6201, 3)
  let unavailable = tc.streamPeer(6202, 8)
  unavailable.peerChoking = true
  unavailable.allowedFastSet.add(2)
  let penalized = tc.streamPeer(6203, 8)
  penalized.requestRetryAt = epochTime() + 1
  let uninterested = tc.source(6204, 8)
  finish(tc.setStreamingWindow(0, 8 * BlockSize, 12 * BlockSize, 2 * BlockSize))
  doAssert tc.playbackWindow.streaming and tc.playbackWindow.readyBytes == 0
  doAssert tc.pieceDeadline(3) == tc.playback.started + 2.0
  doAssert a.activeRequests == @[(2, 0), (2, 2 * BlockSize), (3, 0)]
  doAssert b.activeRequests == @[(2, BlockSize), (2, 3 * BlockSize), (3, BlockSize)]
  doAssert unavailable.pendingRequests == 0 and penalized.pendingRequests == 0
  doAssert uninterested.pendingRequests == 0 and tc.reserveWebPiece() == 3
  for i in 0 .. 2:
    a.command(msgRequest, 2 + i div 2, (2 * i mod 4) * BlockSize)
    b.command(msgRequest, 2 + i div 2, ((2 * i + 1) mod 4) * BlockSize)
  doAssert a.commands.isEmpty and b.commands.isEmpty
  echo "PASS: streaming dispatches real REQUESTs in deadline order, re-ranking after every block"

block estimatedQueues:
  let tc = streamFixture(32, 1)
  let slow = tc.streamPeer(6210, 16)
  let fast = tc.streamPeer(6211, 16)
  slow.startDeliveryWindow(100)
  slow.recordDelivery(101)
  fast.startDeliveryWindow(100)
  fast.recordDelivery(100.25)
  slow.requestDepth = 16
  fast.requestDepth = 16
  # The observed peak is the fallback after 30 seconds idle.
  doAssert slow.streamRate(200) == BlockSize.float and fast.streamRate(200) == 4.0 * BlockSize.float
  finish(tc.setStreamingWindow(0, 0, high(int64)))
  doAssert slow.activeRequests == @[(1, 0), (6, 0), (11, 0)]
  doAssert fast.pendingRequests == 9 and fast.activeRequests[0] == (0, 0)
  doAssert tc.pieceRequests(12).requestCount == 0
  tc.refillPeerQueues()
  doAssert tc.pieceRequests(12).requestCount == 0
  let fresh = tc.streamPeer(6212, 16)
  fresh.unchokedAt = epochTime()
  let pool = tc.streamSources(epochTime(), false)
  doAssert pool.len == 1 and pool[0].rate == 2.5 * BlockSize.float
  tc.requestBlocks(fresh)
  doAssert fresh.pendingRequests == 6 and fresh.activeRequests[0] == (12, 0)
  echo "PASS: streaming bounds queues by time, with a busy-source average for cold peers"

block rareSource:
  let tc = streamFixture(4, 1)
  var peers: seq[PeerConn]
  for i in 0 .. 9:
    let p = tc.streamPeer(6220 + i, 4)
    if i < 9: p.peerBitfield.clearPiece(0)
    p.peerBitfield.clearPiece(1)
    peers.add(p)
  finish(tc.setStreamingWindow(0, 0, high(int64)))
  doAssert peers[9].activeRequests == @[(0, 0)]
  doAssert tc.pieceRequests(1).requestCount == 0 and tc.pieceRequests(2).requestCount == 1
  doAssert tc.pieceRequests(3).requestCount == 1
  peers[0].peerBitfield.setPiece(1)
  tc.requestBlocks(peers[0])
  doAssert tc.pieceRequests(1).peers == @[peers[0].cachedAddr]
  echo "PASS: a rare deadline can use a reserve source and unavailable pieces do not block later work"

block streamRaces:
  var cfg = defaultConfig()
  cfg.enableOptimisticVerification = true
  cfg.optimisticMinAgreeBlocks = 1
  let tc = streamFixture(1, 4, cfg)
  let pm = tc.pieceMgr
  let original = tc.streamPeer(6230, 8)
  finish(tc.setStreamingWindow(0, 0, high(int64)))
  let t = tc.streamHistory.starts[0]
  let second = tc.streamPeer(6231, 8)
  let third = tc.streamPeer(6232, 8)
  doAssert tc.inEndgame and tc.reserveWebPiece() == -1
  tc.refillEndgame()
  tc.refillPeerQueues()
  tc.requestBlocks(second)
  tc.refreshRequests(t + 1.99)
  doAssert pm.raceTracker.extraOwners == 0
  original.inboxBlocks = 1
  tc.refreshRequests(t + 2.0)
  doAssert pm.raceTracker.extraOwners == 0
  original.inboxBlocks = 0
  tc.refreshRequests(t + 2.01)
  tc.refreshRequests(t + 3.99)
  doAssert pm.raceTracker.extraOwners == 4
  tc.refreshRequests(t + 4)
  tc.refreshRequests(t + 10)
  doAssert pm.raceTracker.extraOwners == 8
  for p in [original, second, third]:
    doAssert p.pendingRequests == 4
    for i in 0 .. 3: doAssert (0, i * BlockSize) in p.activeRequests
    while not p.commands.isEmpty: discard p.commands.tryRecv()
  finish(tc.handlePeerEvent(PeerEvent(kind: pekBlock, peerAddr: second.cachedAddr,
    blockIndex: 0, blockBegin: 0, blockData: repeat('s', BlockSize))))
  doAssert pm.raceTracker.extraOwners == 6
  original.command(msgCancel, 0, 0)
  third.command(msgCancel, 0, 0)
  doAssert pm.getRacingPeers(0, 0).len == 0 and second.commands.isEmpty
  for p in [original, second, third]: doAssert p.outstandingBytes == 3 * BlockSize
  echo "PASS: timed streaming copies obey owner ceilings and cancel every loser, even during endgame"

block learnedTimeout:
  let tc = streamFixture(4, 1)
  tc.streamHistory.starts[1] = 100
  tc.finishStreamPiece(1, 101)
  tc.streamHistory.starts[2] = 101
  tc.finishStreamPiece(2, 104)
  doAssert abs(tc.streamTimeout - 1.3) < 1e-6 # mean 1.2 + 0.5 * deviation 0.2
  let a = tc.streamPeer(6240, 2)
  finish(tc.setStreamingWindow(0, 0, BlockSize))
  let t = tc.streamHistory.starts[0]
  let b = tc.streamPeer(6241, 2)
  tc.refreshRequests(t + 1.29)
  doAssert b.pendingRequests == 0
  tc.config.enableRacing = false
  tc.refreshRequests(t + 1.31)
  doAssert b.pendingRequests == 0
  tc.config.enableRacing = true
  tc.refreshRequests(t + 1.32)
  doAssert b.pendingRequests == 1
  finish(tc.handlePeerEvent(PeerEvent(kind: pekRejectRequest, peerAddr: a.cachedAddr,
    reqIndex: 0, reqBegin: 0, reqLength: BlockSize)))
  doAssert a.pendingRequests == 0 and tc.pieceRequests(0).peers == @[b.cachedAddr]
  echo "PASS: measured assembly time and deviation govern retries, preserving surviving requests"

block streamSeek:
  var cfg = defaultConfig()
  cfg.partialBytes = 4 * BlockSize
  let tc = streamFixture(24, 4, cfg)
  let a = tc.streamPeer(6250, 8)
  let b = tc.streamPeer(6251, 8)
  finish(tc.setStreamingWindow(0, 0, 16 * BlockSize))
  doAssert a.pendingRequests + b.pendingRequests == 8
  doAssert tc.pieceMgr.atPartialLimit(urgent = true)
  finish(tc.setStreamingWindow(0, 40 * BlockSize, 16 * BlockSize))
  doAssert tc.pieceRequests(10).requestCount == 4
  doAssert a.pendingRequests + b.pendingRequests == 8
  let t = tc.streamHistory.starts[10]
  finish(tc.setStreamingWindow(0, 40 * BlockSize + 1, 16 * BlockSize))
  doAssert tc.streamHistory.starts[10] == t and tc.streamHistory.starts.len == 1
  var rejected = false
  try: finish(tc.setStreamingWindow(0, -1, 10))
  except ValueError: rejected = true
  doAssert rejected and tc.playbackWindow.offset == 40 * BlockSize + 1
  finish(tc.setPlaybackWindow(0, 0, 4 * BlockSize))
  doAssert not tc.playbackWindow.streaming and tc.streamHistory.starts.len == 0
  finish(tc.clearPlaybackWindow())
  doAssert not tc.playbackWindow.active
  echo "PASS: streaming seek reclaims a bounded partial slot and preserves timing on normal advances"

block seekNeedsDispatchCapacity:
  # A previous window occupies both the normal and urgent piece slots.
  # Do not tear down either train to make room for work we cannot issue.
  for streaming in [false, true]:
    for diskFull in [false, true]:
      var cfg = defaultConfig()
      cfg.partialBytes = 2 * BlockSize
      let tc = streamFixture(4, 2, cfg)
      let p = tc.streamPeer(6252, 4)
      finish(tc.setStreamingWindow(0, 0, 4 * BlockSize))
      doAssert tc.pieceMgr.atPartialLimit(urgent = true) and p.pendingRequests == 4
      while not p.commands.isEmpty: discard p.commands.tryRecv()
      if diskFull:
        tc.disk = newDiskQueue(2 * BlockSize, 1)
        tc.disk.maxPiece = 2 * BlockSize
        tc.disk.jobs.add(DiskPiece())
        tc.disk.stats.queueBytes = 2 * BlockSize
      else:
        p.extensions.decodeExtHandshake(encodeExtHandshake(newExtensionRegistry(), reqq = 1))
      if streaming: finish(tc.setStreamingWindow(0, 4 * BlockSize, 2 * BlockSize))
      else: finish(tc.setPlaybackWindow(0, 4 * BlockSize, 2 * BlockSize))
      doAssert tc.pieceDeadline(2) > 0 and p.pendingRequests == 4
      doAssert p.commands.isEmpty and tc.pieceMgr.raceTracker.raced.len == 4
      tc.disk = nil
      p.extensions.decodeExtHandshake(encodeExtHandshake(newExtensionRegistry(), reqq = 4))
      if streaming: finish(tc.setStreamingWindow(0, 6 * BlockSize, 2 * BlockSize))
      else: finish(tc.setPlaybackWindow(0, 6 * BlockSize, 2 * BlockSize))
      doAssert tc.pieceRequests(3).requestCount == 2 and p.pendingRequests == 4
  echo "PASS: seeks preserve outstanding work through disk pressure and a reduced request cap"

block disjoint:
  let tc = streamFixture(32, 8)
  let a = tc.streamPeer(6260, 8)
  let b = tc.streamPeer(6261, 8)
  for p in [a, b]: p.peerBitfield.clearPiece(0)
  finish(tc.setStreamingWindow(0, 0, 8 * BlockSize))
  doAssert a.pendingRequests == 0 and b.pendingRequests == 0
  tc.refreshRequests(epochTime())
  doAssert a.pendingRequests == 4 and b.pendingRequests == 4
  a.peerBitfield.setPiece(0)
  tc.requestBlocks(a)
  doAssert tc.pieceRequests(0).requestCount == 4
  tc.refreshRequests(epochTime())
  doAssert a.pendingRequests == 8 and b.pendingRequests == 4
  echo "PASS: an unavailable window allows bounded work only on idle, disjoint sources"

block resumeOrdinary:
  let tc = streamFixture(64, 1)
  let a = tc.streamPeer(6270, 4)
  let b = tc.streamPeer(6271, 4)
  finish(tc.setStreamingWindow(0, 0, BlockSize))
  doAssert a.pendingRequests == 1 and b.pendingRequests == 0
  doAssert a.removeActiveRequest(0, 0)
  tc.unregisterRacer(0, 0, a.cachedAddr)
  var drained: seq[PeerConn]
  doAssert tc.acceptPeerBlock(a, 0, 0, repeat('a', BlockSize), a.requestClock(epochTime()), drained)
  tc.refillAfterBlock(a, drained, 1, 0)
  doAssert a.pendingRequests == 4 and b.pendingRequests == 4
  doAssert not tc.streamHistory.dispatching and tc.playbackWindow.readyBytes == 0
  tc.pieceMgr.applyVerification(0, true)
  doAssert tc.playbackWindow.readyBytes == BlockSize
  echo "PASS: completing read-ahead wakes every queue while playback waits for verification"

block disjointFairness:
  let tc = streamFixture(128, 1)
  let owner = tc.streamPeer(6272, 1)
  finish(tc.setStreamingWindow(0, 0, BlockSize))
  for i in 0 ..< 9: discard tc.streamPeer(6500 + i, 4)
  let other = tc.streamPeer(6550, 4)
  other.peerBitfield.clearPiece(0)
  tc.refreshRequests(epochTime())
  doAssert owner.pendingRequests == 1 and other.pendingRequests == 1
  doAssert other.activeRequests[0].pieceIdx in 1 .. 64
  doAssert tc.pieceMgr.raceTracker.extraOwners == 0
  echo "PASS: idle holders cannot crowd a disjoint source out of bounded background selection"

block preciseCancellation:
  let tc = streamFixture(48, 1)
  let a = tc.streamPeer(6280, 4)
  let b = tc.streamPeer(6281, 4)
  for pi in 0 .. 7:
    let p = if pi < 4: a else: b
    doAssert tc.queueBlock(p, p.cachedAddr, pi, 0, BlockSize)
    p.command(msgRequest, pi, 0)
  finish(tc.setStreamingWindow(0, 20 * BlockSize, BlockSize))
  doAssert tc.pieceRequests(20).requestCount == 1
  doAssert tc.pieceMgr.raceTracker.raced.len == 8 and b.commands.isEmpty
  a.command(msgCancel, 3, 0)
  a.command(msgRequest, 20, 0)
  doAssert a.commands.isEmpty
  echo "PASS: a seek only cancels a background request for a slot that will actually be used"

block admission:
  let tc = clientFixture()
  let p = tc.streamPeer(6290, 8)
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  tc.disk.maxPiece = BlockSize
  tc.disk.jobs.add(DiskPiece())
  tc.disk.stats.queueBytes = 4 * BlockSize
  finish(tc.setStreamingWindow(1, 2 * BlockSize, 10 * BlockSize))
  doAssert p.pendingRequests == 0 and tc.playbackWindow.streaming
  tc.disk.stats.queueBytes = 2 * BlockSize
  tc.refreshRequests(epochTime())
  doAssert p.pendingRequests == 4
  tc.disk.jobs.setLen(0)
  tc.disk.stats.queueBytes = 0
  finish(tc.setFilePriority(1, "skip"))
  doAssert not tc.playbackWindow.active and tc.streamHistory.starts.len == 0
  for req in p.activeRequests: doAssert req.pieceIdx notin 2 .. 12
  var cfg = defaultConfig()
  cfg.shareMode = true
  let shared = streamFixture(16, 4, cfg)
  let seed = shared.streamPeer(6291, 8)
  finish(shared.setStreamingWindow(0, 4 * BlockSize, 4 * BlockSize))
  shared.requestBlocks(seed)
  doAssert seed.pendingRequests == 0 and shared.pieceDeadline(1) == 0
  shared.sharePiece = 1
  shared.requestBlocks(seed)
  doAssert seed.pendingRequests == 4 and shared.pieceRequests(1).requestCount == 0
  echo "PASS: stream selection, disk pressure and share-mode authorization remain authoritative"

block dispatchBudgets:
  let tc = streamFixture(1024, 1)
  for i in 0 ..< 64:
    let p = tc.streamPeer(6300 + i, 16)
    p.requestDepth = 16
  finish(tc.setStreamingWindow(0, 0, high(int64)))
  doAssert tc.pieceMgr.raceTracker.raced.len == StreamBatch
  for pi in 0 ..< StreamBatch: doAssert tc.pieceRequests(pi).requestCount == 1
  tc.refreshRequests(tc.streamHistory.starts[0] + 3)
  doAssert tc.pieceMgr.raceTracker.extraOwners == MaxEndgameBackups
  doAssert tc.pieceMgr.raceTracker.raced.len > StreamBatch
  echo "PASS: a busy swarm caps each dispatch and the total number of duplicate owners"

proc assembleOne(tc: TorrentClient, p: PeerConn, pi: int) =
  # Stop before a disk write so a test can choose verification success,
  # failure or a recheck independently from block arrival.
  doAssert p.removeActiveRequest(pi, 0)
  tc.unregisterRacer(pi, 0, p.cachedAddr)
  var drained: seq[PeerConn]
  doAssert tc.acceptPeerBlock(p, pi, 0, repeat('a', BlockSize), p.requestClock(epochTime()), drained)
  tc.refillAfterBlock(p, drained, 1, 0)

block rollingPriority:
  let tc = streamFixture(4096, 1)
  tc.state = csIdle
  tc.configureFiles(@["stream"])
  var verified = newSeq[bool](4096)
  for pi in 0 ..< 100: verified[pi] = true
  verified[101] = true
  tc.restoreVerifiedPieces(verified)
  tc.state = csDownloading
  let p = tc.streamPeer(6401, 4)
  tc.requestBlocks(p)
  let w = tc.playbackWindow
  doAssert w.automatic and w.streaming and w.fileIndex == 0
  doAssert w.bytesPerSecond == 1024 * 1024 and w.length == 20 * 1024 * 1024
  doAssert w.offset == 100 * BlockSize
  doAssert p.activeRequests == @[(100, 0), (102, 0), (103, 0), (104, 0)]
  tc.assembleOne(p, 100)
  doAssert tc.playbackWindow.offset == 102 * BlockSize and tc.playbackWindow.length == w.length
  doAssert tc.pieceRequests(105).requestCount == 1
  while not p.commands.isEmpty: doAssert p.commands.tryRecv().unsafeGet.id == msgRequest
  finish(tc.finishPiece(100, p.cachedAddr, valid = false, failure = ""))
  doAssert tc.playback.first == 100 and tc.pieceRequests(100).requestCount == 1
  verified[12] = false
  tc.applyRecheck(verified)
  doAssert tc.playback.first == 12 and p.pendingRequests == 0
  tc.refillPeerQueues()
  doAssert p.activeRequests[0] == (12, 0)
  finish(tc.setFilePriority(0, "normal"))
  doAssert not tc.playbackWindow.active and tc.streamPriority.files.len == 0
  echo "PASS: rolling stream skips the verified prefix and gaps, rewinds on failure and recheck"

block priorityOrder:
  let tc = clientFixture()
  let p = tc.streamPeer(6402, 4)
  finish(tc.setFilePriorities(@["stream", "skip", "stream"]))
  doAssert tc.playbackWindow.automatic and tc.playbackWindow.fileIndex == 0
  doAssert tc.playbackWindow.length == BlockSize div 2
  doAssert p.activeRequests == @[(0, 0)]
  tc.assembleOne(p, 0)
  doAssert tc.playbackWindow.fileIndex == 2 and tc.playbackWindow.offset == 0
  doAssert tc.playbackWindow.length == 3 * BlockSize div 2
  doAssert p.activeRequests == @[(62, 0), (63, 0)]
  finish(tc.finishPiece(0, p.cachedAddr, valid = false, failure = ""))
  doAssert tc.playbackWindow.fileIndex == 0 and tc.pieceRequests(0).requestCount == 1
  finish(tc.setPlaybackWindow(2, BlockSize, 10))
  doAssert not tc.playbackWindow.automatic and not tc.playbackWindow.streaming
  finish(tc.setStreamingWindow(2, BlockSize, 20))
  doAssert not tc.playbackWindow.automatic and tc.playbackWindow.streaming
  finish(tc.clearPlaybackWindow())
  doAssert tc.playbackWindow.automatic and tc.playbackWindow.fileIndex == 0
  finish(tc.setFilePriority(0, "skip"))
  doAssert tc.playbackWindow.automatic and tc.playbackWindow.fileIndex == 2
  finish(tc.setFilePriority(2, "sequential"))
  doAssert not tc.playbackWindow.active and tc.sequentialPiecesMask[63]
  echo "PASS: explicit windows override file-order streaming until cleared, including shared boundaries"

block emptyAndSharePriority:
  let info = TorrentInfo(name: "demo", totalLength: BlockSize, pieceLength: BlockSize,
    pieces: repeat('x', 20), files: @[FileEntry(path: "empty", length: 0),
      FileEntry(path: "movie", length: BlockSize)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.configureFiles(@["stream", "stream"])
  doAssert tc.playbackWindow.automatic and tc.playbackWindow.fileIndex == 1
  tc.restoreVerifiedPieces(@[true])
  doAssert not tc.playbackWindow.active
  var cfg = defaultConfig()
  cfg.shareMode = true
  let shared = newTorrentClient(TorrentMetainfo(info: info), cfg)
  shared.configureFiles(@["stream", "stream"])
  doAssert not shared.playbackWindow.active and shared.streamPriority.files.len == 0
  echo "PASS: empty, fully assembled and share-mode files do not create a rolling window"
