## Exercise real queues using deterministic delivery traces, no sockets or files.
include cps/bittorrent/client
import std/[importutils, options]

proc fixture(count = 64, blocks = 1): TorrentClient =
  let total = BlockSize * count * blocks
  let info = TorrentInfo(name: "demo", totalLength: total, pieceLength: blocks * BlockSize,
    pieces: newString(count * 20), files: @[FileEntry(path: "video", length: total)])
  result = newTorrentClient(TorrentMetainfo(info: info))
  result.state = csDownloading

proc source(tc: TorrentClient, port: int, cap = 64, ip = "127.0.0.1"): PeerConn =
  result = newPeerConn(ip, port.uint16, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  result.wasConnected = true
  result.state = psActive
  result.peerChoking = false
  result.amInterested = true
  result.extensions.reqq = cap
  result.peerBitfield = newBitfield(tc.pieceMgr.totalPieces)
  for i in 0 ..< tc.pieceMgr.totalPieces: setPiece(result.peerBitfield, i)
  tc.setPeer(result.cachedAddr, result)
  tc.updateAvailability(result.peerBitfield, true)
  inc tc.connectedPeerCount

proc event(tc: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peer.cachedAddr
  runCps(lock(tc.mtx))
  try:
    let task = tc.handlePeerEvent(move(evt))
    runCps(task)
    task.read()
  finally:
    unlock(tc.mtx)

block suggestionPriority:
  let tc = fixture(128, 2)
  let peer = tc.source(6111, 2)
  tc.availability[11] = 2
  peer.suggestedPieces = @[-1, 128, 11]
  tc.requestBlocks(peer)
  doAssert peer.pendingRequests == 2 and peer.suggestedPieces.len == 0
  for req in peer.activeRequests: doAssert req.pieceIdx != 11
  let partial = fixture(128, 2)
  let source = partial.source(6112, 1)
  doAssert not partial.pieceMgr.receiveBlock(17, 0, newString(BlockSize))
  source.suggestedPieces = @[4]
  partial.requestBlocks(source)
  doAssert source.activeRequests == @[(17, BlockSize)]
  echo "PASS: suggestions cannot displace scarcer pieces or partially received work"

block suggestionBudget:
  let tc = fixture(256)
  let peer = tc.source(6113, 1)
  let other = tc.source(6114, 1)
  let pm = tc.pieceMgr
  for i in 0 ..< 33:
    let p = if i mod 2 == 0: peer else: other
    # Suggest a different piece than the peer's first choice. Repeated
    # HAVEs and changing sources must not replenish the transfer's budget.
    pm.invalidateCandidates()
    let normal = pm.selectForRequests(p.peerBitfield, tc.availability, 1, p.requestCandidates)[0]
    var hint = 0
    while hint == normal or pm.pieces[hint].state != psEmpty: inc hint
    p.suggestedPieces = @[hint]
    tc.requestBlocks(p)
    doAssert p.pendingRequests == 1
    let pi = p.activeRequests[0].pieceIdx
    doAssert pi == (if i mod 16 == 0: hint else: normal)
    discard p.commands.tryRecv()
    doAssert p.removeActiveRequest(pi, 0)
    tc.unregisterRacer(pi, 0, p.cachedAddr)
    doAssert pm.receiveBlock(pi, 0, newString(BlockSize), sample = false)
    pm.applyVerification(pi, true)
    discard pm.getPieceData(pi)
  echo "PASS: equal-rarity hints break at most one tie per sixteen ordinary starts"

block chokedSuggestion:
  let tc = fixture()
  let peer = tc.source(6115, 4)
  peer.peerChoking = true
  peer.allowedFastSet = @[37'u32]
  peer.suggestedPieces = @[8]
  tc.requestBlocks(peer)
  doAssert peer.activeRequests == @[(37, 0)]
  echo "PASS: a choked connection can only request allowed-fast pieces"

block closedWriter:
  let tc = fixture()
  let closing = tc.source(6123)
  let healthy = tc.source(6124)
  closing.commands.close()
  # Peer retirement can overlap a HAVE, while a later peer is still live.
  closing.queueInterest(false)
  doAssert closing.amInterested
  healthy.queueInterest(false)
  doAssert not healthy.amInterested
  doAssert healthy.commands.tryRecv().get.id == msgNotInterested
  echo "PASS: closing one writer does not interrupt another peer's interest updates"

proc trace(peer: PeerConn, latency: float, length = BlockSize) =
  # Same throughput, different propagation times. Sample at the head of
  # the queue, where the service delay is known exactly.
  peer.startDeliveryWindow(1000)
  for i in 0 .. 100:
    let sent = 1000 + i.float / 100
    peer.trackRequest(i, 0, sent)
    peer.dropRequestAt(0, sent + latency)
    peer.recordDelivery(sent + latency, length)

discard getEventLoop()

block utpHaveBatch:
  let tc = fixture(32)
  let peer = tc.source(4810)
  peer.transport = ptUtp
  let tcp = tc.source(4811)
  proc expectHave(p: PeerConn, index: int, startsBatch = false) =
    let m = p.commands.tryRecv().get()
    doAssert m.id == msgHave and m.pieceIndex == index.uint32
    doAssert m.startsHaveBatch == startsBatch
  # A batch cannot delay an unrelated request or an immediately useful
  # HAVE. Buffered availability stays in order across an early flush.
  tc.announcePiece(peer, 0, false)
  tc.announcePiece(tcp, 0, false)
  tcp.expectHave(0)
  doAssert peer.commands.isEmpty and tc.havesPending
  doAssert peer.commands.trySend(requestMsg(1, 0, BlockSize))
  doAssert peer.commands.tryRecv().get().id == msgRequest
  clearPiece(peer.peerBitfield, 1)
  tc.announcePiece(peer, 1, false)
  peer.expectHave(0)
  peer.expectHave(1)
  for i in 2 ..< 2 + HaveBatchLimit: tc.announcePiece(peer, i, false)
  doAssert peer.deferredHaves.len == 0
  for i in 2 ..< 2 + HaveBatchLimit: peer.expectHave(i, i == 2)
  tc.announcePiece(peer, 13, false)
  tc.flushAnnouncements()
  peer.expectHave(13)
  doAssert not tc.havesPending
  tc.announcePiece(peer, 14, false)
  tc.announcePiece(peer, 15, true)
  peer.expectHave(14)
  peer.expectHave(15)
  doAssert peer.commands.isEmpty
  echo "PASS: redundant uTP announcements batch without delaying requests or useful HAVE"

block recheckedAnnouncements:
  let tc = fixture(4)
  let peer = tc.source(4812)
  peer.transport = ptUtp
  tc.restoreVerifiedPieces(@[true, true, false, false])
  tc.announcePiece(peer, 0, false)
  tc.announcePiece(peer, 1, false)
  tc.applyRecheck(@[false, true, false, false])
  tc.flushAnnouncements()
  let notification = peer.commands.tryRecv().get()
  doAssert notification.id == msgHave and notification.pieceIndex == 1
  doAssert peer.commands.isEmpty and peer.deferredHaves.len == 0
  echo "PASS: pending announcements never resurrect a piece lost during recheck"

block ranking:
  # Later sequential pieces displace the weakest retained candidate while
  # ordinary and high-priority candidates continue competing by rarity.
  let tc = fixture(20)
  let peer = tc.source(4900)
  var high, sequential = newSeq[bool](20)
  for i in [3, 4]: high[i] = true
  for i in [5, 6, 18]: sequential[i] = true
  for i in 0 ..< 20: tc.availability[i] = 20 - i
  let order = @[5, 6, 18, 4, 3, 19, 17, 16, 15, 14, 13, 12]
  for slots in 1 .. order.len:
    let batch = tc.pieceMgr.selectPieces(peer.peerBitfield, tc.availability, slots,
      highPriority = high, sequential = sequential)
    doAssert batch == order[0 ..< slots]
  echo "PASS: sequential arrivals displace lower ranks across all batch sizes"

block cachedRefills:
  let tc = fixture(1024, 8)
  let pm = tc.pieceMgr
  let p = tc.source(4901, 4)
  # Distinct ranks let us compare with the full picker exactly.
  for i in 0 ..< pm.totalPieces: tc.availability[i] = i + 2
  proc check(slots: int): seq[int] =
    let order = pm.selectPieces(p.peerBitfield, tc.availability, slots)
    var free = 0
    for i in order:
      result.add(i)
      free += pm.pieces[i].unrequestedBlockCount
      if free >= slots: break
    let selected = pm.selectForRequests(p.peerBitfield, tc.availability, slots,
                                        p.requestCandidates)
    doAssert selected.len >= result.len and selected[0 ..< result.len] == result
  for i in 0 ..< 70:
    doAssert check(4) == @[i]
    for j in 0 ..< 8: pm.markBlockRequested(i, j * BlockSize)
  # Reopened pieces outside the current prefix must not be starved.
  pm.cancelBlockRequest(0, 0)
  doAssert check(4) == @[0, 70]
  pm.markBlockRequested(0, 0)
  pm.resetPiece(2)
  doAssert check(4) == @[2]
  # A single partial can straddle a refill. Include it once whether it
  # came from the cached prefix or arrived from a different source.
  doAssert not pm.receiveBlock(2, 0, newString(BlockSize))
  doAssert check(8) == @[2, 70]
  pm.resetPiece(2)
  doAssert check(4) == @[2]
  doAssert not pm.receiveBlock(900, 0, newString(BlockSize))
  doAssert check(8) == @[900, 2]
  pm.resetPiece(900)
  # New partials move ahead of empty pieces even when they were never
  # ranked. Re-evaluate the order as their byte counts change.
  for i in [900, 901]:
    doAssert not pm.receiveBlock(i, 0, newString(BlockSize))
  doAssert check(4) == @[900]
  doAssert not pm.receiveBlock(901, BlockSize, newString(BlockSize))
  doAssert check(4) == @[901] and check(8) == @[901, 900]
  pm.resetPiece(901)
  pm.resetPiece(900)
  p.peerBitfield.clearPiece(888)
  tc.availability[888] = 0
  doAssert check(4) == @[2]
  tc.event(p, PeerEvent(kind: pekHave, haveIndex: 888))
  doAssert p.pendingRequests == 4
  for req in p.activeRequests: doAssert req.pieceIdx == 888
  discard tc.releaseRequests(p, p.cachedAddr)
  tc.event(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
                        extPayload: encodeLtDonthave(888)))
  doAssert check(4) == @[2]
  tc.filePriorities[0] = "sequential"
  tc.buildSelectedPiecesMask()
  tc.requestBlocks(p)
  for req in p.activeRequests: doAssert req.pieceIdx == 2
  echo "PASS: live refills preserve rarity, partials, reopened requests and HAVE changes"

block pipeline:
  let tc = fixture()
  let local = tc.source(5001)
  let distant = tc.source(5002)
  doAssert tc.peerScheduling(local).score == 50 and tc.peerScheduling(local).responseMs == 0
  local.trace(0.02)
  distant.trace(0.18)
  let a = tc.peerScheduling(local)
  let b = tc.peerScheduling(distant)
  doAssert a.completed == 101 and b.completed == 101
  doAssert a.responseMs == 20 and b.responseMs == 180
  doAssert a.target == 24 and b.target == 47 and a.score > b.score
  doAssert a.bytesPerSecond == 100 * BlockSize and a.reliability == 1
  # 100 ms of known service time on top of the original 20 ms flight.
  # The response statistic includes the queue, future targets must not.
  for i in 0 .. 10: local.trackRequest(i, 0, 1002)
  local.dropRequestAt(10, 1002.12)
  doAssert tc.peerScheduling(local).responseMs > 20
  doAssert abs(local.deliveryEstimate - 0.13) < 0.001
  local.forgetRequests()
  let small = tc.source(5003, 5)
  small.trace(0.02, 4096)
  doAssert tc.peerScheduling(small).bytesPerSecond == 409600
  doAssert tc.peerScheduling(small).target == 5 and tc.peerScheduling(small).score < a.score
  small.peerChoking = true
  doAssert tc.peerScheduling(small).target == 0
  small.allowedFastSet = @[1'u32]
  doAssert tc.peerScheduling(small).target == 1
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  tc.disk.maxPiece = BlockSize
  tc.disk.jobs.add(DiskPiece())
  tc.disk.stats.queueBytes = 2 * BlockSize
  doAssert tc.peerScheduling(distant).target == 23
  echo "PASS: measured flight time, useful bytes, reqq, allowed-fast and disk pressure"

block delayedBurst:
  let tc = fixture()
  let p = tc.source(5050, 128)
  let first = 1000.6
  p.startDeliveryWindow(1000)
  for i in 0 ..< 16: p.trackRequest(i, 0, 1000)
  for i in 0 ..< 16:
    let arrival = first + i.float * 0.001
    p.dropRequestAt(0, arrival)
    p.recordDelivery(arrival)
    doAssert tc.requestTarget(p) >= 16
  doAssert tc.requestTarget(p) == 32
  echo "PASS: propagation delay does not collapse a fast delivery train"

block measuredStartup:
  privateAccess(PeerConn)
  let tc = fixture()
  proc initial(port, cap: int, step: float, paced = 0, bytes = BlockSize): PeerConn =
    let p = tc.source(port, cap)
    p.pacedDepth = paced
    p.startDeliveryWindow(1000)
    for i in 0 ..< 16: p.trackRequest(i, 0, 1000, bytes)
    for i in 0 ..< 16:
      let at = 1000.12 + i.float * step
      doAssert p.removeActiveRequest(i, 0, at)
      p.recordDelivery(at, bytes)
      if (i + 1) mod 4 == 0:
        for j in 0 ..< 4: p.trackRequest(16 + i + j, 0, at, bytes)
    result = p
  let fast = initial(5201, 512, 0.001)
  doAssert tc.requestTarget(fast) in 128 .. 192
  doAssert fast.probeUntil > fast.lastDelivery and fast.probeUntil <= fast.lastDelivery + 1.5
  doAssert fast.deliveryStats(1).bytesPerSecond == 0  # No fabricated throughput.
  fast.reduceRequestDepth(64)
  doAssert fast.probeUntil == 0 and tc.requestTarget(fast) == 32
  doAssert tc.requestTarget(initial(5202, 20, 0.001)) == 20
  doAssert initial(5203, 512, 0.0).probeUntil == 0   # A single coalesced read.
  doAssert initial(5204, 512, 0.001, paced = 16).probeUntil == 0
  doAssert initial(5205, 512, 0.001, bytes = 1024).probeUntil == 0
  doAssert initial(5206, 512, 0.006).probeUntil == 0
  echo "PASS: startup probe uses timed full-block deliveries and honors caps, pacing and backoff"

block refillHeadroom:
  privateAccess(PeerConn)
  let tc = fixture()
  let p = tc.source(5207, 250)
  p.blocksPerSecond = 2048
  p.flightDelay = 0.12
  p.requestDelay = 0.12
  p.responseDelay = 0.12
  p.pendingRequests = 249
  doAssert not p.refillDue(250)
  p.pendingRequests = 242
  doAssert p.refillDue(250)
  p.blocksPerSecond = 128
  doAssert not p.refillDue(250)
  p.pendingRequests = 187
  doAssert p.refillDue(250)
  doAssert not p.refillDue(0)
  echo "PASS: tight bandwidth-delay ceilings refill earlier than roomy queues"

block alignedRefills:
  let tc = fixture()
  let p = tc.source(5208, 512)
  for (target, batch) in [(1, 1), (12, 3), (64, 16), (128, 32), (132, 32),
                          (160, 32), (164, 41), (250, 63), (260, 64), (512, 128)]:
    p.pendingRequests = target - batch + 1
    doAssert not p.refillDue(target)
    dec p.pendingRequests
    doAssert p.refillDue(target)
    doAssert batch <= (target + 3) div 4
  echo "PASS: ordinary refills avoid small trailing control writes without delaying requests"

block idleHelperDelay:
  let tc = fixture()
  let p = tc.source(5052)
  p.trace(0.18)
  for i in 0 ..< 20: p.trackRequest(0, i * BlockSize, 1002)
  for i in 0 ..< 100:
    let sent = 1002 + i.float * 0.01
    p.trackRequest(i, 0, sent)
    p.dropRequestAt(20, sent + 0.19)
    p.recordDelivery(sent + 0.19)
  p.forgetRequests()
  doAssert p.deliveryEstimate >= 0.17 and p.deliveryEstimate < 0.24
  echo "PASS: an empty queue cannot erase the measured latency of a distant backup"

block finishingQueues:
  privateAccess(PeerConn)
  let tc = fixture(512)
  let p = tc.source(5053, 128)
  let other = tc.source(5054, 256)
  p.trace(0.18)
  # Earlier work now accounts for most of the response time. Preserve
  # the latency floor while there is plenty of independent work.
  p.flightDelay = 0.01
  p.variation = 0
  doAssert tc.requestTarget(p) == 47
  other.requestDepth = 256
  tc.requestBlocks(other)
  doAssert other.pendingRequests == 256
  doAssert tc.requestTarget(p) in 32 .. 33 and p.requestDepth == 47
  doAssert tc.requestTarget(other) == 256
  tc.playback.window.active = true
  doAssert tc.requestTarget(p) == 47
  tc.playback.window.active = false
  p.variation = 0.2
  doAssert tc.requestTarget(p) == 47
  p.variation = 0
  p.extensions.reqq = 8
  doAssert tc.requestTarget(p) == 8
  p.extensions.reqq = 128
  discard tc.releaseRequests(other, other.cachedAddr)
  doAssert tc.requestTarget(p) == 47
  echo "PASS: finishing queues keep the dominant source, jitter margin and remote ceiling"

block fifoPipeline:
  # Keep the actual request marks, including the depth at enqueue time.
  # One-way service is serialized. Propagation overlaps earlier blocks.
  proc transfer(delay: float, cap: int, step = false, service = 1.0 / 512):
      tuple[steady, depth: int, first16: float] =
    let tc = fixture()
    let p = tc.source(5051, cap)
    var pending: Deque[tuple[index: int, arrival: float]]
    var now = 100.0
    var available = now
    var serial = 0
    while now < 112:
      let target = tc.requestTarget(p)
      doAssert target in 1 .. cap
      if p.refillDue(target):
        let rtt = if step and now < 101: 0.02 else: delay
        while p.pendingRequests < target:
          if p.pendingRequests == 0: p.startDeliveryWindow(now)
          p.trackRequest(serial, 0, now)
          available = max(available, now + rtt) + service
          pending.addLast((serial, available))
          inc serial
      doAssert pending.len == p.pendingRequests and pending.len <= cap
      let reply = pending.popFirst()
      now = reply.arrival
      doAssert p.removeActiveRequest(reply.index, 0, now)
      p.recordDelivery(now)
      if reply.index == 1023: result.first16 = now - 100
      if now >= 106 and now < 112: inc result.steady
    result.depth = tc.requestTarget(p)
  let far = transfer(0.3, 512)
  # The old window settled near nine requests on a 154-block path.
  doAssert far.steady in 3050..3073 and far.first16 > 2.0 and far.first16 < 3.6
  doAssert far.depth in 154 .. 400
  doAssert transfer(0.3, 512, step = true).steady >= 3050
  doAssert transfer(0.1, 64).steady >= 3030
  doAssert transfer(0.3, 512, service = 0.25).depth in 4 .. 8
  let nearby = transfer(0.002, 512, service = 1.0 / 2048)
  doAssert nearby.steady in 12280 .. 12289 and nearby.depth in 64 .. 160
  let tight = transfer(0.12, 250, service = 1.0 / 2048)
  doAssert tight.steady >= 11700 and tight.depth <= 250
  echo "PASS: queued FIFO refills sustain delayed and changing paths within the remote cap"

block timing:
  privateAccess(PeerConn)
  let tc = fixture()
  let p = tc.source(5100)
  p.trackRequest(1, 0, 100)
  p.trackRequest(2, 0, 101)
  p.trackRequest(3, 0, 102)
  doAssert p.removeActiveRequest(1, 0) # Swap the final request to the front.
  p.readWaited = 60
  doAssert p.removeActiveRequest(3, 0, p.requestClock(162.053))
  doAssert p.removeActiveRequest(2, 0)
  let stats = tc.peerScheduling(p)
  doAssert stats.responseMs == 53 and stats.completed == 1 and stats.reliability == 1
  doAssert stats.pending == 0 and p.marks.len == 0
  let busy = fixture(blocks = 2)
  let seed = busy.source(5150, 1)
  doAssert busy.queueBlock(seed, seed.cachedAddr, 0, 0, BlockSize)
  # Stand in for a frame that spent ten seconds in the local inbox.
  let dispatch = seed.requestProgressAt
  seed.forgetRequests()
  seed.trackRequest(0, 0, dispatch - 10)
  busy.event(seed, PeerEvent(kind: pekBlock, blockData: newString(BlockSize),
    blockRequestClock: dispatch - 10 + 0.045, blockReceivedAt: 123.0))
  doAssert busy.peerScheduling(seed).responseMs == 45
  doAssert seed.firstReceivedAt == 123 and seed.recentDownloads[0].receivedAt == 123
  doAssert seed.recentDownloads[0].length == BlockSize
  doAssert seed.requestProgressAt >= dispatch
  echo "PASS: matched request clocks survive reorder, cancellation and local throttling"

proc arrive(tc: TorrentClient, p: PeerConn, index: int, clock: float) =
  tc.event(p, PeerEvent(kind: pekBlock, blockBegin: uint32(index * BlockSize),
    blockData: newString(BlockSize), blockRequestClock: clock))

block arrivalClock:
  privateAccess(PeerConn)
  let start = epochTime() - 2
  proc batch(throttled, queued: float): PeerSchedulingStats =
    let tc = fixture(2, 64)
    let p = tc.source(5151)
    p.readWaited = throttled
    p.readWaitAt = start - queued
    let sent = p.requestClock(start)
    for i in 0 ..< 48:
      doAssert tc.queueBlock(p, p.cachedAddr, 0, i * BlockSize, BlockSize)
    doAssert p.deliveryStart == sent
    p.readWaitAt = 0
    p.inboxBlocks = 33
    for i in 0 .. 32:
      tc.arrive(p, i, sent + 0.125 + i.float / 32)
    doAssert p.inboxBlocks == 0 and p.lastDelivery == sent + 1.125
    let recent = p.recentDownloads()
    doAssert recent.len == RecentPeerBlockCount
    for i, item in recent:
      doAssert item.piece == 0 and item.offset == (32 - i) * BlockSize
      doAssert item.length == BlockSize and item.receivedAt > 0
    doAssert p.requestProgressAt >= sent + 2 + queued
    tc.peerScheduling(p)
  let direct = batch(0, 0)
  let delayed = batch(90, 45)
  doAssert direct == delayed
  doAssert delayed.completed == 33 and delayed.bytesPerSecond == 32 * BlockSize
  doAssert delayed.target == 12 and delayed.pending == 15
  echo "PASS: local budget waits and batched dispatch preserve throughput, BDP and score"

block skippedBlock:
  privateAccess(PeerConn)
  let tc = fixture(1, 12)
  tc.config.enableRacing = false
  tc.pieceMgr.raceTracker.maxRacers = 1
  let p = tc.source(5152, 3)
  let now = epochTime()
  p.readWaited = 60
  p.readWaitAt = now - 40
  doAssert tc.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  p.readWaitAt = now - 2
  for i in 1 .. 2:
    doAssert tc.queueBlock(p, p.cachedAddr, 0, i * BlockSize, BlockSize)
  p.readWaitAt = 0
  tc.arrive(p, 1, p.requestClock(now) - 0.1)
  let rescue = tc.source(5153, 1)
  let before = p.pendingRequests
  while p.commands.len > 0: discard p.commands.tryRecv()
  tc.refreshRequests(now)
  doAssert p.pendingRequests == before - 1 and p.requestRetryAt == now + RequestRetrySec
  doAssert (0, 2 * BlockSize) in p.activeRequests and (0, 0) notin p.activeRequests
  doAssert p.commands.len == 1
  let cancel = p.commands.tryRecv().unsafeGet()
  doAssert cancel.id == msgCancel and cancel.reqIndex == 0 and
    cancel.reqBegin == 0 and cancel.reqLength == BlockSize
  doAssert tc.peerScheduling(p).timedOut == 1 and tc.peerScheduling(p).rejected == 0
  doAssert rescue.activeRequests == @[(0, 0)]
  doAssert tc.pieceMgr.getRacingPeers(0, 0) == @[rescue.cachedAddr]
  let bytes = tc.peerBlockBytes
  tc.arrive(p, 0, p.requestClock(now))
  doAssert tc.peerBlockBytes == bytes and rescue.pendingRequests == 1
  tc.arrive(rescue, 0, now + 0.1)
  doAssert tc.peerBlockBytes == bytes + BlockSize
  doAssert tc.pieceMgr.pieces[0].blockAt(0).state == bsReceived
  echo "PASS: continuous progress cannot hide a skipped block with racing disabled"

block slowQueue:
  privateAccess(PeerConn)
  let tc = fixture(1, 16)
  tc.config.enableRacing = false
  let p = tc.source(5154, 6)
  let now = epochTime()
  let start = now - 75
  p.readWaitAt = start
  for i in 0 ..< 6:
    doAssert tc.queueBlock(p, p.cachedAddr, 0, i * BlockSize, BlockSize)
  p.readWaitAt = 0
  # Three requests ahead of offset 3 take twelve seconds each. Even one
  # subsequent response out of order is within the service allowance.
  for i in 0 .. 2: tc.arrive(p, i, start + 12 * (i + 1).float)
  tc.refreshRequests(now)
  tc.arrive(p, 4, start + 48)
  tc.refreshRequests(now)
  doAssert tc.peerScheduling(p).timedOut == 0
  tc.arrive(p, 5, start + 70)
  p.inboxBlocks = 1
  tc.refreshRequests(now)
  p.inboxBlocks = 0
  p.readWaitAt = now
  tc.refreshRequests(now + 50)
  doAssert tc.peerScheduling(p).timedOut == 0
  p.readWaitAt = 0
  tc.refreshRequests(now)
  doAssert tc.peerScheduling(p).timedOut == 1
  doAssert tc.pieceMgr.pieces[0].blockAt(3).state == bsEmpty
  echo "PASS: slow FIFO service, inbox pressure and bandwidth waits preserve legitimate work"

block skippedRacer:
  privateAccess(PeerConn)
  let tc = fixture(1, 16)
  let p = tc.source(5155, 4)
  let survivor = tc.source(5156, 1)
  let now = epochTime()
  p.readWaited = 20
  for i in 0 ..< 4:
    p.readWaitAt = now - (if i == 0: 80.0 elif i == 1: 70.0 else: 2.0)
    doAssert tc.queueBlock(p, p.cachedAddr, 0, i * BlockSize, BlockSize)
  p.readWaitAt = 0
  doAssert tc.queueBlock(survivor, survivor.cachedAddr, 0, 0, BlockSize)
  tc.arrive(p, 2, p.requestClock(now) - 0.5)
  tc.arrive(p, 3, p.requestClock(now) - 0.1)
  tc.refreshRequests(now)
  tc.refreshRequests(now + 1)
  doAssert tc.peerScheduling(p).timedOut == 1 and (0, BlockSize) in p.activeRequests
  let pm = tc.pieceMgr
  let race = pm.raceTracker.raced[(0, 0)]
  doAssert race.requesters == @[survivor.cachedAddr] and pm.raceTracker.extraOwners == 0
  doAssert abs(survivor.requestClock(now) - race.firstRequestTime - 80) < 0.001
  doAssert pm.pieces[0].blockAt(0).state == bsRequested
  tc.refreshRequests(now + RequestRetrySec)
  doAssert tc.peerScheduling(p).timedOut == 2 and pm.pieces[0].blockAt(1).state == bsEmpty
  echo "PASS: selective expiry preserves other owners and limits recovery to one per cooldown"

block feedback:
  let tc = fixture(blocks = 4)
  let bad = tc.source(5200, 4)
  let slow = tc.source(5201, 4)
  let fast = tc.source(5202, 4)
  slow.trace(0.18)
  fast.trace(0.02)
  doAssert tc.queueBlock(bad, bad.cachedAddr, 0, 0, BlockSize)
  tc.event(bad, PeerEvent(kind: pekRejectRequest, reqLength: 3))
  doAssert tc.peerScheduling(bad).rejected == 0
  tc.event(bad, PeerEvent(kind: pekRejectRequest, reqLength: BlockSize))
  doAssert tc.peerScheduling(bad).rejected == 1 and tc.peerScheduling(bad).target == 0
  doAssert fast.activeRequests == @[(0, 0)] and slow.pendingRequests == 0
  doAssert tc.queueBlock(slow, slow.cachedAddr, 0, 0, BlockSize)
  doAssert tc.pieceMgr.raceTracker.extraOwners == 1
  tc.event(fast, PeerEvent(kind: pekBlock, blockData: repeat('a', BlockSize)))
  tc.event(slow, PeerEvent(kind: pekBlock, blockData: repeat('a', BlockSize)))
  doAssert tc.peerScheduling(fast).completed == 102
  doAssert tc.peerScheduling(slow).completed == 101 and tc.peerScheduling(slow).reliability == 1
  doAssert fast.recentDownloads.len == 1 and slow.recentDownloads.len == 0
  doAssert tc.pieceMgr.raceTracker.extraOwners == 0
  let short = fast.activeRequests[0]
  tc.event(fast, PeerEvent(kind: pekBlock, blockIndex: short.pieceIdx.uint32,
                           blockBegin: short.offset.uint32, blockData: "short"))
  doAssert tc.peerScheduling(fast).completed == 102 and tc.peerScheduling(fast).rejected == 1
  doAssert fast.recentDownloads.len == 1
  let pending = fast.pendingRequests
  doAssert pending > 0
  fast.requestProgressAt = epochTime() - StaleRequestTimeoutSec - 1
  tc.refreshRequests(epochTime())
  doAssert tc.peerScheduling(fast).timedOut == pending and fast.pendingRequests == 0
  echo "PASS: best-source retry, matched responses, malformed blocks and timeouts"

block deadlines:
  let tc = fixture()
  let slow = tc.source(5300, 4)
  let fast = tc.source(5301, 4)
  slow.trace(0.18)
  fast.trace(0.02)
  let offset = 12 * BlockSize + BlockSize div 2
  tc.configurePlayback(PlaybackWindow(active: true, offset: offset,
    length: 10 * BlockSize, bytesPerSecond: BlockSize))
  let first = tc.pieceDeadline(12)
  doAssert first > 0 and tc.pieceDeadline(13) == first + 0.5
  doAssert tc.pieceDeadline(11) == 0 and tc.pieceDeadline(23) == 0
  doAssert tc.pieceRequests(12).peers == @[fast.cachedAddr]
  tc.configurePlayback(PlaybackWindow(active: true, offset: offset,
    length: 12 * BlockSize, bytesPerSecond: BlockSize))
  doAssert tc.pieceDeadline(12) == first
  tc.configurePlayback(PlaybackWindow())
  doAssert tc.pieceDeadline(12) == 0
  echo "PASS: earliest useful source, byte-accurate deadlines and stable read-ahead"

block trailerSeek:
  # The player probes three 64 KiB header chunks followed by the last
  # 64 KiB. Both are inside its initial 20 MiB read-ahead on short clips.
  let tc = fixture(64)
  for pi in 0 ..< 12: tc.pieceMgr.restoreVerifiedPiece(pi)
  let peer = tc.source(5302, 4)
  let span = 20 * 1024 * 1024
  tc.configurePlayback(PlaybackWindow(active: true, length: span))
  doAssert peer.activeRequests == @[(12, 0), (13, 0), (14, 0), (15, 0)]
  # Advancing over verified data should leave the full queue alone.
  tc.configurePlayback(PlaybackWindow(active: true, offset: 8 * BlockSize, length: span))
  doAssert peer.commands.len == 4
  let trailer = PlaybackWindow(active: true, offset: 60 * BlockSize, length: span)
  tc.configurePlayback(trailer)
  doAssert tc.pieceDeadline(12) == 0 and tc.pieceDeadline(60) > 0
  doAssert peer.pendingRequests == 4 and tc.pieceRequests(60).requestCount == 1
  doAssert tc.pieceRequests(15).requestCount == 0 and peer.commands.len == 6
  tc.configurePlayback(trailer)
  tc.configurePlayback(PlaybackWindow())
  doAssert peer.commands.len == 6 and tc.pieceDeadline(60) == 0
  echo "PASS: an in-window seek jumps unverified data without disturbing sequential reads"

block playbackSelection:
  # The trailer shares its only piece with the previous file. Deselecting
  # it clears its own deadline, while both endgame requests remain useful.
  let info = TorrentInfo(name: "demo", totalLength: 4 * BlockSize, pieceLength: BlockSize,
    pieces: newString(80), files: @[FileEntry(path: "video", length: 3 * BlockSize + 1),
                                  FileEntry(path: "trailer", length: BlockSize - 1)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  let trailer = PlaybackWindow(active: true, fileIndex: 1, length: BlockSize)
  tc.configurePlayback(trailer)
  tc.configureFiles(@["normal", "skip"])
  doAssert tc.isSelectedPiece(3) and not tc.playbackWindow.active
  tc.configureFiles(@["normal", "normal"])
  tc.state = csDownloading
  let primary = tc.source(5303, 4)
  tc.requestBlocks(primary)
  doAssert tc.pieceMgr.inEndgame
  let backup = tc.source(5304, 1)
  tc.configurePlayback(trailer)
  doAssert backup.activeRequests == @[(3, 0)] and tc.pieceDeadline(3) > 0
  let update = tc.setFilePriority(1, "skip")
  runCps(update)
  update.read()
  doAssert not tc.playbackWindow.active and tc.pieceDeadline(3) == 0
  doAssert tc.pieceRequests(3).requestCount == 2
  echo "PASS: startup and live file skips clear deadlines but retain shared endgame requests"

block schedulerWake:
  let tc = fixture()
  let normal = tc.waitForRefresh()
  let first = tc.requestWake
  tc.configurePlayback(PlaybackWindow(active: true, offset: BlockSize,
    length: BlockSize, bytesPerSecond: BlockSize))
  doAssert first.finished
  runCps(normal)
  let playing = tc.waitForRefresh()
  let second = tc.requestWake
  doAssert first != second and not second.finished
  tc.stop()
  doAssert second.finished and tc.requestWake == nil
  runCps(playing)
  doAssert tc.waitForRefresh().finished
  echo "PASS: seek and stop wake the live scheduler without waiting for its old timer"

block rescue:
  let tc = fixture()
  tc.configurePlayback(PlaybackWindow(active: true, offset: 10 * BlockSize,
    length: 2 * BlockSize, bytesPerSecond: BlockSize div 4))
  let lead = tc.source(5400, 2)
  let helper = tc.source(5401, 4)
  helper.trace(0.02)
  for pi in 10..11: doAssert tc.queueBlock(lead, lead.cachedAddr, pi, 0, BlockSize)
  for pi in 0..3: doAssert tc.queueBlock(helper, helper.cachedAddr, pi, 0, BlockSize)
  let now = epochTime()
  helper.peerChoking = true
  helper.allowedFastSet = @[11'u32]
  tc.refreshRequests(now + 0.25)
  doAssert tc.pieceRequests(10).requestCount == 1
  helper.allowedFastSet.add(10'u32)
  tc.refreshRequests(now + 0.5)
  doAssert helper.pendingRequests == 4 and helper.activeRequests[^1].pieceIdx == 10
  doAssert tc.pieceRequests(3).requestCount == 0 and tc.pieceRequests(11).requestCount == 1
  tc.refreshRequests(now + 1.0)
  doAssert tc.pieceRequests(10).requestCount == 2 and tc.pieceRequests(11).requestCount == 1
  doAssert tc.peerScheduling(helper).reliability == 1
  echo "PASS: full pipelines can rescue a missed deadline while retaining background slots"

block rareDeadline:
  let tc = fixture()
  tc.configurePlayback(PlaybackWindow(active: true, offset: 10 * BlockSize,
    length: 2 * BlockSize, bytesPerSecond: BlockSize * 10))
  let lead = tc.source(5450, 2)
  let helper = tc.source(5451, 2)
  for pi in 10..11: doAssert tc.queueBlock(lead, lead.cachedAddr, pi, 0, BlockSize)
  helper.peerBitfield.clearPiece(10)
  tc.refreshRequests(epochTime() + 0.5)
  doAssert helper.activeRequests == @[(11, 0)]
  echo "PASS: a rare piece cannot block assistance for the next imminent deadline"

block endgame:
  let tc = fixture(16, 8)
  let seed = tc.source(5500, 128)
  seed.requestDepth = 128
  tc.requestBlocks(seed)
  let pm = tc.pieceMgr
  doAssert seed.pendingRequests == 128 and pm.inEndgame
  for i in 1 .. 16:
    let spare = tc.source(5500 + i, 128)
    if i == 1:
      for j in 1..3: spare.recordRequestFailure()
    tc.requestBlocks(spare)
    if i == 1: doAssert spare.pendingRequests == 1
  doAssert tc.requestStats.pendingRequests == 136 and pm.raceTracker.extraOwners == 8
  for key, race in pm.raceTracker.raced: doAssert race.requesters.len <= 2
  discard tc.releaseRequests(seed, seed.cachedAddr)
  doAssert pm.raceTracker.extraOwners == 0 and pm.raceTracker.raced.len == 8
  tc.releaseTransfers()
  doAssert pm.raceTracker.extraOwners == 0 and pm.raceTracker.raced.len == 0
  echo "PASS: bounded tail duplication across idle sources and clean owner promotion"

block endgameRefills:
  for opt in [false, true]:
    let tc = fixture(1, 8)
    let pm = tc.pieceMgr
    pm.trackAgreement = opt
    tc.config.enableOptimisticVerification = opt
    let first = tc.source(5520, 8)
    let spare = tc.source(5521, 8)
    tc.requestBlocks(first)
    let now = epochTime()
    for i in 0 .. 2: tc.arrive(first, i, now + i.float * 0.01)
    doAssert pm.inEndgame and pm.raceTracker.raced.len == 5
    tc.requestBlocks(spare)
    doAssert spare.activeRequests == @[(0, 3 * BlockSize)]
    # The first seed wins, canceling the backup's last request. The
    # remaining four are still worth racing before verification.
    tc.arrive(first, 3, now + 0.03)
    doAssert pm.raceTracker.raced.len == 4 and spare.pendingRequests == 4
    for i in 4 .. 7:
      doAssert pm.getRacingPeers(0, i * BlockSize) == @[first.cachedAddr, spare.cachedAddr]

  let tc = fixture(8, 4)
  let pm = tc.pieceMgr
  pm.trackAgreement = true
  tc.config.enableOptimisticVerification = true
  let primary = tc.source(5522, 32)
  primary.requestDepth = 32
  primary.remotePeerId[0] = 1
  tc.requestBlocks(primary)
  for i in 1 .. 5:
    let alt = tc.source(5522 + i, 32)
    alt.requestDepth = 32
    alt.remotePeerId[0] = byte(i + 1)
    tc.requestBlocks(alt)
  doAssert pm.raceTracker.raced.len == 32 and pm.raceTracker.extraOwners == 2
  echo "PASS: agreement cannot starve the tail or bypass the endgame duplicate limit"

block allReserved:
  for filtered in [false, true]:
    let tc = fixture(256)
    let pm = tc.pieceMgr
    let count = if filtered: 160 else: 256
    if filtered:
      tc.metainfo.info.files = @[FileEntry(path: "wanted", length: count * BlockSize),
        FileEntry(path: "skipped", length: (256 - count) * BlockSize)]
      tc.filePriorities[1] = "skip"
      tc.buildSelectedPiecesMask()
      doAssert tc.skippedPieceCount == 256 - count
    let slow = tc.source(5556, 256)
    let helper = tc.source(5557, 16)
    for pi in 0 ..< count - 1:
      doAssert tc.queueBlock(slow, slow.cachedAddr, pi, 0, BlockSize)
    doAssert not tc.inEndgame
    tc.requestBlocks(helper)
    doAssert helper.activeRequests == @[(count - 1, 0)] and tc.inEndgame
    tc.requestBlocks(helper)
    doAssert helper.pendingRequests == min(16, 1 + endgameBudget(count))
    for req in helper.activeRequests: doAssert req.pieceIdx < count
    discard tc.releaseRequests(slow, slow.cachedAddr)
    doAssert not tc.inEndgame and pm.raceTracker.extraOwners == 0
  echo "PASS: many reserved pieces permit bounded backups, with and without file selection"

block singleSlotBackup:
  let tc = fixture(1, 8)
  let first = tc.source(5528, 8)
  let spare = tc.source(5529, 1)
  let start = epochTime()
  tc.requestBlocks(first)
  for i in 0 .. 2: tc.arrive(first, i, start + i.float * 0.01)
  tc.requestBlocks(spare)
  for i in 3 .. 6:
    doAssert spare.activeRequests == @[(0, i * BlockSize)]
    tc.arrive(first, i, start + i.float * 0.01)
    doAssert spare.activeRequests == @[(0, (i + 1) * BlockSize)]
    doAssert tc.pieceMgr.raceTracker.extraOwners == 1
  echo "PASS: a one-slot backup follows the final blocks as the tail shrinks"

block fastestBackup:
  let tc = fixture(1, 16)
  let first = tc.source(5550, 16)
  let second = tc.source(5551, 16)
  tc.requestBlocks(first)
  tc.requestBlocks(second)
  doAssert second.activeRequests == @[(0, 0)]
  let fast = tc.source(5552, 16)
  fast.trace(0.02)
  doAssert fast.deliveryEstimate < second.deliveryEstimate
  # A freed slot is precious. Neither a slow winner nor the first
  # eligible peer in table order should keep it ahead of a ready helper.
  let now = epochTime()
  tc.arrive(first, 0, now)
  for i in 1 .. 11:
    doAssert fast.activeRequests == @[(0, i * BlockSize)]
    doAssert tc.pieceMgr.raceTracker.extraOwners == 1
    doAssert second.pendingRequests == 0
    tc.arrive(fast, i, now + i.float / 100)
  doAssert fast.pendingRequests == 4 and second.pendingRequests == 0
  doAssert tc.pieceMgr.raceTracker.extraOwners == 4
  echo "PASS: the fastest eligible helper receives each released backup slot"

block endgamePrefix:
  let tc = fixture(1, 64)
  let lead = tc.source(5530)
  let slow = tc.source(5531)
  let backup = tc.source(5532)
  for i in 0 ..< 64:
    let owner = if i < 17: lead elif i < 59: slow else: backup
    doAssert tc.queueBlock(owner, owner.cachedAddr, 0, i * BlockSize, BlockSize)
  for i in 1 .. 2: backup.recordRequestFailure(timeout = true, expired = 1)
  doAssert backup.deliveryEstimate > 1.5 * lead.deliveryEstimate
  doAssert backup.deliveryEstimate < slow.deliveryEstimate
  tc.requestBlocks(backup)
  doAssert backup.pendingRequests == 6 and backup.activeRequests[^1] == (0, 17 * BlockSize)
  echo "PASS: earlier blocks with faster owners cannot hide an eligible backup"

block busyBackup:
  let tc = fixture(1, 32)
  let first = tc.source(5556, 16)
  let second = tc.source(5557, 16)
  let now = epochTime()
  for i in 0 ..< 32:
    let owner = if i < 16: first else: second
    doAssert tc.queueBlock(owner, owner.cachedAddr, 0, i * BlockSize, BlockSize)
  tc.arrive(first, 0, now + 0.62)
  tc.arrive(second, 16, now + 0.62)
  for p in [first, second]:
    doAssert p.pendingRequests == 15 and p.deliveryEstimate >= SlowQueueSeconds
    tc.requestBlocks(p)
  doAssert tc.pieceMgr.raceTracker.extraOwners == 0
  let helper = tc.source(5558, 16)
  helper.trace(0.02)
  tc.requestBlocks(helper)
  doAssert helper.pendingRequests == MaxEndgameBackups
  doAssert tc.pieceMgr.raceTracker.extraOwners == helper.pendingRequests
  echo "PASS: two long busy queues leave backup slots free for a fast helper"

block delayedTail:
  for mode in 0 .. 3:
    let tc = fixture(1, 64)
    let owner = tc.source(5553, 64)
    let helper = tc.source(5554, 64)
    if mode == 0: owner.trace(0.02)
    owner.requestDepth = 64
    if mode != 1: helper.trace(0.02)
    if mode == 2: helper.recordRequestFailure(timeout = true, expired = 1)
    tc.requestBlocks(owner)
    doAssert owner.pendingRequests == 64 and tc.pieceMgr.inEndgame
    tc.requestBlocks(helper)
    let expected = [4, 4, 1, MaxEndgameBackups][mode]
    doAssert helper.pendingRequests == expected
    doAssert tc.pieceMgr.raceTracker.extraOwners == expected
    let another = tc.source(5555, 64)
    another.trace(0.02)
    tc.requestBlocks(another)
    doAssert tc.pieceMgr.raceTracker.extraOwners <= MaxEndgameBackups
    if mode == 0: doAssert another.pendingRequests == 0
    for key, race in tc.pieceMgr.raceTracker.raced:
      doAssert race.requesters.len <= 2
  echo "PASS: only reliable fast helpers can expand the bounded straggler budget"

block burstHelper:
  privateAccess(PeerConn)
  for parked in [false, true]:
    let tc = fixture(1, 32)
    let owner = tc.source(5558, 32)
    let backup = tc.source(5559, 32)
    let fast = tc.source(5560, 32)
    fast.trace(0.02)
    for i in 0 ..< 30:
      doAssert tc.queueBlock(owner, owner.cachedAddr, 0, i * BlockSize, BlockSize)
    for i in 30 .. 31:
      doAssert tc.queueBlock(fast, fast.cachedAddr, 0, i * BlockSize, BlockSize)
    for i in 0 .. 1:
      doAssert tc.queueBlock(backup, backup.cachedAddr, 0, i * BlockSize, BlockSize)
    # The reader has posted two valid replies that still count against
    # reqq. Only a separate wait for capacity should rule it out.
    fast.inboxBlocks = 2
    let now = epochTime()
    if parked: fast.readWaitAt = now
    tc.arrive(owner, 0, now)
    doAssert tc.pieceMgr.raceTracker.extraOwners == 2
    doAssert fast.pendingRequests == (if parked: 2 else: 3)
    doAssert backup.pendingRequests == (if parked: 2 else: 1)
  echo "PASS: queued responses keep a fast helper eligible until its reader actually blocks"

block cancelledQueue:
  let tc = fixture(100, 8)
  let a = tc.source(5533, 1)
  let b = tc.source(5534, 1)
  for p in [a, b]: doAssert tc.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  tc.arrive(b, 0, epochTime())
  doAssert b.activeRequests == @[(0, BlockSize)]
  doAssert a.activeRequests == @[(0, 2 * BlockSize)]
  doAssert tc.pieceMgr.raceTracker.extraOwners == 0
  doAssert tc.pieceMgr.raceTracker.raced.len == 2
  echo "PASS: canceling a peer's last request wakes it for distinct work after the winner"

block scarceOverlap:
  for mode in ["normal", "sequential", "choked"]:
    let tc = fixture(100, 8)
    let pm = newPieceManager(tc.metainfo.info, partialBytes = 8 * BlockSize)
    tc.pieceMgr = pm
    let slow = tc.source(6125, 8)
    let ready = tc.source(6126, 8)
    for i in 0 .. 7:
      doAssert tc.queueBlock(slow, slow.cachedAddr, 0, i * BlockSize, BlockSize)
    doAssert pm.canOverlapPiece
    tc.availability[88] = 1
    if mode == "sequential":
      tc.sequentialPiecesMask = newSeq[bool](100)
      tc.sequentialPiecesMask[27] = true
    if mode == "choked":
      ready.peerChoking = true
      ready.allowedFastSet = @[108'u32, 0, 7]
    tc.requestBlocks(ready)
    let expected = if mode == "choked": 7 elif mode == "sequential": 27 else: 88
    doAssert ready.pendingRequests == 8
    for req in ready.activeRequests: doAssert req.pieceIdx == expected
  echo "PASS: the spare slot respects rarity, sequential priority and allowed-fast limits"

block blockedPartials:
  let tc = fixture(100, 8)
  let pm = newPieceManager(tc.metainfo.info, partialBytes = 16 * BlockSize)
  tc.pieceMgr = pm
  let a = tc.source(5535, 16)
  let b = tc.source(5536, 8)
  for pi in 0 .. 1:
    for bi in 0 .. 7:
      doAssert tc.queueBlock(a, a.cachedAddr, pi, bi * BlockSize, BlockSize)
  tc.requestBlocks(b)
  doAssert tc.partialWaiters and pm.atPartialLimit and b.pendingRequests == 0
  # Slow but continuous service keeps resetting the peer silence timer.
  let start = epochTime()
  for i in 0 .. 1:
    let at = start + (i + 1).float * 4
    tc.arrive(a, i, at)
    a.requestProgressAt = at
  a.inboxBlocks = 1
  tc.refreshRequests(start + 9)
  a.inboxBlocks = 0
  doAssert b.pendingRequests == 0
  tc.config.enableRacing = false
  tc.refreshRequests(start + 9)
  doAssert b.pendingRequests == 0
  tc.config.enableRacing = true
  tc.refreshRequests(start + 9)
  doAssert b.pendingRequests == 4 and pm.raceTracker.extraOwners == 4
  for req in b.activeRequests: doAssert req.pieceIdx == 0
  tc.refreshRequests(start + 10)
  doAssert pm.raceTracker.extraOwners == 4 and not pm.atPartialLimit(urgent = true)
  doAssert a.requestRetryAt == 0 and tc.peerScheduling(a).timedOut == 0
  echo "PASS: a full partial-piece budget can use a faster peer without another buffer"

block partialAlternatives:
  for hasFirst in [false, true]:
    let tc = fixture(100, 8)
    let pm = newPieceManager(tc.metainfo.info, partialBytes = 16 * BlockSize)
    tc.pieceMgr = pm
    let a = tc.source(5537, 16)
    let b = tc.source(5538, 8)
    if not hasFirst: b.peerBitfield.clearPiece(0)
    for pi in 0 .. 1:
      let done = 7 - pi
      for bi in 0 ..< done:
        doAssert not pm.receiveBlock(pi, bi * BlockSize, newString(BlockSize))
      for bi in done .. 7:
        doAssert tc.queueBlock(a, a.cachedAddr, pi, bi * BlockSize, BlockSize)
    tc.requestBlocks(b)
    doAssert tc.partialWaiters and pm.atPartialLimit
    a.recordRequestFailure(timeout = true, expired = 1)
    let now = epochTime() + 7
    a.requestProgressAt = now - 0.1
    tc.refreshRequests(now)
    doAssert b.pendingRequests in 1 .. 2
    for req in b.activeRequests: doAssert req.pieceIdx == ord(not hasFirst)
  echo "PASS: help the nearest finish that the waiting peer can serve"

proc finishScheduledPiece(tc: TorrentClient, pi: int) =
  # Retire real requests, including their ownership and refill bookkeeping.
  # Keep disk I/O, timers and the network out of this delivery trace.
  let pm = tc.pieceMgr
  for bi in 0 ..< pm.pieces[pi].blockCount:
    let offset = bi * BlockSize
    let owners = pm.getRacingPeers(pi, offset)
    doAssert owners.len == 1
    let p = tc.peers[owners[0]]
    let before = pm.raceTracker.raced.len
    doAssert p.removeActiveRequest(pi, offset)
    tc.unregisterRacer(pi, offset, p.cachedAddr)
    if pm.receiveBlock(pi, offset, newString(BlockSize), sample = false):
      pm.applyVerification(pi, true)
      discard pm.getPieceData(pi)
    tc.refillAfterBlock(p, @[], before, 0)

block constrainedRefills:
  const blocks = 64
  let tc = fixture(100, blocks)
  let pm = newPieceManager(tc.metainfo.info, partialBytes = 2 * blocks * BlockSize)
  tc.pieceMgr = pm
  tc.config.enableRacing = false
  var peers: seq[PeerConn]
  for i in 0 ..< 16:
    let p = tc.source(5800 + i, blocks)
    p.requestDepth = blocks
    p.peerChoking = true
    tc.event(p, PeerEvent(kind: pekUnchoke))
    peers.add(p)
  doAssert peers[0].pendingRequests == blocks and peers[1].pendingRequests == blocks
  doAssert peers[2].pendingRequests == 0 and tc.partialWaiters
  for cycle in 0 ..< 8:
    tc.finishScheduledPiece(peers[cycle].activeRequests[0].pieceIdx)
    doAssert pm.verifiedCount == cycle + 1 and pm.atPartialLimit
    doAssert not pm.atPartialLimit(urgent = true)
    doAssert pm.raceTracker.raced.len == 2 * blocks and pm.raceTracker.extraOwners == 0
    for p in peers:
      doAssert p.pendingRequests in 1 .. tc.requestTarget(p)
      for req in p.activeRequests:
        doAssert pm.getRacingPeers(req.pieceIdx, req.offset) == @[p.cachedAddr]
  echo "PASS: unchoked peers keep getting distinct work through repeated piece releases"

block smallPieceTurns:
  # A release provides only four blocks for twelve identical sources.
  # Drain slots in order so the queues that win one turn move behind the
  # idle queues in the next sort.
  let tc = fixture(100, 4)
  let pm = newPieceManager(tc.metainfo.info, trackAgreement = true,
                           partialBytes = 8 * BlockSize)
  tc.pieceMgr = pm
  tc.config.enableOptimisticVerification = true
  var peers: seq[PeerConn]
  for i in 0 ..< 12:
    let p = tc.source(5840 + i, 4)
    peers.add(p)
    if i < 2:
      for bi in 0 ..< 4:
        doAssert tc.queueBlock(p, p.cachedAddr, i, bi * BlockSize, BlockSize)
    else:
      tc.requestBlocks(p)
  var first = 0
  var second = 1
  var served: HashSet[string]
  for cycle in 1 .. peers.len:
    tc.finishScheduledPiece(first)
    first = second
    for req, info in pm.raceTracker.raced:
      if req.pieceIdx != first:
        second = req.pieceIdx
        served.incl(info.requesters[0])
    doAssert first != second and pm.raceTracker.raced.len == 8
    doAssert tc.sampleCredit == cycle * 4
  doAssert served.len == peers.len
  echo "PASS: small pieces rotate equal sources and retain unique sampling credit"

block constrainedService:
  privateAccess(PeerConn)
  let tc = fixture(100, 64)
  let pm = newPieceManager(tc.metainfo.info, partialBytes = 128 * BlockSize)
  tc.pieceMgr = pm
  tc.config.enableRacing = false
  let owner = tc.source(5820)
  for i in 0 ..< 64:
    doAssert tc.queueBlock(owner, owner.cachedAddr, 0, i * BlockSize, BlockSize)
  let fast = tc.source(5821)
  let medium = tc.source(5822)
  let slow = tc.source(5823)
  let short = tc.source(5824, 1)
  let paced = tc.source(5825)
  let paused = tc.source(5826)
  let choked = tc.source(5827)
  let retry = tc.source(5828)
  let draining = tc.source(5829)
  let missing = tc.source(5830)
  let closed = tc.source(5831)
  for p in [fast, short, paced, paused, choked, retry, draining, missing, closed]:
    p.trace(0.02)
  medium.trace(0.15)
  slow.trace(0.90)
  for p in [fast, medium, slow]: p.requestDepth = 64
  fast.inboxBlocks = 1
  paced.pacedDepth = 2
  paused.readWaitAt = epochTime()
  choked.peerChoking = true
  retry.requestRetryAt = epochTime() + 1
  draining.slotDraining = true
  missing.peerBitfield = newBitfield(pm.totalPieces)
  closed.commands.close()
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  tc.disk.maxPiece = BlockSize
  tc.disk.jobs.add(DiskPiece())
  tc.disk.stats.queueBytes = 4 * BlockSize
  tc.partialWaiters = true
  tc.resumePartialWaiters()
  doAssert pm.raceTracker.raced.len == 64 and tc.partialWaiters
  tc.disk = nil
  tc.refillPeerQueues()  # The same wake-up as a completed disk job.
  doAssert fast.pendingRequests > medium.pendingRequests and medium.pendingRequests > 0
  doAssert short.pendingRequests == 1 and paced.pendingRequests == 2
  for p in [slow, paused, choked, retry, draining, missing, closed]:
    doAssert p.pendingRequests == 0
  doAssert pm.raceTracker.raced.len == 128 and pm.raceTracker.extraOwners == 0
  echo "PASS: scarce slots favor fast service and respect peer, pacing and disk limits"

block arrivalWake:
  let tc = fixture()
  tc.config.maxPeers = 2
  discard tc.source(5750)
  let worker = tc.connectLoop()
  runCps(cpsSleep(5))
  let first = tc.dialWake
  doAssert first != nil and not first.finished
  # Same IP means admission will reject these before opening any sockets.
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 5751, srcLsd)
  doAssert first.finished
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 5752, srcLsd)
  runCps(cpsSleep(20))
  doAssert tc.pendingPeers.len == 0 and tc.dialWake != first
  let blocked = tc.source(5753, ip = "127.0.0.2")
  let second = tc.dialWake
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 5754, srcLsd)
  doAssert not second.finished and tc.pendingPeers.len == 1
  tc.releasePeerSlot(blocked.cachedAddr)
  doAssert second.finished
  runCps(cpsSleep(20))
  doAssert tc.pendingPeers.len == 0 and tc.halfOpenCount == 0
  tc.stop()
  runCps(worker)
  worker.read()
  tc.releaseTransfers()
  echo "PASS: arrivals and released slots wake the dialer without spinning at capacity"

block coldRotation:
  let tc = fixture()
  let now = epochTime()
  tc.config.maxPeers = 2
  let first = tc.source(5761, ip = "127.0.0.1")
  let second = tc.source(5762, ip = "127.0.0.2")
  for p in [first, second]:
    p.amInterested = false
    p.connectedAt = now - 2
    p.availabilityKnown = true
    tc.updateAvailability(p.peerBitfield, false)
    p.peerBitfield = newBitfield(tc.pieceMgr.totalPieces)
  doAssert tc.queuePeerIfNeeded("127.0.0.3", 5763, srcLsd)
  tc.rotateStalePeer(now, startup = true)
  doAssert not first.slotRotated and not second.slotRotated
  first.amInterested = true
  second.availabilityKnown = false
  tc.rotateStalePeer(now + RotationScanSec, startup = true)
  doAssert not first.slotRotated and not second.slotRotated
  first.amInterested = false
  first.peerInterested = true
  second.availabilityKnown = true
  tc.rotateStalePeer(now + 2 * RotationScanSec, startup = true)
  doAssert not first.slotRotated and second.slotRotated
  doAssert tc.emptyReplacements == 1
  tc.event(second, PeerEvent(kind: pekDisconnected))
  let replacement = tc.nextPeer(tc.nextDial())
  let healthy = tc.source(replacement.port.int, ip = replacement.ip)
  healthy.bytesDownloaded = BlockSize
  first.peerInterested = false
  doAssert tc.queuePeerIfNeeded("127.0.0.4", 5764, srcLsd)
  tc.rotateStalePeer(now + 2 * RotationScanSec + 0.5, startup = true)
  doAssert not first.slotRotated
  tc.rotateStalePeer(now + 2 * RotationScanSec + 1, startup = true)
  doAssert first.slotRotated and not healthy.slotRotated and tc.emptyReplacements == 2
  tc.releaseTransfers()
  echo "PASS: cold pools trade one known empty peer for a new lead and protect upload demand"

block shrinkLiveLimit:
  let tc = fixture()
  let idle = tc.source(5550)
  let fast = tc.source(5551)
  let slow = tc.source(5552)
  idle.amInterested = false
  idle.peerChoking = true
  fast.trace(0.02)
  slow.trace(0.18)
  let pending = newPeerConn("127.0.0.1", 5553, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  tc.setPeer(pending.cachedAddr, pending)
  inc tc.halfOpenCount
  # No pending endpoints, no network. Use the actual connect loop so an
  # existing swarm must respond to a changed cap without another discovery.
  let worker = tc.connectLoop()
  tc.config.maxPeers = 2
  runCps(cpsSleep(1100))
  worker.cancel()
  doAssert idle.commands.isClosed and pending.commands.isClosed
  doAssert not slow.commands.isClosed and not fast.commands.isClosed
  doAssert tc.connectedPeerCount == 3 and tc.halfOpenCount == 1
  tc.event(idle, PeerEvent(kind: pekDisconnected))
  tc.event(pending, PeerEvent(kind: pekDisconnected))
  doAssert tc.connectedPeerCount == 2 and tc.halfOpenCount == 0
  doAssert idle.ip notin tc.failedIps and not tc.hasPeerSlot
  tc.releaseTransfers()
  echo "PASS: reduced live cap retires idle peers and dials once, awaiting disconnect"

block drainAndRestore:
  let tc = fixture()
  let fast = tc.source(5554)
  let slow = tc.source(5555)
  fast.trace(0.02)
  slow.trace(0.18)
  doAssert tc.queueBlock(slow, slow.cachedAddr, 0, 0, BlockSize)
  doAssert tc.queueBlock(fast, fast.cachedAddr, 1, 0, BlockSize)
  tc.config.maxPeers = 1
  tc.enforcePeerLimit()
  doAssert slow.slotDraining and not fast.slotDraining
  doAssert not slow.commands.isClosed and tc.requestTarget(slow) == 0
  tc.requestBlocks(slow)
  doAssert slow.pendingRequests == 1
  tc.config.maxPeers = 2
  tc.enforcePeerLimit()
  doAssert not slow.slotDraining and tc.requestTarget(slow) > 0
  tc.config.maxPeers = 1
  tc.enforcePeerLimit()
  doAssert slow.slotDraining
  discard tc.releaseRequests(slow, slow.cachedAddr)
  tc.enforcePeerLimit()
  tc.enforcePeerLimit()
  doAssert slow.commands.isClosed and not fast.commands.isClosed
  doAssert not tc.hasPeerSlot
  tc.event(slow, PeerEvent(kind: pekDisconnected))
  doAssert tc.connectedPeerCount == 1 and not tc.hasPeerSlot
  tc.releaseTransfers()
  echo "PASS: active requests drain by score and resume if the cap rises"

block drainUploads:
  let tc = fixture()
  tc.state = csSeeding
  tc.config.maxPeers = 1
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  let reading = tc.source(5556)
  let writing = tc.source(5557)
  writing.amChoking = false
  writing.peerInterested = true
  doAssert writing.tryQueueHashes(HashRequest(), newString(32))
  let read = DiskUpload(peer: reading, index: 0, length: BlockSize)
  tc.disk.uploads.addLast(read)
  tc.enforcePeerLimit()
  doAssert reading.slotDraining and not reading.commands.isClosed
  doAssert not writing.commands.isClosed and writing.hasPendingUpload
  read.cancelled = true
  tc.enforcePeerLimit()
  doAssert reading.commands.isClosed and not writing.commands.isClosed
  tc.releaseTransfers()
  echo "PASS: queued disk reads and pending uploads survive reduced seeding limits"

block replacement:
  let tc = fixture()
  tc.config.maxPeers = 2
  let stalled = tc.source(5600)
  let healthy = tc.source(5601)
  let now = epochTime()
  stalled.connectedAt = now - 240
  stalled.lastPieceTime = now - 90
  for i in 1..3: stalled.recordRequestFailure()
  tc.refreshRequests(now)
  doAssert not stalled.commands.isClosed
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5602, srcLsd)
  stalled.peerInterested = true
  tc.refreshRequests(now)
  doAssert not stalled.commands.isClosed
  stalled.peerInterested = false
  tc.hp.recordAttempt("127.0.0.4:6000", stalled.cachedAddr, now)
  tc.refreshRequests(now)
  doAssert not stalled.commands.isClosed
  healthy.peerBitfield.clearPiece(0)
  tc.availability[0] = 1
  tc.refreshRequests(now + 31)
  doAssert not stalled.commands.isClosed
  healthy.peerBitfield.setPiece(0)
  tc.availability[0] = 2
  tc.refreshRequests(now + 62)
  doAssert stalled.commands.isClosed and not healthy.commands.isClosed and not tc.hasPeerSlot
  tc.event(stalled, PeerEvent(kind: pekDisconnected))
  doAssert tc.hasPeerSlot and tc.connectedPeerCount == 1 and stalled.ip notin tc.failedIps
  echo "PASS: slot pressure preserves active relays, uploads, sole providers and dial caps"

block hashQueue:
  let tc = fixture()
  tc.config.maxPeers = 2
  let busy = tc.source(5650)
  discard tc.source(5651)
  busy.peerChoking = true
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5652, srcLsd)
  doAssert busy.tryQueueHashes(HashRequest(), newString(32))
  tc.refreshRequests(epochTime() + 180)
  doAssert busy.hasPendingUpload and not busy.commands.isClosed
  tc.releaseTransfers()
  doAssert not busy.hasPendingUpload
  echo "PASS: queued hash replies survive rotation even for choked peers"

block policies:
  let tc = fixture()
  var peers: seq[PeerConn]
  for i in 0 ..< 9:
    let p = tc.source(5700 + i)
    p.peerInterested = true
    p.bytesDownloaded = 100 - i
    p.bytesUploaded = 100 + i
    peers.add(p)
  tc.config.uploadPolicy = uspFastest
  tc.refreshUnchokes(100)
  for i in 6 .. 8: doAssert peers[i].lastUploadGrant == 1
  tc.config.uploadPolicy = uspRoundRobin
  for turn in 1 .. 3:
    tc.refreshUnchokes(100.0 + 10 * turn.float)
    doAssert tc.unchokedPeerCount == MaxUnchokedPeers and tc.optimisticPeerKey != ""
  for p in peers: doAssert p.lastUploadGrant >= 2
  echo "PASS: fastest receivers or rotating regular unchokes plus one optimistic slot"

block shareWindow:
  let tc = fixture(blocks = 4)
  tc.config.shareMode = true
  tc.sharePiece = 1
  let source = tc.source(5801, 4)
  let spare = tc.source(5802)
  tc.requestBlocks(source)
  doAssert source.pendingRequests == 4
  let before = source.commands.len
  tc.configurePlayback(PlaybackWindow(active: true, offset: 10 * 4 * BlockSize,
    length: 4 * BlockSize, bytesPerSecond: BlockSize))
  doAssert source.commands.len == before
  doAssert tc.playbackWindow.active and tc.pieceDeadline(10) == 0
  doAssert tc.peerScheduling(spare).target == 0 and tc.requestStats.targetRequests == 4
  discard tc.releaseRequests(source, source.cachedAddr)
  spare.peerChoking = true
  spare.allowedFastSet = @[10'u32]
  doAssert tc.peerScheduling(spare).target == 0
  spare.allowedFastSet.add(0)
  doAssert tc.peerScheduling(spare).target == 4
  tc.requestBlocks(spare)
  doAssert spare.pendingRequests == 4
  for r in spare.activeRequests: doAssert r.pieceIdx == 0
  echo "PASS: share-only playback leaves the authorized piece intact and reports usable slots"

proc stalledPeer(tc: TorrentClient, now: float): PeerConn =
  tc.config.maxPeers = 2
  result = tc.source(5811)
  discard tc.source(5812)
  result.connectedAt = now - 240
  result.lastPieceTime = now - 90
  for i in 1..3: result.recordRequestFailure()

block waitingUpload:
  let tc = fixture()
  let now = epochTime()
  let busy = tc.stalledPeer(now)
  tc.disk = newDiskQueue(4 * BlockSize, 1)
  let read = DiskUpload(peer: busy, index: 0, length: BlockSize)
  tc.disk.uploads.addLast(read)
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5813, srcLsd)
  tc.refreshRequests(now)
  doAssert not busy.commands.isClosed and tc.lastPeerRotation == 0
  read.cancelled = true
  tc.refreshRequests(now + 1)
  doAssert not busy.commands.isClosed
  tc.refreshRequests(now + RotationScanSec)
  doAssert busy.slotRotated and busy.closeReason.len > 0
  echo "PASS: a disk read still waiting for upload protects an otherwise idle peer"

proc idleSource(tc: TorrentClient, now: float, n: int, failing = false): PeerConn =
  result = tc.source(5900 + n, ip = "127.0.0." & $n)
  result.connectedAt = now - 240
  result.lastPieceTime = now - 180
  result.peerChoking = true
  if failing:
    for i in 1..3: result.recordRequestFailure()

block protectedWeakest:
  type Protection = enum queuedReply, pendingRead, activeRelay, soleSource
  for reason in Protection:
    let tc = fixture()
    tc.config.maxPeers = 2
    let now = epochTime()
    let weaker = tc.idleSource(now, 1, failing = true)
    let other = tc.idleSource(now, 2)
    doAssert weaker.deliveryStats(0).score < other.deliveryStats(0).score
    case reason
    of queuedReply: doAssert weaker.tryQueueHashes(HashRequest(), newString(32))
    of pendingRead:
      tc.disk = newDiskQueue(4 * BlockSize, 1)
      tc.disk.uploads.addLast(DiskUpload(peer: weaker, index: 0, length: BlockSize))
    of activeRelay: tc.hp.recordAttempt("127.0.0.4:6000", weaker.cachedAddr, now)
    of soleSource:
      other.peerBitfield.clearPiece(0)
      tc.availability[0] = 1
    doAssert tc.queuePeerIfNeeded("127.0.0.3", 5903, srcManual)
    tc.rotateStalePeer(now)
    doAssert other.slotRotated and other.commands.isClosed and not weaker.commands.isClosed
    doAssert tc.lastPeerRotation == now and not tc.hasPeerSlot
    doAssert weaker.cachedAddr notin tc.failedOn(srPrimary)
    tc.releaseTransfers()
  echo "PASS: protected lowest scores do not shield a replaceable runner-up"

block protectedPrefix:
  let tc = fixture()
  tc.config.maxPeers = RotationBatch + 1
  let now = epochTime()
  var protected: seq[PeerConn]
  for i in 1..RotationBatch:
    protected.add(tc.idleSource(now, i, failing = true))
  let other = tc.idleSource(now, RotationBatch + 1)
  for i in 0 ..< RotationBatch:
    for j, p in protected:
      if i != j: p.peerBitfield.clearPiece(i)
    other.peerBitfield.clearPiece(i)
    tc.availability[i] = 1
  doAssert tc.queuePeerIfNeeded("127.0.0.200", 6000, srcManual)
  tc.rotateStalePeer(now)
  doAssert tc.lastPeerRotation == 0 and not other.commands.isClosed
  tc.rotateStalePeer(now + RotationScanSec)
  doAssert other.slotRotated and tc.lastPeerRotation == now + RotationScanSec
  for p in protected: doAssert not p.commands.isClosed
  echo "PASS: a full batch of sole providers does not starve later stale peers"

block blockedReplacements:
  let tc = fixture()
  tc.config.maxPeers = 2
  let now = epochTime()
  let stale = tc.idleSource(now, 1, failing = true)
  let healthy = tc.source(5902, ip = "127.0.0.2")
  doAssert tc.queuePeerIfNeeded(healthy.ip, 6002, srcManual)
  doAssert tc.queuePeerIfNeeded("127.0.0.3", 6003, srcManual)
  tc.failedOn(srPrimary)[peerKey("127.0.0.3", 6003)] = now
  doAssert tc.queuePeerIfNeeded("127.0.0.4", 6004, srcManual)
  tc.failedIps["127.0.0.4"] = (count: IpFailThreshold, lastFail: now)
  tc.rotateStalePeer(now)
  doAssert not stale.commands.isClosed and not healthy.commands.isClosed
  doAssert tc.lastPeerRotation == 0 and tc.pendingPeers.len == 3
  doAssert tc.queuePeerIfNeeded("127.0.0.5", 6005, srcManual)
  tc.rotateStalePeer(now + RotationScanSec)
  doAssert stale.slotRotated and not healthy.commands.isClosed
  doAssert tc.pendingPeers.len == 4 and tc.pendingPeers[0].ip == healthy.ip
  echo "PASS: IP limits and both backoffs skip blocked replacements without hiding later options"

block matchingAddress:
  let tc = fixture()
  tc.config.maxPeers = 2
  let now = epochTime()
  let weakest = tc.idleSource(now, 1, failing = true)
  let matching = tc.idleSource(now, 2)
  doAssert tc.queuePeerIfNeeded(matching.ip, 6002, srcManual)
  tc.rotateStalePeer(now)
  doAssert not weakest.commands.isClosed and matching.slotRotated
  tc.event(matching, PeerEvent(kind: pekDisconnected))
  let replacement = tc.popPendingPeer()
  discard tc.source(replacement.port.int, ip = replacement.ip)
  doAssert tc.queuePeerIfNeeded("127.0.0.3", 6003, srcManual)
  tc.rotateStalePeer(now + RotationCooldownSec - 1)
  doAssert not weakest.commands.isClosed
  tc.rotateStalePeer(now + RotationCooldownSec)
  doAssert weakest.slotRotated
  echo "PASS: per-IP swaps free the right slot and successful rotations retain their cooldown"

block unavailableRoute:
  let tc = fixture()
  let now = epochTime()
  let active = tc.stalledPeer(now)
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5820, srcLsd)
  let key = peerKey("127.0.0.2", 5820)
  # A contact expired in the cache while all sockets were occupied.
  var hint = tc.popPendingPeer()
  hint.source = srcUnknown
  tc.pendingPeers.push(hint)
  tc.pendingPeerKeys[key] = srPrimary
  tc.config.peerCacheDir = "unused-in-memory"
  tc.initialCheckComplete = true
  let address = historyAddress(hint.ip, hint.port)
  tc.peerHints[address] = PeerHint(address: address, seen: 1, confirmed: 1)
  tc.refreshRequests(now)
  doAssert not active.commands.isClosed and key notin tc.pendingPeerKeys
  doAssert tc.queuePeerIfNeeded("127.0.0.3", 5821, srcManual)
  tc.config.setPeerBans(["127.0.0.3"])
  tc.refreshRequests(now + 31)
  doAssert not active.commands.isClosed
  doAssert tc.queuePeerIfNeeded("127.0.0.4", 5822, srcManual)
  tc.config.route.bindAddress = "::1"
  tc.refreshRequests(now + 62)
  doAssert not active.commands.isClosed
  tc.config.route.proxyKind = pkSocks5
  tc.config.route.proxyHost = "::1"
  tc.config.route.proxyPort = 1080
  # Stand in for a DHT hint still present when a proxy route took effect.
  hint.source = srcDht
  tc.pendingPeers.push(hint)
  tc.pendingPeerKeys[key] = srPrimary
  tc.refreshRequests(now + 93)
  doAssert not active.commands.isClosed and tc.pendingPeers.len == 0
  doAssert tc.queuePeerIfNeeded("127.0.0.5", 5823, srcManual)
  tc.refreshRequests(now + 124)
  doAssert active.slotRotated and tc.pendingPeers[0].ip == "127.0.0.5"
  echo "PASS: stale history, policy and direct address family are checked before slot rotation"

block cachedDialRetry:
  let tc = fixture()
  let onIp = default(Table[string, int])
  tc.config.peerCacheDir = "unused-in-memory"
  tc.initialCheckComplete = true
  let address = historyAddress("203.0.113.8", 5512)
  let hint = PeerHint(address: address, seen: getTime().toUnix, confirmed: 1)
  tc.peerHints[address] = hint
  doAssert tc.historyDialAllowed(address.ip, address.port)
  tc.peerHints[address].seen -= PeerHistoryLifetime
  doAssert not tc.historyDialAllowed(address.ip, address.port)
  # A transport fallback can requeue the cached endpoint after the first
  # retry expired it. Losing the record must not grant an unbounded retry.
  doAssert tc.queuePeerIfNeeded(address.ip, address.port, srcUnknown)
  doAssert not tc.rotationOptions(epochTime(), onIp).any and tc.pendingPeers.len == 0
  # An independent tracker response is a fresh source for this endpoint.
  tc.peerHints[address] = hint
  doAssert tc.queuePeerIfNeeded(address.ip, address.port, srcUnknown)
  doAssert not tc.queuePeerIfNeeded(address.ip, address.port, srcTracker)
  tc.peerHints[address].seen -= PeerHistoryLifetime
  doAssert tc.rotationOptions(epochTime(), onIp).any and tc.pendingPeers[0].source == srcTracker
  tc.config.setPeerBans([address.ip])
  doAssert not tc.rotationOptions(epochTime(), onIp).any and tc.pendingPeers.len == 0
  tc.releaseTransfers()
  echo "PASS: expired retries require fresh discovery and still honor peer bans"

block staleOffer:
  let tc = fixture(count = 3)
  tc.config.superSeeding = true
  tc.state = csSeeding
  for pi in 0 .. 2: tc.pieceMgr.restoreVerifiedPiece(pi)
  let recipient = tc.source(5830)
  let second = tc.source(5831)
  for peer in [recipient, second]:
    tc.updateAvailability(peer.peerBitfield, false)
    peer.peerBitfield = newBitfield(3)
  recipient.superSeedHidden = true
  recipient.amChoking = false
  recipient.peerSupportsFastExt = true
  tc.offerSeedPiece(recipient)
  let first = recipient.superSeedOffer - 1
  doAssert first >= 0
  let pending = DiskUpload(peer: recipient, index: first, length: 4)
  tc.event(recipient, PeerEvent(kind: pekHave, haveIndex: first.uint32))
  tc.event(second, PeerEvent(kind: pekHave, haveIndex: first.uint32))
  doAssert recipient.superSeedOffer > 0 and recipient.superSeedOffer != first + 1
  tc.deliverRead(pending, "data")
  doAssert not recipient.hasPendingUpload
  var rejected = false
  while recipient.commands.len > 0:
    if recipient.commands.tryRecv().unsafeGet.id == msgRejectRequest: rejected = true
  doAssert rejected
  echo "PASS: disk reads from an obsolete super-seed offer cannot upload the old piece"
