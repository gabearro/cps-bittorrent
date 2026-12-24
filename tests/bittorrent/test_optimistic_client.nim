## Exercise the same picker, peer-event and background commit paths as a
## download. Only temporary files and in-memory peer command queues.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/[tempfiles, options]

proc fixture(dir: string, count = 1, blocks = 4, voters = 2,
             enabled = true, listener: TcpListener = nil): TorrentClient =
  let length = blocks * BlockSize
  var info = TorrentInfo(name: "demo", totalLength: length * count, pieceLength: length,
    files: @[FileEntry(path: "payload", length: length * count)])
  let digest = sha1mod.sha1(repeat('a', length))
  for i in 0 ..< count:
    for b in digest: info.pieces.add(char(b))
  var cfg = defaultConfig()
  cfg.enableOptimisticVerification = enabled
  cfg.optimisticMinAgreePeers = voters
  cfg.downloadDir = dir
  cfg.enableDht = false
  cfg.enablePex = false
  cfg.enableLsd = false
  cfg.enableUtp = false
  cfg.enableHolepunch = false
  cfg.enableWebSeed = false
  cfg.sharedNatMgr = NatManager(protocol: npNone)
  cfg.sharedListener = listener
  result = newTorrentClient(TorrentMetainfo(info: info), cfg)
  if listener != nil: return  # Full session owns setup and cleanup.
  result.storageMgr = newStorageManager(info, dir)
  result.storageMgr.openFiles()
  result.trackerCompleted = newCpsVoidFuture()
  result.state = csDownloading

proc addSource(tc: TorrentClient, id: int, slots = 4): PeerConn =
  result = newPeerConn("127.0.0." & $id, uint16(5000 + id), tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  result.state = psActive
  result.remotePeerId[0] = byte(id)
  result.peerChoking = false
  result.peerBitfield = newBitfield(tc.pieceMgr.totalPieces)
  for pi in 0 ..< tc.pieceMgr.totalPieces: setPiece(result.peerBitfield, pi)
  result.extensions.reqq = slots
  tc.setPeer(result.cachedAddr, result)

proc deliver(tc: TorrentClient, p: PeerConn, bi: int, data: string,
             pi: int = 0): CpsVoidFuture {.cps.} =
  await lock(tc.mtx)
  try:
    await tc.handlePeerEvent(PeerEvent(kind: pekBlock, peerAddr: p.cachedAddr,
      blockIndex: pi.uint32, blockBegin: uint32(bi * BlockSize), blockData: data))
  finally:
    unlock(tc.mtx)

proc assertPrivate(tc: TorrentClient): CpsVoidFuture {.cps.} =
  let pm = tc.pieceMgr
  doAssert pm.pieces[0].state == psOptimistic and pm.optimisticCount == 1
  doAssert pm.pieceRegions() == @[PieceRegion(total: 1, pending: 1)]
  doAssert not pm.pieces[0].optimisticVerified
  doAssert pm.optimisticBytes == pm.info.totalLength and pm.optimisticAccepted == 1
  doAssert not pm.isComplete and not tc.wantedComplete and tc.state == csDownloading
  doAssert pm.verifiedCount == 0 and pm.bytesRemaining == pm.info.totalLength
  doAssert tc.wantedBytesRemaining == pm.info.totalLength and pm.getPieceData(0).len == 0
  doAssert not hasPiece(pm.generateBitfield(), 0)
  doAssert not tc.trackerCompleted.finished
  let fast = tc.addSource(4)
  fast.peerSupportsFastExt = true
  fast.amChoking = false
  let legacy = tc.addSource(5)
  await lock(tc.mtx)
  try:
    await tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: fast.cachedAddr))
    await tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: legacy.cachedAddr))
    await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: fast.cachedAddr,
      reqIndex: 0, reqLength: 4))
  finally:
    unlock(tc.mtx)
  doAssert fast.commands.tryRecv().get().id == msgHaveNone and fast.outboundAllowedFast.len == 0
  doAssert fast.commands.tryRecv().get().id == msgRejectRequest
  doAssert fast.commands.len == 0
  let bf = legacy.commands.tryRecv().get()
  doAssert bf.id == msgBitfield and not hasPiece(bf.bitfield, 0)
  doAssert legacy.commands.len == 0

type Scenario = enum
  success, threePeers, samePeer, disagree, corrupt, offline, stopQueued, skipQueued,
  staleRecheck, staleSkip, staleStop

proc testScenario(dir: string, action: Scenario): CpsFuture[bool] {.cps.} =
  let tc = fixture(dir, voters = if action == threePeers: 3 else: 2)
  let pm = tc.pieceMgr
  let a = tc.addSource(1)
  let b = tc.addSource(2)
  if action == samePeer: b.remotePeerId = a.remotePeerId
  tc.requestBlocks(a)
  tc.requestBlocks(b)
  var c: PeerConn = nil
  if action == threePeers:
    c = tc.addSource(3)
    tc.requestBlocks(c)
    doAssert c.pendingRequests == 4
  doAssert a.pendingRequests == 4 and b.pendingRequests == 4
  let good = repeat('a', BlockSize)
  let bad = repeat('x', BlockSize)
  for bi in 0 ..< 3:
    let data = if action == corrupt: bad else: good
    await tc.deliver(a, bi, data)
    await tc.deliver(b, bi, if action == disagree: bad else: data)
    let before = tc.payloadBytesReceived
    await tc.deliver(b, bi, data) # Replay after consuming its request
    doAssert tc.payloadBytesReceived == before
    if c != nil:
      doAssert pm.pieces[0].consensus.blockAgreements[bi].agreeCount == 1
      await tc.deliver(c, bi, data)
      doAssert pm.pieces[0].consensus.blockAgreements[bi].agreeCount == 2
  await tc.deliver(a, 3, good)
  doAssert pm.raceTracker.raced.len == 0 and b.pendingRequests == 0
  if action in {samePeer, disagree}:
    doAssert pm.optimisticAccepted == 0 and pm.isComplete
    doAssert not pm.pieces[0].optimisticVerified
    doAssert tc.events.tryRecv().get().kind == cekPieceVerified
    tc.stop()
    tc.releaseTransfers()
    return true

  let pending = tc.events.tryRecv().get()
  doAssert pending.kind == cekPieceStateChanged and pending.changedPieceState == psOptimistic
  doAssert tc.events.len == 0 and tc.optimisticVerifyQueue.len == 1
  while a.commands.len > 0:
    doAssert a.commands.tryRecv().get().id notin {msgHave, msgHaveAll, msgPiece}
  doAssert readFile(dir / "payload") != repeat('a', 4 * BlockSize)
  await tc.assertPrivate()
  if action in {staleRecheck, staleSkip, staleStop}:
    # Deterministically suspend at the same boundary as an offloaded hash.
    tc.verifyReady = newAsyncEvent()
    let job = tc.nextCandidate()
    doAssert job != nil and pm.pieces[0].data.len == 0
    doAssert pm.optimisticCount == 1 and pm.optimisticBytes == job.data.len
    if action == staleRecheck: await tc.recheckAllPieces()
    elif action == staleSkip:
      await tc.setFilePriority(0, "skip")
      await tc.setFilePriority(0, "normal")
    else: tc.stop()
    let matched = await job.hashCandidate()
    doAssert matched
    await lock(tc.mtx)
    await tc.commitCandidate(job, matched, "")
    unlock(tc.mtx)
    doAssert tc.verifying == nil and pm.optimisticFailed == 0
  elif action == skipQueued:
    await tc.setFilePriority(0, "skip")
    doAssert tc.optimisticVerifyQueue.len == 0
    await tc.setFilePriority(0, "normal")
    doAssert a.pendingRequests > 0
  else:
    if action == stopQueued: tc.stop()
    if action == offline: tc.storageMgr.closeFiles()
    let worker = tc.optimisticVerifyLoop()
    if action != stopQueued:
      let done = await tc.events.recv()
      if action in {success, threePeers}:
        doAssert done.kind == cekPieceVerified and done.pieceState == psVerified
        let finished = await tc.events.recv()
        doAssert finished.kind == cekCompleted and tc.trackerCompleted.finished
        doAssert pm.isComplete and tc.wantedComplete and tc.state == csSeeding
        doAssert pm.optimisticVerified == 1 and pm.optimisticFailed == 0
        doAssert pm.pieces[0].optimisticVerified and hasPiece(pm.generateBitfield(), 0)
        doAssert pm.pieceRegions() == @[PieceRegion(total: 1, verified: 1, optimisticVerified: 1)]
        doAssert readFile(dir / "payload") == repeat('a', 4 * BlockSize)
        doAssert a.commands.tryRecv().get().id == msgHave
        if action == success:
          let previousRevision = pm.pieceRevision()
          await tc.recheckAllPieces()
          doAssert pm.pieceRevision > previousRevision
          doAssert pm.pieceRegions() == @[PieceRegion(total: 1, verified: 1)]
          doAssert not pm.pieces[0].optimisticVerified and pm.optimisticVerified == 1
          doAssert pm.isComplete and hasPiece(pm.generateBitfield(), 0)
      else:
        doAssert done.kind == cekPieceStateChanged and done.changedPieceState == psEmpty
        if action == offline:
          let problem = await tc.events.recv()
          doAssert problem.kind == cekError and tc.storageFailure != nil
        else:
          await lock(tc.mtx)
          doAssert tc.state == csDownloading and a.pendingRequests > 0
          unlock(tc.mtx)
        doAssert pm.optimisticFailed == 1 and pm.optimisticVerified == 0
    tc.stop()
    await worker
  if action notin {success, threePeers}:
    doAssert pm.pieces[0].state == psEmpty and pm.downloaded == 0 and pm.verifiedCount == 0
    doAssert pm.pieceRegions() == @[PieceRegion(total: 1)]
    doAssert not pm.pieces[0].optimisticVerified
    doAssert not tc.wantedComplete and not tc.trackerCompleted.finished
    doAssert readFile(dir / "payload") == newString(4 * BlockSize)
  doAssert pm.optimisticCount == 0 and pm.optimisticBytes == 0
  doAssert tc.optimisticVerifyQueue.len == 0 and tc.verifying == nil
  tc.stop()
  tc.releaseTransfers()
  return true

type PoolGate = ref object
  ready, release: Atomic[bool]

proc occupyPool(gate: PoolGate): CpsFuture[bool] =
  spawnBlocking(proc(): bool {.gcsafe.} =
    gate.ready.store(true, moRelease)
    for i in 0 ..< 2000:
      if gate.release.load(moAcquire): return true
      sleep(1)
    false)

proc testBackpressure(dir: string): CpsFuture[bool] {.cps.} =
  let count = MaxOptimisticPieces + 1
  let tc = fixture(dir, count = count)
  let pm = tc.pieceMgr
  let a = tc.addSource(1, count * 4)
  let b = tc.addSource(2, count * 4)
  # Qualify every piece to exercise the verifier's count limit. Reserve
  # the second set explicitly, independent of the endgame race budget.
  a.requestDepth = count * 4
  b.requestDepth = count * 4
  tc.requestBlocks(a)
  for pi in 0 ..< count:
    for bi in 0 ..< 4:
      doAssert tc.queueBlock(b, b.cachedAddr, pi, bi * BlockSize, BlockSize)
  doAssert a.pendingRequests == count * 4 and b.pendingRequests == count * 4
  let data = repeat('a', BlockSize)
  for pi in 0 ..< count:
    for bi in 0 ..< 3:
      await tc.deliver(a, bi, data, pi)
      await tc.deliver(b, bi, data, pi)
    await tc.deliver(a, 3, data, pi)
  # The excess piece committed normally without dropping or growing the queue.
  doAssert pm.optimisticCount == MaxOptimisticPieces and pm.verifiedCount == 1
  doAssert pm.pieces[^1].state == psVerified and not pm.isComplete
  doAssert not tc.trackerCompleted.finished and tc.state == csDownloading
  doAssert tc.optimisticVerifyQueue.len == MaxOptimisticPieces
  let gate = PoolGate()
  var hold: CpsFuture[bool] = nil
  if currentRuntime().runtimeFlavor == rfMultiThread:
    hold = gate.occupyPool()
    while not gate.ready.load(moAcquire): await cpsSleep(1)
  let worker = tc.optimisticVerifyLoop()
  if hold != nil:
    # One blocking thread, held behind a gate. The live hash must leave
    # the client mutex free for snapshots and new peer events.
    while tc.verifying == nil: await cpsSleep(1)
    await lock(tc.mtx)
    doAssert pm.pieces[0].state == psOptimistic and pm.pieces[0].data.len == 0
    doAssert pm.optimisticCount == MaxOptimisticPieces and pm.verifiedCount == 1
    doAssert tc.optimisticVerifyQueue.len == MaxOptimisticPieces - 1
    doAssert not hasPiece(pm.generateBitfield(), 0)
    unlock(tc.mtx)
    gate.release.store(true, moRelease)
    let released = await hold
    doAssert released
  while tc.state == csDownloading: await cpsSleep(1)
  doAssert tc.state == csSeeding and pm.verifiedCount == count
  doAssert pm.optimisticVerified == MaxOptimisticPieces and pm.optimisticBytes == 0
  doAssert pm.optimisticFailed == 0 and tc.optimisticVerifyQueue.len == 0
  tc.stop()
  await worker
  tc.releaseTransfers()
  return true

proc testByteLimit(dir: string): CpsFuture[bool] {.cps.} =
  # Qualify all three 8 MiB pieces before the first one completes, so the
  # limit is tested at admission, independently of sampling and queue depth.
  let blocks = (8 * 1024 * 1024) div BlockSize
  let tc = fixture(dir, count = 3, blocks = blocks)
  let pm = tc.pieceMgr
  let a = tc.addSource(1, 3)
  let b = tc.addSource(2, 3)
  let data = repeat('a', BlockSize)
  for pi in 0 ..< 3:
    for bi in 0 ..< blocks - 1:
      let offset = bi * BlockSize
      doAssert not pm.receiveBlock(pi, offset, data, a.remotePeerId, sample = bi < 3)
      if bi < 3:
        doAssert pm.checkBlockAgreement(pi, offset,
          data.toOpenArrayByte(0, data.high), b.remotePeerId)
    doAssert tc.queueBlock(a, a.cachedAddr, pi, (blocks - 1) * BlockSize, BlockSize)
  await tc.deliver(a, blocks - 1, data, 0)
  tc.verifyReady = newAsyncEvent()
  let first = tc.nextCandidate()
  doAssert first != nil and pm.pieces[0].data.len == 0
  await tc.deliver(a, blocks - 1, data, 1)
  doAssert pm.optimisticBytes == 16 * 1024 * 1024
  doAssert pm.optimisticCount == 2 and pm.optimisticCount < MaxOptimisticPieces
  doAssert tc.optimisticVerifyQueue.len == 1
  await tc.deliver(a, blocks - 1, data, 2)
  doAssert pm.pieces[2].state == psVerified and pm.optimisticAccepted == 2
  doAssert not pm.pieces[2].optimisticVerified
  doAssert tc.wantedBytesRemaining == pm.optimisticBytes and not tc.needsBlocks
  doAssert not tc.wantedComplete and not tc.trackerCompleted.finished
  let matched = await first.hashCandidate()
  await lock(tc.mtx)
  await tc.commitCandidate(first, matched, "")
  unlock(tc.mtx)
  doAssert pm.optimisticBytes == 8 * 1024 * 1024 and not tc.needsBlocks
  let worker = tc.optimisticVerifyLoop()
  while tc.state == csDownloading: await cpsSleep(1)
  doAssert tc.state == csSeeding and pm.verifiedCount == 3 and pm.optimisticVerified == 2
  tc.stop()
  await worker
  tc.releaseTransfers()
  return true

proc testSmallRefill(dir: string) =
  let tc = fixture(dir, count = 48, blocks = 16)
  let a = tc.addSource(1, slots = 12)
  let b = tc.addSource(2, slots = 12)
  tc.requestBlocks(a)
  let sample = a.activeRequests[0].pieceIdx
  let other = (sample + 1) mod tc.pieceMgr.totalPieces
  for i in 0..<9:
    doAssert tc.queueBlock(b, b.cachedAddr, other, i * BlockSize, BlockSize)
  tc.sampleCredit = 3 * SampleSpacing
  # A regular 3/4-full refill has just enough space for the sample.
  tc.requestBlocks(b)
  doAssert b.pendingRequests == 12 and tc.sampleCredit == 0
  doAssert tc.requestStats().sampleRequests == 3
  for i in 0..<3:
    doAssert b.activeRequests[9 + i] == (sample, i * BlockSize)
  tc.storageMgr.closeFiles()

proc testSamplePacing(dir: string) =
  let tc = fixture(dir, count = 48, blocks = 16)
  let primary = tc.addSource(1, slots = 16)
  let busy = tc.addSource(2, slots = 16)
  let fresh = tc.addSource(3, slots = 16)
  tc.requestBlocks(primary)
  let first = primary.activeRequests[0].pieceIdx
  for i in 0 ..< 12:
    doAssert tc.queueBlock(busy, busy.cachedAddr, (first + 1) mod 48, i * BlockSize, BlockSize)
  tc.sampleCredit = 3 * SampleSpacing
  tc.sampleRace(busy, busy.cachedAddr, 4)
  doAssert busy.pendingRequests == 12 and tc.requestStats().sampleRequests == 0
  tc.sampleRace(fresh, fresh.cachedAddr, 16)
  doAssert fresh.pendingRequests == 3 and tc.sampleAdvance == 3 * SampleSpacing
  # Opening more queues alone must not multiply speculative traffic.
  let next = tc.addSource(4, slots = 16)
  tc.requestBlocks(next)
  let waiting = tc.addSource(5, slots = 16)
  tc.sampleCredit = 3 * SampleSpacing
  tc.sampleRace(waiting, waiting.cachedAddr, 16)
  doAssert waiting.pendingRequests == 0 and tc.requestStats().sampleRequests == 3
  let data = repeat('a', BlockSize)
  runCps(tc.deliver(primary, 0, data, first))
  doAssert tc.sampleAdvance == 3 * SampleSpacing - 1
  runCps(tc.deliver(fresh, 0, data, first))
  doAssert tc.sampleAdvance == 3 * SampleSpacing - 1
  tc.storageMgr.closeFiles()

proc testAdditionalVoter(dir: string) =
  let tc = fixture(dir, count = 96, blocks = 16, voters = 3)
  let a = tc.addSource(1, slots = 256)
  let b = tc.addSource(2, slots = 256)
  let c = tc.addSource(3, slots = 256)
  for peer in [a, b, c]: peer.requestDepth = 256
  tc.requestBlocks(a)
  tc.requestBlocks(b)
  let chosen = b.activeRequests[0].pieceIdx
  doAssert tc.sampleGroup == chosen + 1 and tc.requestStats().sampleRequests == 3
  for pi in tc.sampleHints: doAssert pi != chosen
  tc.requestBlocks(c)
  doAssert tc.sampleGroup == 0 and tc.requestStats().sampleRequests == 6
  for i in 0 ..< 3:
    doAssert c.activeRequests[i] == (chosen, i * BlockSize)
    doAssert tc.pieceMgr.getRacingPeers(chosen, i * BlockSize).len == 3
  tc.storageMgr.closeFiles()

template checkWire(condition: untyped) =
  # Failed Defects from a suspended callback leave the task pending until
  # its watchdog fires. Report test failures on the future immediately.
  if not (condition):
    raise newException(ValueError, "Loopback check failed: " & astToStr(condition))

type WireSource = ref object
  stream: AsyncStream
  reader: BufferedReader
  peer: PeerConn

proc loopbackSource(tc: TorrentClient, listener: TcpListener, id: int,
                    warm: bool): CpsFuture[WireSource] {.cps.} =
  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  let port = uint16(5400 + id)
  tc.handleIncomingPeer(incoming.AsyncStream, "127.0.0.1", port)
  let stream = outgoing.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  var remoteId: array[20, byte]
  remoteId[0] = id.byte
  await stream.write(encodeHandshake(tc.metainfo.info.infoHash, remoteId))
  let response = await reader.readExact(HandshakeLength)
  checkWire decodeHandshake(response).peerId == tc.peerId
  let key = peerKey("127.0.0.1", port)
  while key notin tc.peers: await cpsSleep(1)
  let peer = tc.peers[key]
  if warm: peer.requestDepth = 128
  let ext = encodeExtHandshake(newExtensionRegistry(), reqq = 128)
  await stream.write(encodeMessage(extendedMsg(ExtHandshakeId, ext)) &
    encodeMessage(haveAllMsg()) & encodeMessage(unchokeMsg()))
  while peer.pendingRequests == 0: await cpsSleep(1)
  checkWire peer.pendingRequests == (if warm: 128 else: 16)
  return WireSource(stream: stream, reader: reader, peer: peer)

proc answer(source: WireSource, n: int): CpsVoidFuture {.cps.} =
  let payload = repeat('a', BlockSize)
  var sent = 0
  while sent < n:
    let header = await source.reader.readExact(4)
    let body = await source.reader.readExact(readUint32BE(header, 0).int)
    let msg = decodeMessage(body)
    if msg.id == msgRequest:
      checkWire msg.reqLength == BlockSize
      await source.stream.write(encodeMessage(pieceMsg(msg.reqIndex, msg.reqBegin, payload)))
      inc sent

proc testSampling(dir: string, enabled, warm: bool): CpsFuture[bool] {.cps.} =
  # Two FIFO sources, well before endgame. Only consume
  # requests produced by the real picker, never inject unsolicited data.
  let listener = tcpListen("127.0.0.1", 0)
  let tc = fixture(dir, count = 48, blocks = 16, enabled = enabled, listener = listener)
  let pm = tc.pieceMgr
  let runner = tc.start()
  let started = await tc.events.recv()
  checkWire started.kind == cekStarted and tc.state == csDownloading
  let a = await tc.loopbackSource(listener, 1, warm)
  checkWire pm.raceTracker.raced.len == (if warm: 128 else: 16)
  let b = await tc.loopbackSource(listener, 2, warm)
  for i in 1 .. 16:
    await b.answer(8)
    await a.answer(8)
    # A sampled reply can cross a cancellation on the wire. It must not
    # count towards accepted payload, but the next turn can still proceed.
    while a.peer.bytesDownloaded + b.peer.bytesDownloaded < i * 16 * BlockSize or
        a.peer.inboxBlocks + b.peer.inboxBlocks != 0:
      await cpsSleep(1)
  # When ramping, both FIFO tails can have a partly delivered piece.
  # Wait for the assembled pieces only. Neither source sends more data.
  while pm.optimisticCount > 0 or pm.verifiedCount < pm.completedCount: await cpsSleep(1)
  let minimum = 16 - ord(enabled) - ord(not warm)
  if pm.verifiedCount < minimum:
    raise newException(ValueError, "Expected at least " & $minimum & " complete pieces, got " &
      $pm.verifiedCount & " after " & $pm.downloaded & " unique bytes")
  var partial = 0
  for p in pm.pieces:
    if p.state == psPartial: partial += p.receivedBytes
  checkWire pm.verifiedCount * 16 * BlockSize + partial == pm.downloaded
  let bitfield = pm.generateBitfield()
  var marked = 0
  for pi in 0 ..< pm.totalPieces:
    if pm.pieces[pi].optimisticVerified:
      inc marked
      checkWire pm.pieces[pi].state == psVerified and hasPiece(bitfield, pi)
  checkWire marked == pm.optimisticVerified and marked < pm.verifiedCount
  let extra = (tc.payloadBytesReceived - pm.downloaded) div BlockSize
  let wireExtra = (a.peer.bytesDownloaded + b.peer.bytesDownloaded - pm.downloaded) div BlockSize
  let stats = tc.requestStats()
  checkWire stats.duplicateBytes == extra * BlockSize
  checkWire stats.sampledBytes == stats.duplicateBytes
  checkWire stats.sampledPieces == pm.optimisticVerified
  checkWire stats.sampleRequests >= extra
  checkWire pm.verifiedCount > 0 and not tc.nearEndgame
  checkWire tc.sampleHints.len <= SampleHintLimit
  if enabled:
    checkWire pm.optimisticVerified > 0 and pm.optimisticAccepted == pm.optimisticVerified
    checkWire extra > 0 and extra <= wireExtra and wireExtra <= 256 div SampleSpacing
  else:
    checkWire extra == 0 and wireExtra == 0 and pm.optimisticAccepted == 0
  echo "FIFO sources warm=", warm, " enabled=", enabled, " verified=", pm.verifiedCount,
    " background=", pm.optimisticVerified, " duplicate blocks=", extra,
    " including late replies=", wireExtra, "/256"
  tc.stop()
  await runner
  checkWire tc.state == csStopped and pm.optimisticCount == 0
  a.stream.close()
  b.stream.close()
  listener.close()
  return true

when defined(testOptimisticMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
else:
  let loop = getEventLoop()
let dir = createTempDir("cps-opt-", "")
try:
  for action in Scenario:
    doAssert runCps(withTimeout(testScenario(dir / $action, action), 6000))
    echo "PASS: ", action
  doAssert runCps(withTimeout(testBackpressure(dir / "pressure"), 6000))
  echo "PASS: bounded queue, in-flight visibility and normal overflow verification"
  doAssert runCps(withTimeout(testByteLimit(dir / "bytes"), 10000))
  echo "PASS: detached and queued buffers share the 16 MiB limit"
  testSmallRefill(dir / "refill")
  echo "PASS: small steady refills can sample without exceeding the request window"
  testSamplePacing(dir / "sample-pacing")
  echo "PASS: samples need queue headroom and useful payload to earn another group"
  testAdditionalVoter(dir / "third")
  echo "PASS: a new voter can finish a group after its hint left the queue"
  for warm in [false, true]:
    for enabled in [false, true]:
      doAssert runCps(withTimeout(testSampling(dir / ($warm & $enabled), enabled, warm), 10000))
finally:
  when defined(testOptimisticMt): shutdownMtRuntime(loop)
  removeDir(dir)
