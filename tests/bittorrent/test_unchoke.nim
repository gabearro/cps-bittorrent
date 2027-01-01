## Exercise real upload scheduling and peer events without opening sockets.
include cps/bittorrent/client
import std/options

proc fixture(count: int, state = csDownloading, interested = true, pieces = 1):
    tuple[tc: TorrentClient, peers: seq[PeerConn]] =
  let info = TorrentInfo(name: "demo", totalLength: 4 * pieces, pieceLength: 4,
    pieces: repeat('x', 20 * pieces), files: @[FileEntry(path: "demo", length: 4 * pieces)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = state
  for i in 0 ..< count:
    let p = newPeerConn("127.0.0.1", uint16(6100 + i), info.infoHash,
      tc.peerId, tc.peerEvents)
    p.connGeneration = uint32(i + 1)
    p.state = psActive
    p.peerInterested = interested
    tc.setPeer(p.cachedAddr, p)
    result.peers.add(p)
  result.tc = tc

proc event(tc: TorrentClient, peer: PeerConn, kind: PeerEventKind): CpsVoidFuture {.cps.} =
  await lock(tc.mtx)
  try:
    await tc.handlePeerEvent(PeerEvent(kind: kind, peerAddr: peer.cachedAddr,
      connGeneration: peer.connGeneration))
    doAssert tc.unchokedPeerCount <= MaxUnchokedPeers
  finally:
    unlock(tc.mtx)

proc messages(peer: PeerConn): seq[MessageId] =
  while true:
    let cmd = peer.commands.tryRecv()
    if cmd.isNone: return
    result.add(cmd.get.id)

proc revokeReads(fast, submitted, cancelFirst: bool): CpsVoidFuture {.cps.} =
  # Delay disk completion across a rotation and immediate vacancy. A queued
  # writer reply predates CHOKE and must not also receive a rejection.
  let group = fixture(2, csSeeding, false, pieces = 2)
  let tc = group.tc
  let a = group.peers[0]
  let b = group.peers[1]
  tc.config.uploadPolicy = uspRoundRobin
  tc.config.uploadSlots = 1
  tc.restoreVerifiedPieces(@[true, true])
  let q = newDiskQueue(0, 1)
  tc.disk = q
  a.peerSupportsFastExt = fast
  if fast: a.outboundAllowedFast = @[1'u32]
  await tc.event(a, pekInterested)
  tc.refreshUnchokes(100)
  await tc.event(b, pekInterested)
  doAssert a.messages() == @[msgUnchoke]
  await lock(tc.mtx)
  try:
    # One cache hit is already owned by the writer before CHOKE. Force the
    # other requests to wait on disk so rotation exercises both lifetimes.
    q.cacheWindow(ReadWindow(index: 0, data: "abcd"))
    tc.queueDiskRead(a, 0, 3, 1)
    doAssert q.worker == nil and a.commands.len == 1
    q.clearReadCache()
    for i in 0 .. 2:
      tc.queueDiskRead(a, 0, i, 1)
      if fast: tc.queueDiskRead(a, 1, i, 1)
    doAssert q.uploads.len == 3 + 3 * ord(fast)
    q.cacheWindow(ReadWindow(index: 0, data: "abcd"))
    q.cacheWindow(ReadWindow(index: 1, data: "wxyz"))
    if submitted: q.reading = completedFuture(DiskRead(data: "abcd"))
    if cancelFirst: doAssert tc.cancelQueuedRead(a, 0, 0, 1)
    tc.refreshUnchokes(110)
    doAssert a.amChoking and not b.amChoking
    doAssert q.uploads.len == ord(submitted) + 3 * ord(fast)
    if submitted: doAssert q.uploads.peekFirst().cancelled
    doAssert a.commands.tryRecv().get().id == msgPiece
    if fast and cancelFirst: doAssert a.commands.tryRecv().get().id == msgRejectRequest
    doAssert a.commands.tryRecv().get().id == msgChoke
    if fast:
      for i in ord(cancelFirst) .. 2:
        let r = a.commands.tryRecv().get()
        doAssert r.id == msgRejectRequest and r.reqIndex == 0
        doAssert r.reqBegin == i.uint32 and r.reqLength == 1
    doAssert a.timeline.declined == int64(3 - ord(cancelFirst))
    doAssert not tc.cancelQueuedRead(a, 0, 0, 1)
    await tc.handlePeerEvent(PeerEvent(kind: pekNotInterested, peerAddr: b.cachedAddr,
      connGeneration: b.connGeneration))
    doAssert a.messages() == @[msgUnchoke]
    tc.queueDiskRead(a, 0, 0, 1)  # A new request for the old range is independent.
  finally:
    unlock(tc.mtx)
  await tc.drainDisk()
  if fast:
    for i in 0 .. 2:
      let r = a.commands.tryRecv().get()
      doAssert r.id == msgPiece and r.blockIndex == 1 and r.blockBegin == i.uint32
  let fresh = a.commands.tryRecv().get()
  doAssert fresh.id == msgPiece and fresh.blockIndex == 0 and fresh.blockBegin == 0
  doAssert a.commands.len == 0 and q.uploads.len == 0 and q.uploads.peers.len == 0
  tc.stop()
  tc.releaseTransfers()

proc intervalRates() =
  let (tc, peers) = fixture(7)
  tc.config.uploadSlots = MaxUnchokedPeers  # Classic raw interval ranking.
  peers[6].peerInterested = false
  for turn in 0 ..< 40:
    var before: array[7, bool]
    tc.state = if turn mod 4 < 2: csDownloading else: csSeeding
    for i, peer in peers:
      before[i] = peer.amChoking
      let winner = i div 3 == turn mod 2
      let highRate = if turn == 0: 1_000_000'i64 else: 1000'i64
      let gives = if tc.state == csDownloading: winner else: not winner
      peer.bytesDownloaded += (if gives: highRate else: 1)
      peer.bytesUploaded += (if gives: 1 else: highRate)
    peers[6].bytesDownloaded += 5_000_000
    peers[6].bytesUploaded += 5_000_000
    tc.refreshUnchokes(100.0 + turn.float * 10)
    doAssert tc.unchokedPeerCount == MaxUnchokedPeers
    for i, peer in peers:
      if i div 3 == turn mod 2: doAssert not peer.amChoking
      if i == 6: doAssert peer.amChoking
      doAssert peer.prevBytesDownloaded == peer.bytesDownloaded
      doAssert peer.prevBytesUploaded == peer.bytesUploaded
      let sent = peer.messages()
      if peer.amChoking == before[i]: doAssert sent.len == 0
      elif peer.amChoking: doAssert sent == @[msgChoke]
      else: doAssert sent == @[msgUnchoke]
  echo "PASS: 40 clean rounds use recent download or upload bytes and send only changes"

proc rotation(): CpsVoidFuture {.cps.} =
  let group = fixture(5)
  let tc = group.tc
  tc.config.uploadSlots = MaxUnchokedPeers
  let peers = group.peers
  tc.refreshUnchokes(100)
  let first = tc.optimisticPeerKey
  doAssert first in [peers[3].cachedAddr, peers[4].cachedAddr]
  tc.refreshUnchokes(129.9)
  doAssert tc.optimisticPeerKey == first
  tc.refreshUnchokes(130)
  let second = tc.optimisticPeerKey
  doAssert second != first and second in [peers[3].cachedAddr, peers[4].cachedAddr]
  let promoted = tc.peers[second]
  promoted.bytesDownloaded += 1000
  tc.refreshUnchokes(131)
  doAssert not promoted.amChoking and tc.optimisticPeerKey != second
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  let idle = tc.peers[tc.optimisticPeerKey]
  await tc.event(idle, pekNotInterested)
  doAssert idle.amChoking and tc.unchokedPeerCount == MaxUnchokedPeers
  tc.refreshUnchokes(132)
  let gone = tc.peers[tc.optimisticPeerKey]
  doAssert gone != idle
  await tc.event(idle, pekInterested)
  gone.state = psDisconnected
  gone.commands.close()
  await tc.event(gone, pekDisconnected)
  doAssert not idle.amChoking and tc.unchokedPeerCount == MaxUnchokedPeers
  tc.refreshUnchokes(133)
  doAssert tc.optimisticPeerKey.len > 0 and tc.optimisticPeerKey != gone.cachedAddr
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  echo "PASS: optimistic rotation, promotion, loss of interest and disconnect preserve four slots"

proc eagerSlots(): CpsVoidFuture {.cps.} =
  let group = fixture(7, csSeeding, false)
  let tc = group.tc
  let peers = group.peers
  var i = 0
  while i < peers.len:
    await tc.event(peers[i], pekConnected)
    doAssert peers[i].amChoking == (i >= MaxUnchokedPeers)
    discard peers[i].messages()
    inc i
  await tc.event(peers[5], pekInterested)
  await tc.event(peers[5], pekInterested)
  doAssert peers[5].messages() == @[msgUnchoke]
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  await tc.event(peers[5], pekNotInterested)
  await tc.event(peers[5], pekNotInterested)
  doAssert peers[5].messages() == @[msgChoke]
  tc.refreshUnchokes(10)
  doAssert tc.unchokedPeerCount == 0 and tc.optimisticPeerKey.len == 0
  await tc.event(peers[6], pekInterested)
  doAssert peers[6].messages() == @[msgUnchoke]
  tc.refreshUnchokes(20)
  doAssert tc.unchokedPeerCount == 1 and tc.optimisticPeerKey.len == 0
  echo "PASS: provisional seed grants yield to interest without duplicate commands or slot drift"

proc transition(): CpsVoidFuture {.cps.} =
  let group = fixture(8, csDownloading, false)
  let tc = group.tc
  let peers = group.peers
  var i = 0
  while i < peers.len:
    await tc.event(peers[i], pekInterested)
    inc i
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  tc.pieceMgr.pieces[0].state = psComplete
  tc.pieceMgr.applyVerification(0, true)
  await lock(tc.mtx)
  try:
    await tc.onPieceVerified(0, "")
  finally:
    unlock(tc.mtx)
  doAssert tc.state == csSeeding and tc.unchokedPeerCount == MaxUnchokedPeers
  await tc.event(peers[0], pekNotInterested)
  doAssert peers[0].amChoking and not peers[4].amChoking
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  echo "PASS: switching to seeding accounts for grants already issued while downloading"

proc unavailableWriters() =
  let (tc, peers) = fixture(6)
  peers[0].commands.close()
  peers[0].bytesDownloaded = 1_000_000
  let delayed = peers[1]
  delayed.amChoking = false
  delayed.peerInterested = false
  delayed.commands = newAsyncChannel[PeerMessage](1)
  doAssert delayed.commands.trySend(haveMsg(0))
  tc.refreshUnchokes(10)
  doAssert peers[0].amChoking and not delayed.amChoking
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  doAssert delayed.messages() == @[msgHave]
  tc.refreshUnchokes(20)
  doAssert delayed.amChoking and delayed.messages() == @[msgChoke]
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers
  echo "PASS: closed and temporarily full command queues keep advertised slot state consistent"

proc automaticGrants() =
  let (tc, peers) = fixture(80, csSeeding)
  doAssert tc.config.uploadSlots == 0 and tc.uploadSlotLimit == 4
  tc.refillUploads()
  var now = 100.0
  proc step(link: int) =
    let active = tc.unchokedPeerCount
    doAssert active > 0
    for p in peers:
      if not p.amChoking:
        p.bytesUploaded += min(link div active, 96 * 1024) * 10
      discard p.messages()
    tc.refreshUnchokes(now)
    now += 10
    doAssert 1 <= tc.uploadSlotLimit and tc.uploadSlotLimit <= MaxUploadSlots
    doAssert tc.unchokedPeerCount == tc.uploadSlotLimit
  for i in 0 .. 13: step(16 * 1024 * 1024)
  doAssert tc.uploadSlotLimit == MaxUploadSlots
  # A single physical bandwidth drop, with no change to the limiter.
  for i in 0 .. 25: step(96 * 1024)
  doAssert tc.uploadSlotLimit <= 6
  for i in 0 .. 14: step(16 * 1024 * 1024)
  doAssert tc.uploadSlotLimit == MaxUploadSlots
  let shared = newBandwidthLimiter(uploadBps = 3 * BlockSize, percent = 100)
  tc.bandwidthLimiter = newTransferLimiter(shared)
  step(3 * BlockSize)
  doAssert tc.uploadSlotLimit == 3
  tc.bandwidthLimiter.updateLimits(uploadBps = BlockSize, percent = 100)
  step(BlockSize)
  doAssert tc.uploadSlotLimit == 2
  tc.config.uploadSlots = 7
  step(BlockSize)
  doAssert tc.uploadSlotLimit == 7
  tc.config.uploadSlots = 1
  for i in 0 .. 9: step(BlockSize)
  doAssert tc.unchokedPeerCount == 1
  echo "PASS: automatic slots follow receiver demand, hidden contention, recovery and shared limits"

proc automaticRanking() =
  let (tc, peers) = fixture(15)
  # Wire totals include responses discarded as replays or unsolicited.
  for i, p in peers:
    p.bytesDownloaded = (100 - i) * 1000000
    if i >= 12: p.recordDelivery(10, i * BlockSize)
  tc.refreshUnchokes(10)
  for i, p in peers:
    doAssert (p.lastUploadGrant == tc.uploadRound) == (i >= 12)
  # With capacity exhausted, every interested waiter still gets an offer
  # and a new connection cannot continually skip to the front of the line.
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 4 * BlockSize, percent = 100)
  var seen: array[15, bool]
  for turn in 1 .. 45:
    let now = 10.0 + 10 * turn.float
    for i, p in peers:
      if i >= 12: p.recordDelivery(now, i * BlockSize)
      if not p.amChoking:
        seen[i] = true
        p.bytesUploaded += BlockSize * 10
      discard p.messages()
    tc.refreshUnchokes(now)
    doAssert tc.unchokedPeerCount == 4
    for i in 12 .. 14: doAssert not peers[i].amChoking
  for offered in seen: doAssert offered
  echo "PASS: regular grants reward matched blocks, optimistic turns reach every waiting peer"

proc earlyReciprocity() =
  let (tc, peers) = fixture(8)
  tc.startUploadSampling(100)
  tc.refillUploads()
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers and not tc.uploadCheckSoon
  # Live wire bytes alone are insufficient, e.g. unsolicited payload.
  let p = peers[6]
  doAssert p.amChoking
  p.amInterested = true
  p.peerChoking = false
  p.bytesDownloaded = BlockSize
  tc.considerReciprocity(p)
  doAssert not tc.uploadCheckSoon
  p.recordDelivery(100.5)
  for scenario in 0 .. 8:
    case scenario
    of 0: tc.config.uploadSlots = 4
    of 1: tc.config.uploadPolicy = uspFastest
    of 2: tc.config.uploadPolicy = uspRoundRobin
    of 3: tc.state = csSeeding
    of 4: p.peerChoking = true
    of 5: p.amInterested = false
    of 6: p.peerInterested = false
    of 7: p.slotDraining = true
    else: p.uploadRetrySize = 4
    tc.considerReciprocity(p)
    doAssert not tc.uploadCheckSoon and tc.nextReciprocalCheck == 0
    tc.config.uploadSlots = 0
    tc.config.uploadPolicy = uspReciprocal
    tc.state = csDownloading
    p.peerChoking = false
    p.amInterested = true
    p.peerInterested = true
    p.slotDraining = false
    p.uploadRetrySize = 0
  tc.considerReciprocity(p)
  let cooldown = tc.nextReciprocalCheck
  doAssert tc.uploadCheckSoon and cooldown > 0 and p.amChoking
  tc.refreshUnchokes(101)
  doAssert not p.amChoking and p.lastUploadGrant == tc.uploadRound
  doAssert tc.unchokedPeerCount == MaxUnchokedPeers and not tc.uploadCheckSoon
  var waiting: PeerConn
  for other in peers:
    if other.amChoking: waiting = other
  doAssert waiting != nil
  waiting.amInterested = true
  waiting.peerChoking = false
  waiting.recordDelivery(101.25)
  tc.considerReciprocity(waiting)
  doAssert not tc.uploadCheckSoon and tc.nextReciprocalCheck == cooldown
  tc.nextReciprocalCheck = 0
  tc.considerReciprocity(waiting)
  doAssert tc.uploadCheckSoon
  tc.refreshUnchokes(102)
  doAssert not waiting.amChoking and tc.unchokedPeerCount == MaxUnchokedPeers
  for peer in peers: peer.retirePeer()
  echo "PASS: early reciprocity requires useful work and mutual interest, respects policy, cooldown and slot cap"

proc automaticRecovery() =
  let (tc, peers) = fixture(8, csSeeding)
  tc.refillUploads()
  for turn in 1 .. 5:
    for i, p in peers:
      if not p.amChoking and i >= 4: p.bytesUploaded += 10 * BlockSize
    tc.refreshUnchokes(10 * turn.float)
  for i in 4 .. 7: doAssert peers[i].bytesUploaded > 0
  let before = tc.uploadSlotLimit
  tc.refreshUnchokes(1) # Clock went backwards.
  doAssert tc.uploadSlotLimit == before
  tc.refreshUnchokes(1000) # The process was suspended.
  doAssert tc.uploadSlotLimit == before
  # More open writers than the lowered target. The queued writer can't
  # accept CHOKE. Do not assign a replacement until it accepts the change.
  tc.config.uploadSlots = 2
  var blocked: PeerConn
  for p in peers:
    if not p.amChoking:
      blocked = p
      break
  blocked.commands = newAsyncChannel[PeerMessage](1)
  doAssert blocked.commands.trySend(haveMsg(1))
  blocked.peerInterested = false
  tc.refreshUnchokes(1010)
  doAssert not blocked.amChoking
  # At most the two selected grants plus this unavoidable blocked writer.
  doAssert tc.unchokedPeerCount in 2 .. 3
  discard blocked.messages()
  tc.refreshUnchokes(1020)
  doAssert blocked.amChoking and tc.unchokedPeerCount == 2
  echo "PASS: idle grants yield, clock jumps skip measurement and queued chokes retain ownership"

proc seedDemand() =
  let (tc, peers) = fixture(8, csSeeding)
  tc.refillUploads()
  doAssert tc.uploadCheckSoon
  for i, p in peers:
    doAssert p.amChoking == (i >= 4)
    discard p.messages()
  tc.refreshUnchokes(100)
  let cold = tc.uploadScheduling()
  doAssert cold.probing and cold.granted == 4 and cold.waiting == 4
  doAssert cold.sending == 0 and cold.chokes == 0 and cold.unchokes == 0
  doAssert tc.optimisticPeerKey == peers[3].cachedAddr
  tc.refreshUnchokes(101)
  let switched = tc.uploadScheduling()
  doAssert switched.interested == 8 and switched.payloadBytes == 0
  doAssert switched.chokes == 4 and switched.unchokes == 4
  doAssert switched.target == 4 and tc.unchokedPeerCount == 4
  for i, p in peers:
    if i < 4: doAssert p.messages() == @[msgChoke]
    else:
      doAssert p.messages() == @[msgUnchoke]
      p.bytesUploaded += BlockSize
  tc.refreshUnchokes(102)
  doAssert tc.uploadScheduling.sending == 4
  doAssert tc.uploadScheduling.payloadBytes == 4 * BlockSize
  for i in 4 .. 7: doAssert not peers[i].amChoking
  # The added grants yield no additional payload. A rollback must not
  # sacrifice a productive receiver to make room for an idle probe.
  for i in 4 .. 7: peers[i].bytesUploaded += BlockSize
  tc.refreshUnchokes(103)
  for i in 4 .. 7: doAssert not peers[i].amChoking
  echo "PASS: stale regular and optimistic grants yield together and productive uploads survive rollback"

proc seedVacancies() =
  let (tc, peers) = fixture(7, csSeeding)
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 4 * BlockSize, percent = 100)
  tc.refillUploads()
  # Three productive grants, a silent incumbent, and an older silent
  # waiter ahead of a previously productive receiver and a new arrival.
  for i in 0 .. 2: peers[i].bytesUploaded = BlockSize
  let incumbent = peers[3]
  tc.optimisticPeerKey = incumbent.cachedAddr
  tc.optimisticSince = 99
  incumbent.uploadHistory.dryRounds = 1
  let silent = peers[4]
  silent.uploadHistory = UploadHistory(sampled: true, dryRounds: 2, offered: 1)
  let returning = peers[5]
  returning.bytesUploaded = BlockSize
  returning.prevBytesUploaded = BlockSize
  returning.uploadHistory = UploadHistory(sampled: true, offered: 2)
  let arrival = peers[6]
  tc.uploadRound = 2
  tc.refreshUnchokes(100)
  doAssert tc.optimisticPeerKey == returning.cachedAddr
  doAssert not returning.amChoking and silent.amChoking and arrival.amChoking
  returning.peerInterested = false
  doAssert tc.queueChoke(returning, true)
  tc.refillUploads()
  doAssert not arrival.amChoking and silent.amChoking
  arrival.peerInterested = false
  doAssert tc.queueChoke(arrival, true)
  tc.refillUploads()
  doAssert tc.unchokedPeerCount == 4 and (not silent.amChoking or not incumbent.amChoking)
  echo "PASS: dry probes and vacancies prefer demonstrated or new demand and still fill the last grant"

proc seedBackpressure() =
  let (tc, peers) = fixture(8, csSeeding)
  tc.disk = newDiskQueue(0, 1)
  tc.refillUploads()
  let reading = peers[0]
  let writing = peers[1]
  tc.disk.uploads.addLast(DiskUpload(peer: reading, index: 0, length: 4))
  discard writing.sendPieceBlock(0, 0, "data")
  doAssert writing.hasPendingUpload
  for second in 1 .. 4:
    tc.refreshUnchokes(second.float)
    let stats = tc.uploadScheduling
    doAssert stats.granted == 4 and stats.pending == 2 and stats.sending == 0
    doAssert not reading.amChoking and not writing.amChoking
    doAssert tc.unchokedPeerCount == 4
  tc.disk.uploads.clear()
  writing.retirePeer()
  doAssert tc.uploadBudget.queuedBytes == 0
  echo "PASS: a queued disk read and a paced writer count as real demand without inflating sent bytes"

proc seedBlockedWriters() =
  # Let the initial batch settle before the four new receivers arrive.
  # Counting the first burst again would hide a blocked stream.
  for blocked in [2, 4]:
    let (tc, peers) = fixture(12, csSeeding)
    for i in 4 ..< peers.len: peers[i].peerInterested = false
    tc.startUploadSampling(100)
    tc.refillUploads()
    for i in 0 .. 3:
      peers[i].bytesUploaded = BlockSize
      tc.pieceMgr.uploaded += BlockSize
    tc.refreshUnchokes(110)
    for i in 0 ..< blocked:
      discard peers[i].sendPieceBlock(0, 0, "data")
    for i in blocked .. 3:
      peers[i].bytesUploaded += BlockSize
      tc.pieceMgr.uploaded += BlockSize
    for i in 4 .. 7: peers[i].peerInterested = true
    tc.refillUploads()
    doAssert tc.uploadCheckSoon
    tc.refreshUnchokes(111)
    let stats = tc.uploadScheduling
    doAssert stats.waiting == 4 and stats.pending == blocked
    doAssert stats.sending == 4 - blocked and stats.idle == 0
    doAssert stats.chokes == 0 and stats.unchokes == 4
    doAssert tc.unchokedPeerCount == 8
    for i in 0 .. 7: doAssert not peers[i].amChoking
    # If the new writers also stop, do not keep growing the queue.
    if blocked == 4:
      for i in 4 .. 7: discard peers[i].sendPieceBlock(0, 0, "data")
      for i in 8 .. 11: peers[i].peerInterested = true
      for t in 112 .. 117:
        tc.refreshUnchokes(t.float)
        doAssert tc.unchokedPeerCount == 8 and tc.uploadSlotLimit == 8
        doAssert tc.uploadScheduling.pending == 8
        doAssert not tc.uploadCheckSoon
    for p in peers: p.retirePeer()
  echo "PASS: blocked writers keep their work and allow a bounded group of new receivers"

proc seedProbeGuards() =
  for scenario in 0 .. 5:
    let (tc, peers) = fixture(8, csSeeding)
    let shared = newBandwidthLimiter(uploadBps = 8 * BlockSize, percent = 100)
    tc.bandwidthLimiter = newTransferLimiter(shared)
    var ticket: BandwidthReservation
    case scenario
    of 0: tc.config.uploadSlots = 4
    of 1: tc.config.uploadPolicy = uspRoundRobin
    of 2: tc.state = csDownloading
    of 3: ticket = shared.reserveBandwidth(16 * BlockSize, Upload)
    of 4:
      tc.disk = newDiskQueue(0, 1)
      for i in 0 ..< DiskReadPressure:
        tc.disk.uploads.addLast(DiskUpload(peer: peers[i mod 4], length: 4))
    else: tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 4 * BlockSize, percent = 100)
    tc.startUploadSampling(100)
    tc.refillUploads()
    for i in 0 .. 3: discard peers[i].sendPieceBlock(0, 0, "data")
    tc.refreshUnchokes(101)
    doAssert tc.uploadScheduling.pending == 4
    if scenario == 3: doAssert tc.uploadScheduling.rateLimited
    if scenario == 4: doAssert tc.uploadScheduling.queuePressure
    doAssert tc.unchokedPeerCount == 4 and tc.uploadSlotLimit == 4
    ticket.refund()
    for p in peers: p.retirePeer()
  echo "PASS: blocked-writer trials respect explicit modes, upload limits and queue pressure"

proc sharedCapacity() =
  let (tc, peers) = fixture(12, csSeeding)
  let shared = newBandwidthLimiter(uploadBps = 8 * BlockSize, percent = 100)
  let other = newTransferLimiter(shared)
  tc.bandwidthLimiter = newTransferLimiter(shared)
  tc.startUploadSampling(100)
  tc.refillUploads()
  let ticket = other.reserveBandwidth(16 * BlockSize, Upload)
  doAssert tc.bandwidthLimiter.hasBandwidthWaiters(Upload)
  doAssert not tc.bandwidthLimiter.hasBandwidthWaiters(Download)
  var now = 100
  proc tick() =
    let seconds = if tc.uploadCheckSoon: 1 else: 10
    for p in peers:
      if not p.amChoking:
        p.bytesUploaded += seconds * BlockSize
        tc.pieceMgr.uploaded += seconds * BlockSize
      discard p.messages()
    now += seconds
    tc.refreshUnchokes(now.float)
  for second in 1 .. 3:
    tick()
    doAssert tc.uploadScheduling.rateLimited and tc.uploadScheduling.probing
    doAssert tc.uploadSlotLimit == 4
    doAssert tc.uploadScheduling.chokes == 0 and tc.uploadScheduling.unchokes == 0
  ticket.refund()
  doAssert not tc.bandwidthLimiter.hasBandwidthWaiters(Upload)
  tick()
  doAssert now == 104
  doAssert not tc.uploadScheduling.rateLimited
  doAssert tc.uploadSlotLimit == 8 and tc.unchokedPeerCount == 8
  tick()
  doAssert tc.uploadScheduling.rateLimited and not tc.uploadScheduling.probing
  echo "PASS: shared limits prevent extra grants and released capacity is reused within one probe"

proc steadySeedLimit() =
  let (tc, peers) = fixture(16, csSeeding)
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 8 * BlockSize, percent = 100)
  tc.startUploadSampling(100)
  tc.refillUploads()
  var now = 100.0
  proc tick() =
    let seconds = if tc.uploadCheckSoon: 1 else: 10
    for p in peers:
      if not p.amChoking:
        p.bytesUploaded += seconds * BlockSize
        tc.pieceMgr.uploaded += seconds * BlockSize
      discard p.messages()
    now += seconds.float
    tc.refreshUnchokes(now)
  # Eight receivers each take exactly one eighth of the cap. A scheduled
  # cut to six here would lose a quarter of the payload until rollback.
  for i in 1 .. 4:
    tick()
    doAssert tc.uploadSlotLimit == 8 and tc.unchokedPeerCount == 8
    if i > 1: doAssert tc.uploadScheduling.rateLimited
  # Keep the read queue full across both samples. A grant rotation would
  # withdraw ordinary requests and relieve the pressure between ticks.
  tc.disk = newDiskQueue(0, 1)
  for i in 0 .. 7:
    peers[i].peerSupportsFastExt = true
    peers[i].outboundAllowedFast = @[0'u32]
  for i in 0 ..< DiskReadPressure:
    tc.disk.uploads.addLast(DiskUpload(peer: peers[i mod 8], length: 4))
  tick()
  tick()
  doAssert tc.disk.uploads.len == DiskReadPressure
  doAssert tc.uploadScheduling.queuePressure and tc.uploadSlotLimit < 8
  echo "PASS: a full link keeps productive grants while a backed-up disk can still narrow them"

proc seedTies() =
  # With more waiters than slots, avoid permanently pinning the first
  # equally fast peers. A faster receiver should still win outright.
  for fastest in [false, true]:
    let (tc, peers) = fixture(32, csSeeding)
    if fastest: tc.config.uploadPolicy = uspFastest
    let slots = if fastest: 4 else: 8
    tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = slots * BlockSize, percent = 100)
    tc.startUploadSampling(100)
    tc.refillUploads()
    var now = 100
    while now < 700:
      let seconds = min(700 - now, if tc.uploadCheckSoon: 1 else: 10)
      let grants = tc.unchokedPeerCount
      doAssert grants == (if now == 100: 4 else: slots)
      if fastest: doAssert not peers[0].amChoking
      for i, p in peers:
        if not p.amChoking:
          let blocks = if not fastest: 2 elif i == 0: 5 else: 1
          let bytes = int64(seconds * blocks * (BlockSize div 2))
          p.bytesUploaded += bytes
          tc.pieceMgr.uploaded += bytes
        discard p.messages()
      now += seconds
      tc.refreshUnchokes(now.float)
      let d = tc.uploadScheduling
      doAssert d.untried + d.returning == d.waiting
    let expected = 600 * slots - (slots - 4)
    doAssert tc.pieceMgr.uploaded == int64(expected * BlockSize)
    var total, squares: float
    for i, p in peers:
      doAssert p.bytesUploaded > 0
      if fastest and i == 0: continue
      total += p.bytesUploaded.float
      squares += p.bytesUploaded.float * p.bytesUploaded.float
    let count = peers.len - ord(fastest)
    doAssert total * total / (count.float * squares) > 0.75
  echo "PASS: saturated seeds share tied grants, preserve faster receivers and deliver full payload"

proc seedProbeAtLimit() =
  let (tc, peers) = fixture(8, csSeeding)
  tc.config.uploadPolicy = uspFastest
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 4 * BlockSize, percent = 100)
  tc.startUploadSampling(100)
  tc.refillUploads()
  var now = 100.0
  proc tick() =
    let seconds = if tc.uploadCheckSoon: 1 else: 10
    for i, p in peers:
      if i >= 4 and not p.amChoking:
        p.bytesUploaded += seconds * BlockSize
        tc.pieceMgr.uploaded += seconds * BlockSize
      discard p.messages()
    now += seconds.float
    tc.refreshUnchokes(now)
    doAssert tc.unchokedPeerCount == 4
  # All peers have been offered a slot. The ordinary 30-second rotation
  # replaces one productive grant with a peer that is still silent.
  while now < 132: tick()
  doAssert tc.uploadScheduling.returning == 0
  doAssert tc.uploadScheduling.rateLimited and tc.uploadScheduling.chokes == 1
  doAssert tc.uploadScheduling.untried == 0 and tc.uploadCheckSoon
  tick()
  doAssert tc.uploadScheduling.sending == 3 and tc.uploadCheckSoon
  tick()
  doAssert now == 134
  for i in 4 .. 7: doAssert not peers[i].amChoking
  doAssert not tc.uploadCheckSoon
  echo "PASS: a silent optimistic replacement at the cap costs two short observations"

proc sparseDemand() =
  # Three requesters, many silent peers and a late fourth requester.
  # Once the optimistic slot becomes productive, keep all four even
  # across several minutes of failed probes and 30-second rotations.
  let (tc, peers) = fixture(32, csSeeding)
  let late = peers[^1]
  late.peerInterested = false
  tc.startUploadSampling(100)
  tc.refillUploads()
  var now = 100.0
  proc tick() =
    let seconds = if tc.uploadCheckSoon: 1 else: 10
    for i, p in peers:
      if not p.amChoking and (i < 3 or p == late):
        let bytes = BlockSize * seconds
        p.bytesUploaded += bytes
        tc.pieceMgr.uploaded += bytes
      discard p.messages()
    now += seconds.float
    tc.refreshUnchokes(now)
    doAssert tc.unchokedPeerCount <= tc.uploadSlotLimit
    for i in 0 .. 2: doAssert not peers[i].amChoking
  for i in 0 ..< 50: tick()
  doAssert not tc.uploadCheckSoon and tc.uploadScheduling.untried == 0
  late.peerInterested = true
  tc.refillUploads()
  doAssert tc.uploadCheckSoon
  for i in 0 ..< 2:
    if late.amChoking: tick()
  doAssert not late.amChoking
  var probes = 0
  for i in 0 ..< 80:
    tick()
    doAssert not late.amChoking
    if tc.uploadCheckSoon: inc probes
  doAssert probes < 10 and tc.uploadSlotLimit == 5
  echo "PASS: a new requester skips repeat idle probes and retains a productive grant through rotations"

proc seedSampling() =
  let (tc, peers) = fixture(8, csSeeding)
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = 8 * BlockSize, percent = 100)
  tc.pieceMgr.uploaded = 50 * BlockSize
  tc.startUploadSampling(100)
  tc.refillUploads()
  # A departed peer's final write remains in aggregate delivery. Historic
  # bytes from before this sampling window must not be added again.
  tc.pieceMgr.uploaded += 8 * BlockSize
  for i in 0 .. 3: peers[i].bytesUploaded += 2 * BlockSize
  tc.delPeer(peers[0].cachedAddr)
  tc.refreshUnchokes(101)
  let d = tc.uploadScheduling
  doAssert d.intervalSeconds == 1 and d.payloadBytes == 8 * BlockSize
  doAssert d.sending == 3 and d.granted == 4 and d.waiting == 3
  doAssert d.rateLimited and d.target == 4
  tc.refreshUnchokes(102)
  doAssert tc.uploadScheduling.payloadBytes == 0
  doAssert not tc.uploadScheduling.rateLimited
  for mode in [csDownloading, csSeeding]:
    let (other, _) = fixture(12, mode)
    if mode == csSeeding: other.config.uploadPolicy = uspRoundRobin
    other.refillUploads()
    doAssert not other.uploadCheckSoon
    other.config.uploadSlots = 3
    other.config.uploadPolicy = uspFastest
    other.refreshUnchokes(100)
    doAssert not other.uploadCheckSoon and other.unchokedPeerCount == 3
  echo "PASS: first interval and departed bytes are measured once, explicit policies keep their cadence"

proc liveSeedDemand(): CpsVoidFuture {.cps.} =
  let group = fixture(8, csSeeding, false)
  let tc = group.tc
  let worker = tc.unchokeLoop(probeMs = 10)
  while tc.uploadWake == nil: await cpsSleep(1)
  for p in group.peers:
    await tc.event(p, pekInterested)
  # A repeated INTERESTED is neither fresh demand nor a reason to postpone
  # a waiter. Keep the ten-second timer intact and shorten only the probe.
  while tc.uploadRound < 2:
    await tc.event(group.peers[0], pekInterested)
    await cpsSleep(1)
  for i, p in group.peers: doAssert p.amChoking == (i < 4)
  doAssert not tc.uploadScheduling.probing
  tc.stop()
  await worker
  echo "PASS: demand wakes an idle seed, batches duplicate interest and returns to the normal timer"

proc actualLoop(): CpsVoidFuture {.cps.} =
  let group = fixture(6, csSeeding)
  let tc = group.tc
  let peers = group.peers
  let worker = tc.unchokeLoop(3)
  var turn = 1
  while turn <= 12:
    for i, peer in peers:
      peer.peerInterested = (i + turn) mod peers.len < MaxUnchokedPeers
      peer.bytesUploaded = turn
    while peers[0].prevBytesUploaded != turn:
      await cpsSleep(1)
    doAssert tc.unchokedPeerCount == MaxUnchokedPeers
    for peer in peers:
      doAssert peer.amChoking != peer.peerInterested
    inc turn
  tc.stop()
  await worker
  echo "PASS: live CPS timer runs fresh rounds and exits on stop"

proc exercise(): CpsVoidFuture {.cps.} =
  await cpsYield()
  for fast in [false, true]:
    for submitted in [false, true]:
      for cancelFirst in [false, true]:
        await revokeReads(fast, submitted, cancelFirst)
  echo "PASS: CHOKE retires old reads once, preserving Allowed Fast and fresh requests"
  intervalRates()
  await rotation()
  await eagerSlots()
  await transition()
  unavailableWriters()
  automaticGrants()
  automaticRanking()
  earlyReciprocity()
  automaticRecovery()
  seedDemand()
  seedVacancies()
  seedBackpressure()
  seedBlockedWriters()
  seedProbeGuards()
  sharedCapacity()
  steadySeedLimit()
  seedTies()
  seedProbeAtLimit()
  sparseDemand()
  seedSampling()
  await liveSeedDemand()
  await actualLoop()

when defined(testUnchokeMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
try:
  let run = withTimeout(exercise(), 5000)
  runCps(run)
  run.read()
finally:
  when defined(testUnchokeMt): shutdownMtRuntime(loop)
