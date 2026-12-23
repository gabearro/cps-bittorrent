## Exercise real upload scheduling and peer events without opening sockets.
include cps/bittorrent/client
import std/options

proc fixture(count: int, state = csDownloading, interested = true):
    tuple[tc: TorrentClient, peers: seq[PeerConn]] =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    pieces: repeat('x', 20), files: @[FileEntry(path: "demo", length: 4)])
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

proc intervalRates() =
  let (tc, peers) = fixture(7)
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
  intervalRates()
  await rotation()
  await eagerSlots()
  await transition()
  unavailableWriters()
  await actualLoop()

when defined(testUnchokeMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
try:
  let run = withTimeout(exercise(), 5000)
  runCps(run)
  run.read()
finally:
  when defined(testUnchokeMt): shutdownMtRuntime(loop)
