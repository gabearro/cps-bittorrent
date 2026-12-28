## Request ownership and admission through the real scheduler. No sockets.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/tempfiles

proc fixture(count = 1, blocks = 1): TorrentClient =
  let length = blocks * BlockSize
  let total = int64(length * count)
  var info = TorrentInfo(name: "test-request-mgmt", totalLength: total, pieceLength: length,
    files: @[FileEntry(path: "test-request-mgmt", length: total)])
  let digest = sha1mod.sha1(newString(length))
  for i in 0 ..< count:
    for b in digest: info.pieces.add(char(b))
  var config = defaultConfig()
  config.listenPort = 0
  config.enableDht = false
  config.enableLsd = false
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.state = csDownloading

proc testPeer(client: TorrentClient, port: uint16 = 5001): PeerConn =
  result = newPeerConn("127.0.0.1", port, client.metainfo.info.infoHash,
    client.peerId, client.peerEvents)
  result.state = psActive
  result.wasConnected = true
  result.peerChoking = false
  result.peerBitfield = newBitfield(client.pieceMgr.totalPieces)
  for pi in 0 ..< client.pieceMgr.totalPieces: setPiece(result.peerBitfield, pi)
  client.setPeer(result.cachedAddr, result)
  client.updateAvailability(result.peerBitfield, true)
  inc client.connectedPeerCount

proc deliver(client: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peer.cachedAddr
  evt.connGeneration = peer.connGeneration
  runCps(lock(client.mtx))
  try:
    let operation = client.handlePeerEvent(move(evt))
    runCps(operation)
    operation.read()
  finally:
    unlock(client.mtx)

discard getEventLoop()

block discoveryStandby:
  let client = fixture(count = 4)
  let peer = client.testPeer()
  peer.peerChoking = true
  peer.amInterested = true
  peer.interestCandidate = 1
  doAssert not client.setDownloadStandby(true, 1)
  client.webSeedPiece = 1
  doAssert not client.setDownloadStandby(true)
  client.webSeedPiece = 0
  doAssert client.setDownloadStandby(true, 0)
  doAssert client.inDownloadStandby and client.reserveWebPiece() == -1
  doAssert peer.amInterested and client.state == csDownloading
  peer.peerChoking = false
  client.requestBlocks(peer)
  client.refillPeerQueues()
  doAssert peer.pendingRequests == 0 and client.requestTarget(peer) == 0
  doAssert not client.queueBlock(peer, peer.cachedAddr, 0, 0, BlockSize)
  doAssert client.setDownloadStandby(false)
  doAssert peer.pendingRequests > 0 and not client.inDownloadStandby
  doAssert not client.setDownloadStandby(true)
  doAssert client.setDownloadStandby(false)
  let racing = fixture()
  let available = racing.testPeer()
  available.interestCandidate = 1
  available.amInterested = true
  doAssert not racing.setDownloadStandby(true)
  doAssert racing.reserveWebPiece() >= 0
  echo "PASS: standby preserves interest, gates peer and web requests and rejects stale transitions"

block testStaleRequestTimeout:
  let client = fixture()
  let peer = client.testPeer()
  # A long idle period before the first request must not age that request.
  peer.lastPieceTime = epochTime() - 3 * StaleRequestTimeoutSec
  client.requestBlocks(peer)
  let started = peer.requestProgressAt
  client.refreshRequests(started + StaleRequestTimeoutSec - 1)
  doAssert peer.activeRequests == @[(0, 0)] and peer.pendingRequests == 1
  client.refreshRequests(started + StaleRequestTimeoutSec + 1)
  doAssert peer.activeRequests.len == 0 and peer.pendingRequests == 0
  doAssert client.peerScheduling(peer).timedOut == 1 and peer.requestRetryAt > 0
  doAssert client.pieceRequests(0).requestCount == 0
  doAssert client.pieceMgr.getNeededBlocks(0).len == 1
  echo "PASS: stale recovery measures outstanding work and releases ownership (#72)"

block testPendingRequestsSync:
  let client = fixture(count = 3, blocks = 2)
  let peer = client.testPeer()
  for (pi, offset) in [(0, 0), (0, BlockSize), (1, 0)]:
    doAssert client.queueBlock(peer, peer.cachedAddr, pi, offset, BlockSize)
  peer.peerChoking = true # Suppress automatic refill without removing existing requests.
  client.deliver(peer, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert peer.pendingRequests == 2 and peer.activeRequests.len == 2
  # A replay, a never-requested piece, and a reject with a mismatched
  # length must all leave the remaining requests untouched.
  client.deliver(peer, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  client.deliver(peer, PeerEvent(kind: pekBlock, blockIndex: 2, blockData: newString(BlockSize)))
  client.deliver(peer, PeerEvent(kind: pekRejectRequest, reqIndex: 2, reqLength: BlockSize))
  client.deliver(peer, PeerEvent(kind: pekRejectRequest, reqIndex: 1, reqLength: 1))
  doAssert peer.pendingRequests == 2 and peer.activeRequests.len == 2
  doAssert client.pieceMgr.downloaded == BlockSize and client.pieceMgr.pieces[2].state == psEmpty
  client.deliver(peer, PeerEvent(kind: pekRejectRequest, reqIndex: 1, reqLength: BlockSize))
  doAssert peer.pendingRequests == 1 and peer.activeRequests == @[(0, BlockSize)]
  doAssert client.pieceRequests(1).requestCount == 0
  echo "PASS: unsolicited replies and mismatched rejects preserve outstanding requests (#73)"

block testPieceValidation:
  let client = fixture(blocks = 2)
  let dir = createTempDir("cps-request-mgmt-", "")
  try:
    client.storageMgr = newStorageManager(client.metainfo.info, dir)
    client.storageMgr.openFiles()
    let peer = client.testPeer()
    for valid in [false, true]:
      peer.peerChoking = false
      client.requestBlocks(peer)
      doAssert peer.pendingRequests == 2
      peer.peerChoking = true
      client.deliver(peer, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
      doAssert peer.pendingRequests == 1 and peer.activeRequests == @[(0, BlockSize)]
      var last = newString(BlockSize)
      if not valid: last[0] = 'x'
      client.deliver(peer, PeerEvent(kind: pekBlock, blockBegin: BlockSize, blockData: move(last)))
      doAssert peer.pendingRequests == 0 and peer.activeRequests.len == 0
      doAssert client.pieceRequests(0).requestCount == 0
      if valid:
        doAssert client.pieceMgr.pieces[0].state == psVerified and client.state == csSeeding
        doAssert client.storageMgr.readBlock(0, 0, 2 * BlockSize) == newString(2 * BlockSize)
      else:
        doAssert client.pieceMgr.pieces[0].state == psEmpty and client.state == csDownloading
        doAssert client.pieceMgr.getNeededBlocks(0).len == 2
  finally:
    client.releaseTransfers()
    removeDir(dir)
  echo "PASS: failed piece verification reopens both blocks and a valid retry commits (#74)"

block testUnsolicitedBlockRejected:
  let client = fixture(blocks = 2)
  let owner = client.testPeer()
  let other = client.testPeer(5002)
  other.peerChoking = true
  doAssert client.queueBlock(owner, owner.cachedAddr, 0, 0, BlockSize)
  client.deliver(other, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert client.pieceMgr.downloaded == 0 and owner.pendingRequests == 1
  doAssert client.pieceMgr.getRacingPeers(0, 0) == @[owner.cachedAddr]
  client.deliver(owner, PeerEvent(kind: pekChoke))
  client.deliver(owner, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert client.pieceMgr.downloaded == 0 and client.pieceMgr.pieces[0].receivedBytes == 0
  doAssert client.pieceRequests(0).requestCount == 0 and owner.pendingRequests == 0
  echo "PASS: another peer's block and a late canceled reply cannot write piece state (#76)"

block testEndgameRequestsTracked:
  let client = fixture()
  let first = client.testPeer()
  let second = client.testPeer(5002)
  client.requestBlocks(first)
  doAssert client.pieceMgr.inEndgame()
  client.requestBlocks(second)
  client.requestBlocks(second)
  for peer in [first, second]:
    doAssert peer.activeRequests == @[(0, 0)] and peer.pendingRequests == 1
  doAssert client.pieceRequests(0).requestCount == 2
  client.deliver(first, PeerEvent(kind: pekRejectRequest, reqLength: BlockSize))
  doAssert first.pendingRequests == 0 and second.pendingRequests == 1
  doAssert client.pieceMgr.getRacingPeers(0, 0) == @[second.cachedAddr]
  echo "PASS: endgame tracks each racer once and a reject preserves the other owner (#86)"

block fastChokeWaitsForAnswers:
  let client = fixture(count = 2)
  let p = client.testPeer()
  p.peerSupportsFastExt = true
  p.extensions.reqq = 1
  doAssert client.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  client.deliver(p, PeerEvent(kind: pekAllowedFast, haveIndex: 1))
  client.deliver(p, PeerEvent(kind: pekChoke))
  doAssert p.activeRequests == @[(0, 0)] and p.commands.len == 1
  doAssert client.pieceMgr.getNeededBlocks(0).len == 0
  client.deliver(p, PeerEvent(kind: pekRejectRequest, reqLength: BlockSize))
  doAssert p.activeRequests == @[(1, 0)] and p.commands.len == 2
  doAssert client.pieceMgr.getNeededBlocks(0).len == 1
  doAssert p.requestRetryAt == 0 and client.peerScheduling(p).rejected == 0
  client.deliver(p, PeerEvent(kind: pekRejectRequest, reqIndex: 1, reqLength: BlockSize))
  doAssert p.pendingRequests == 0 and client.peerScheduling(p).rejected == 1
  echo "PASS: a Fast choke preserves ownership until rejection and leaves allowed work eligible"

block fastCancelledReplies:
  let client = fixture(blocks = 2)
  let p = client.testPeer()
  p.peerSupportsFastExt = true
  doAssert client.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  doAssert client.releaseRequests(p, p.cachedAddr, cancel = true)
  client.deliver(p, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert p.state == psActive and client.pieceMgr.downloaded == 0
  # A seek can cancel and reissue the same request before a REJECT arrives.
  doAssert client.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  doAssert client.releaseRequests(p, p.cachedAddr, cancel = true)
  doAssert client.queueBlock(p, p.cachedAddr, 0, 0, BlockSize)
  client.deliver(p, PeerEvent(kind: pekRejectRequest, reqLength: BlockSize))
  doAssert p.activeRequests == @[(0, 0)] and p.requestRetryAt == 0
  client.deliver(p, PeerEvent(kind: pekChoke))
  for i in 0..1:
    client.deliver(p, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert p.state == psActive and client.pieceMgr.downloaded == BlockSize
  doAssert client.peerBlockBytes == BlockSize and p.pendingRequests == 0
  client.deliver(p, PeerEvent(kind: pekBlock, blockBegin: BlockSize, blockData: newString(BlockSize)))
  doAssert p.state == psDisconnected and p.commands.isClosed
  doAssert client.pieceMgr.downloaded == BlockSize
  client.deliver(p, PeerEvent(kind: pekDisconnected))
  doAssert client.connectedPeerCount == 0 and client.peers.len == 0
  echo "PASS: crossed Fast replies preserve the new request and an unsolicited block retires the peer"

block fastNegotiation:
  let client = fixture()
  for msg in [haveAllMsg(), haveNoneMsg(), suggestPieceMsg(0), allowedFastMsg(0),
              rejectRequestMsg(0, 0, BlockSize)]:
    let p = newPeerConn("127.0.0.1", 5001, client.metainfo.info.infoHash,
      client.peerId, client.peerEvents)
    p.bandwidthLimiter = client.bandwidthLimiter
    let stream = newBufferStream()
    var handshake = encodeHandshake(p.infoHash, generatePeerId(), supportExtensions = false)
    handshake[27] = '\0'
    runCps(stream.write(handshake & encodeMessage(msg)))
    stream.signalEof()
    stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture = completedVoidFuture()
    let operation = withTimeout(p.runIncoming(stream), 2000)
    runCps(operation)
    operation.read()
    var rejected = false
    while not client.peerEvents.isEmpty:
      let event = client.peerEvents.tryRecv().unsafeGet
      case event.kind
      of pekError: rejected = "without negotiation" in event.errMsg
      of pekHandshake, pekConnected, pekDisconnected: discard
      else: doAssert false, $event.kind
    doAssert rejected and stream.closed
  echo "PASS: Fast-only frames are rejected at the wire reader without negotiation"

block mixedHttpRace:
  let client = fixture(blocks = 3)
  let pm = client.pieceMgr
  let lead = client.testPeer()
  let helper = client.testPeer(5002)
  doAssert client.queueBlock(lead, lead.cachedAddr, 0, BlockSize, BlockSize)
  var offsets: seq[int]
  var bytes: int
  discard client.webRanges(newWebSeed("http://fixture.invalid/tail"), 0, offsets, bytes)
  doAssert offsets == @[0, 2 * BlockSize] and pm.inEndgame
  client.requestBlocks(helper)
  doAssert helper.activeRequests == @[(0, 0)]
  doAssert client.releaseRequests(helper, helper.cachedAddr, cancel = true)
  doAssert pm.inEndgame and pm.getNeededBlocks(0).len == 0
  client.requestBlocks(helper)
  for offset in offsets: pm.cancelBlockRequest(0, offset, web = true)
  doAssert pm.getNeededBlocks(0) == @[(2 * BlockSize, BlockSize)]
  doAssert client.releaseRequests(helper, helper.cachedAddr, cancel = true)
  doAssert client.releaseRequests(lead, lead.cachedAddr, cancel = true)
  doAssert pm.getNeededBlocks(0).len == 3 and not pm.pieces[0].hasRequests
  echo "PASS: HTTP and peer releases preserve each other and free only unowned ranges"

block testOversizedPieceRejected:
  let client = fixture()
  let peer = newPeerConn("127.0.0.1", 5001, client.metainfo.info.infoHash,
    client.peerId, client.peerEvents)
  peer.bandwidthLimiter = client.bandwidthLimiter
  let stream = newBufferStream()
  let wire = encodeHandshake(peer.infoHash, generatePeerId(), supportExtensions = false) &
    encodeMessage(pieceMsg(0, 0, newString(MaxBlockSize))) &
    encodeMessage(pieceMsg(1, 0, newString(MaxBlockSize + 1)))
  runCps(stream.write(wire))
  stream.signalEof()
  # Discard the local handshake reply instead of echoing it to the reader.
  stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture = completedVoidFuture()
  let operation = withTimeout(peer.runIncoming(stream), 2000)
  runCps(operation)
  operation.read()
  var blocks, errors = 0
  while client.peerEvents.len > 0:
    let event = client.peerEvents.tryRecv().unsafeGet
    case event.kind
    of pekBlock:
      doAssert event.blockIndex == 0 and event.blockData.len == MaxBlockSize
      inc blocks
    of pekError:
      doAssert "piece block too large" in event.errMsg, event.errMsg
      inc errors
    else: discard
  doAssert blocks == 1 and errors == 1 and stream.closed
  echo "PASS: the wire reader accepts the maximum payload and rejects one extra byte (#89)"

block testHolepunchConnectionLimits:
  let client = fixture()
  const host = "127.0.0.1"
  const port = 5003'u16
  let key = peerKey(host, port)
  # Isolate the total limit, the combination of established and pending
  # peers, and the half-open limit with one overall slot still available.
  for (limit, connected, pending) in [(2, 2, 0), (2, 1, 1), (MaxHalfOpen + 1, 0, MaxHalfOpen)]:
    client.config.maxPeers = limit
    client.connectedPeerCount = connected
    client.halfOpenCount = pending
    doAssert not client.canAdmitPeer(key)
    doAssert not runCps(client.addPeer(host, port, srcTracker))
    doAssert not runCps(client.addPeer(host, port, srcHolepunch, bypassBackoff = true))
    doAssert client.connectedPeerCount == connected and client.halfOpenCount == pending
    doAssert client.peers.len == 0 and client.nextConnGeneration == 0
    # Check the positive boundary without allowing a socket to open.
    if pending > 0: dec client.halfOpenCount
    else: dec client.connectedPeerCount
    doAssert client.canAdmitPeer(key)
  echo "PASS: bypassing retry backoff preserves maxPeers and MaxHalfOpen"

echo "All request management tests passed."
