## Exercise the same scheduler and events as the live client, with no sockets.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[tempfiles, importutils, options]

proc runChecked(operation: CpsVoidFuture) =
  runCps(operation)
  operation.read()

proc makeClient(pieceCount = 1, blocksPerPiece = 1, partialBytes = 0): TorrentClient =
  let length = BlockSize * blocksPerPiece
  let total = length * pieceCount
  let info = TorrentInfo(name: "demo", totalLength: total, pieceLength: length,
    files: @[FileEntry(path: "demo", length: total)], pieces: repeat('x', 20 * pieceCount))
  var config = defaultConfig()
  config.partialBytes = partialBytes
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.state = csDownloading

proc addTestPeer(tc: TorrentClient, port: uint16, limit = 1, ip = "127.0.0.1"): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  result.state = psActive
  result.peerChoking = false
  result.extensions.reqq = limit
  if tc.pieceMgr != nil:
    result.peerBitfield = newBitfield(tc.pieceMgr.totalPieces)
    for i in 0 ..< tc.pieceMgr.totalPieces: setPiece(result.peerBitfield, i)
  tc.setPeer(peerKey(result.ip, result.port), result)

proc sendEvent(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peerKey(p.ip, p.port)
  runChecked(lock(tc.mtx))
  try:
    runChecked(tc.handlePeerEvent(evt))
  finally:
    unlock(tc.mtx)

discard getEventLoop()

block lockedPeerTelemetry:
  let tc = makeClient()
  let first = tc.addTestPeer(6881)
  let inactive = tc.addTestPeer(6882)
  let last = tc.addTestPeer(6883)
  first.pendingRequests = 1
  inactive.pendingRequests = 7
  inactive.state = psHandshaking
  last.pendingRequests = 2
  var snapshot, observed: seq[PeerConn]
  for p in tc.activePeers: snapshot.add(p)
  for p in tc.activePeersLocked: observed.add(p)
  doAssert observed == snapshot and observed == @[first, last]
  doAssert tc.requestStats().pendingRequests == 3
  first.state = psDisconnected
  doAssert tc.requestStats().pendingRequests == 2

block connectionSlots:
  let tc = makeClient()
  tc.config.maxPeers = 2
  let a = tc.addTestPeer(5001)
  let b = tc.addTestPeer(5002)
  a.peerBitfield = @[]
  b.peerBitfield = @[]
  tc.halfOpenCount = 2
  doAssert not tc.hasPeerSlot
  doAssert not runCps(tc.addPeer("127.0.0.2", 5003))
  let incoming = newBufferStream()
  tc.handleIncomingPeer(incoming, "127.0.0.3", 5004)
  doAssert incoming.closed and tc.peers.len == 2
  tc.sendEvent(a, PeerEvent(kind: pekConnected))
  tc.sendEvent(a, PeerEvent(kind: pekConnected))
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 1 and not tc.hasPeerSlot
  tc.sendEvent(b, PeerEvent(kind: pekConnected))
  doAssert tc.connectedPeerCount == 2 and tc.halfOpenCount == 0 and not tc.hasPeerSlot
  tc.sendEvent(b, PeerEvent(kind: pekDisconnected))
  tc.sendEvent(b, PeerEvent(kind: pekDisconnected))
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0 and tc.hasPeerSlot
  echo "PASS: simultaneous handshakes reserve slots, duplicate events leave counts intact"

block simultaneousOpen:
  let tc = makeClient()
  tc.config.maxPeers = 1
  let old = tc.addTestPeer(5010)
  old.state = psConnecting
  tc.halfOpenCount = 1
  let key = peerKey(old.ip, old.port)
  tc.hp.markInFlight(key)
  let incoming = newBufferStream()
  tc.handleIncomingPeer(incoming, old.ip, old.port, ptUtp)
  doAssert not incoming.closed and tc.peers[key] != old
  doAssert old.commands.isClosed and old.state == psDisconnected
  doAssert tc.peers[key].source == srcHolepunch
  tc.sendEvent(old, PeerEvent(kind: pekDisconnected))
  doAssert tc.halfOpenCount == 1 and tc.connectedPeerCount == 0
  doAssert tc.peers.len == 1 and tc.peerKeysCached == @[key]
  tc.releaseTransfers()
  doAssert incoming.closed
  echo "PASS: simultaneous-open replacement keeps the same slot and retires the old dial"

block earlyAvailability:
  let dir = createTempDir("cps-scheduler-", "")
  try:
    let info = "d6:lengthi8e4:name4:demo12:piece lengthi4e6:pieces40:" & repeat('x', 40) & "e"
    var config = defaultConfig()
    config.downloadDir = dir
    let tc = newMagnetClient(sha1mod.sha1(info), @[], "", config)
    tc.state = csDownloading
    let seed = tc.addTestPeer(5100)
    seed.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions, info.len))
    tc.sendEvent(seed, PeerEvent(kind: pekExtHandshake, extRegistry: seed.extensions))
    let left = tc.addTestPeer(5101)
    let right = tc.addTestPeer(5102)
    let none = tc.addTestPeer(5103)
    let departed = tc.addTestPeer(5104)
    let partial = tc.addTestPeer(5105)
    let withdrawn = tc.addTestPeer(5106)
    tc.sendEvent(seed, PeerEvent(kind: pekHaveAll))
    tc.sendEvent(left, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
    tc.sendEvent(right, PeerEvent(kind: pekHave, haveIndex: 1))
    tc.sendEvent(none, PeerEvent(kind: pekHaveAll))
    tc.sendEvent(none, PeerEvent(kind: pekHaveNone))
    tc.sendEvent(partial, PeerEvent(kind: pekHaveAll))
    tc.sendEvent(partial, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
      extPayload: encodeLtDonthave(MaxMessageSize * 8)))
    doAssert partial.peerBitfield.len == 0
    for pi in [0, 0, 1]:
      tc.sendEvent(partial, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
        extPayload: encodeLtDonthave(pi)))
    tc.sendEvent(partial, PeerEvent(kind: pekHave, haveIndex: 1))
    doAssert partial.pendingHaveAll and partial.peerPieceCount(0) == 0
    doAssert partial.pieceInventory.total == 0
    # A transport upgrade can straddle metadata installation. The cached
    # bitfield must still be interpreted relative to its HAVE_ALL baseline.
    let reconnect = tc.addTestPeer(5107)
    reconnect.state = psHandshaking
    tc.utpReconnectState[reconnect.cachedAddr] = UtpReconnectSnapshot(
      remotePeerId: reconnect.remotePeerId, pendingHaveAll: partial.pendingHaveAll,
      peerBitfield: partial.peerBitfield)
    tc.sendEvent(withdrawn, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
    tc.sendEvent(withdrawn, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
      extPayload: encodeLtDonthave(0)))
    # The reader marks a closed transport before its queued disconnect
    # reaches the client, potentially while metadata is being installed.
    tc.sendEvent(departed, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
    departed.state = psDisconnected
    tc.sendEvent(seed, PeerEvent(kind: pekExtMessage, extName: UtMetadataName,
      extPayload: encodeMetadataData(0, info.len, info)))
    doAssert tc.pieceMgr != nil
    tc.storageMgr.closeFiles()
    doAssert tc.availability == @[2, 3], $tc.availability
    doAssert seed.amInterested and left.amInterested and right.amInterested
    doAssert not none.amInterested and not withdrawn.amInterested
    doAssert partial.amInterested and partial.peerBitfield == @[0x40'u8]
    doAssert partial.pieceInventory == (2, 1) and seed.pieceInventory == (2, 2)
    doAssert left.peerPieceCount(2) == 1 and right.peerPieceCount(2) == 1
    doAssert none.peerPieceCount(2) == 0 and withdrawn.peerPieceCount(2) == 0
    doAssert departed.peerPieceCount(2) == 0
    doAssert seed.pendingRequests + left.pendingRequests +
             right.pendingRequests + partial.pendingRequests >= 2
    tc.sendEvent(departed, PeerEvent(kind: pekDisconnected))
    doAssert tc.availability == @[2, 3], $tc.availability
    left.state = psDisconnected
    tc.sendEvent(left, PeerEvent(kind: pekDisconnected))
    doAssert tc.availability == @[1, 3], $tc.availability
    reconnect.state = psActive
    tc.sendEvent(reconnect, PeerEvent(kind: pekConnected))
    doAssert reconnect.peerBitfield == @[0x40'u8] and reconnect.amInterested
    doAssert reconnect.pieceInventory == (2, 1)
    doAssert tc.availability == @[1, 4], $tc.availability
  finally:
    removeDir(dir)
  echo "PASS: magnet peers retain availability announced before metadata"

block peerPieceCount:
  let tc = makeClient(11)
  let p = tc.addTestPeer(5110)
  p.peerChoking = true
  # Directly constructed bitfields have no managed count. Read the actual
  # bytes on every query, including when a short field has missing pieces.
  doAssert tc.peerIsSeed(p)
  p.peerBitfield[0] = 0
  doAssert p.peerPieceCount(11) == 3 and not tc.peerIsSeed(p)
  p.peerBitfield = @[0xff'u8]
  doAssert p.peerPieceCount(11) == 8 and p.peerPieceCount(5) == 5
  p.peerBitfield.setLen(0)
  template verify(have: int) =
    doAssert p.peerPieceCount(11) == have
    doAssert p.peerPieceCount(11) == countPieces(p.peerBitfield, min(11, p.peerBitfield.len * 8))
    doAssert tc.peerIsSeed(p) == (have == 11)
  # The last five bits are padding, including on an oversized replacement.
  tc.sendEvent(p, PeerEvent(kind: pekBitfield, bitfield: @[0xf0'u8, 0x1f, 0xff]))
  verify(4)
  for i in [10, 10, 11]:
    tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: i.uint32))
    verify(5)
  for i in [10, 10, 11]:
    tc.sendEvent(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
      extPayload: encodeLtDonthave(i)))
    verify(4)
  tc.sendEvent(p, PeerEvent(kind: pekHaveAll))
  verify(11)
  tc.sendEvent(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
    extPayload: encodeLtDonthave(7)))
  verify(10)
  tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: 7))
  verify(11)
  tc.sendEvent(p, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
  verify(1)
  tc.sendEvent(p, PeerEvent(kind: pekHaveNone))
  verify(0)
  tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: 0))
  verify(1)
  echo "PASS: peer counts follow replacement, padding, duplicate HAVE and piece withdrawal"

block rejectHandoff:
  let tc = makeClient()
  tc.config.enableRacing = false
  let first = tc.addTestPeer(5200)
  let second = tc.addTestPeer(5201)
  tc.requestBlocks(first)
  tc.sendEvent(first, PeerEvent(kind: pekRejectRequest, reqIndex: 0, reqLength: BlockSize))
  doAssert first.pendingRequests == 0
  doAssert second.activeRequests == @[(0, 0)]
  doAssert tc.pieceMgr.getRacingPeers(0, 0) == @[peerKey(second.ip, second.port)]
  echo "PASS: reject hands work to a different peer"

block replacementBitfield:
  let tc = makeClient(2)
  tc.config.enableRacing = false
  let first = tc.addTestPeer(5250, 2)
  let second = tc.addTestPeer(5251)
  first.peerBitfield = @[]
  second.peerBitfield = @[]
  tc.sendEvent(first, PeerEvent(kind: pekHaveAll))
  tc.sendEvent(second, PeerEvent(kind: pekHaveAll))
  doAssert first.pendingRequests == 2
  tc.sendEvent(first, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
  doAssert first.activeRequests == @[(0, 0)] and second.activeRequests == @[(1, 0)]
  doAssert tc.availability == @[2, 1]
  tc.sendEvent(first, PeerEvent(kind: pekBitfield, bitfield: @[0'u8]))
  doAssert first.pendingRequests == 0 and not first.amInterested
  tc.sendEvent(first, PeerEvent(kind: pekInterested))
  tc.sendEvent(first, PeerEvent(kind: pekNotInterested))
  doAssert not first.peerInterested
  echo "PASS: bitfield replacements reassign lost requests and preserve peer interest order"

block peerExhausted:
  let dir = createTempDir("cps-interest-", "")
  try:
    var info = TorrentInfo(name: "demo", totalLength: 16, pieceLength: 4,
      files: @[FileEntry(path: "demo", length: 16)])
    for data in ["abcd", "efgh", "ijkl", "mnop"]:
      for b in sha1mod.sha1(data): info.pieces.add(char(b))
    let tc = newTorrentClient(TorrentMetainfo(info: info))
    tc.config.enableRacing = false
    tc.storageMgr = newStorageManager(info, dir)
    tc.storageMgr.openFiles()
    defer: tc.storageMgr.closeFiles()
    tc.state = csDownloading
    let p = tc.addTestPeer(5270)
    let other = tc.addTestPeer(5271)
    p.peerBitfield = @[]
    other.peerBitfield = @[]
    tc.sendEvent(p, PeerEvent(kind: pekBitfield, bitfield: @[0x20'u8]))
    tc.sendEvent(other, PeerEvent(kind: pekHave, haveIndex: 2))
    doAssert p.amInterested and other.amInterested
    # A new HAVE below the cached candidate must survive the next commit.
    tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: 0))
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 2, blockData: "ijkl"))
    doAssert p.amInterested and p.activeRequests == @[(0, 0)]
    doAssert not other.amInterested and tc.requestStats().targetRequests == 1
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 0, blockData: "abcd"))
    doAssert not tc.wantedComplete and not p.amInterested
    doAssert tc.requestStats().targetRequests == 0
    var retired = 0
    while true:
      let cmd = p.commands.tryRecv()
      if cmd.isNone: break
      if cmd.get.id == msgNotInterested: inc retired
    doAssert retired == 1
    tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: 0))
    doAssert not p.amInterested
    tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: 3))
    doAssert p.amInterested and p.activeRequests == @[(3, 0)]
    doAssert p.commands.tryRecv().get.id == msgInterested
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 3, blockData: "oops"))
    doAssert p.amInterested and p.activeRequests == @[(3, 0)]
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 3, blockData: "mnop"))
    doAssert not p.amInterested and tc.pieceMgr.verifiedCount == 3
  finally:
    removeDir(dir)
  echo "PASS: partial peers retire on their last useful piece and resume for a useful HAVE"

block selectedProgress:
  # File 1 spans two pieces and shares the first with file 0. Selecting both
  # must count those pieces once, and must not count the short final piece.
  let dir = createTempDir("cps-wanted-", "")
  try:
    var info = TorrentInfo(name: "demo", totalLength: 10, pieceLength: 4,
      files: @[FileEntry(path: "a", length: 2), FileEntry(path: "b", length: 3),
               FileEntry(path: "c", length: 3), FileEntry(path: "tail", length: 2)])
    for data in ["abcd", "efgh", "ij"]:
      for b in sha1mod.sha1(data): info.pieces.add(char(b))
    let tc = newTorrentClient(TorrentMetainfo(info: info))
    tc.configureFiles(@["sequential", "high", "skip", "skip"])
    tc.storageMgr = newStorageManager(info, dir)
    tc.storageMgr.openFiles()
    tc.state = csDownloading
    doAssert tc.wantedBytes == 8 and tc.wantedBytesRemaining == 8 and not tc.wantedComplete
    let p = tc.addTestPeer(5300)
    p.amInterested = true
    tc.requestBlocks(p)
    doAssert p.activeRequests == @[(0, 0)]
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 0, blockData: "abcd"))
    doAssert tc.wantedBytesRemaining == 4 and tc.wantedProgress == 0.5
    doAssert p.activeRequests == @[(1, 0)]
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 1, blockData: "efgh"))
    doAssert tc.wantedProgress == 1 and tc.wantedComplete and tc.wantedBytesRemaining == 0
    doAssert tc.state == csDownloading and not tc.pieceMgr.isComplete
    doAssert p.activeRequests.len == 0 and not p.amInterested
    let beforeCheck = tc.pieceMgr.pieceRegions()
    doAssert beforeCheck[0].verified == 1 and beforeCheck[1].verified == 1
    tc.storageMgr.writePiece(1, "oops")
    runChecked(tc.recheckAllPieces())
    let afterCheck = tc.pieceMgr.pieceRegions()
    doAssert afterCheck[0].verified == 1 and afterCheck[1] == PieceRegion(total: 1)
    doAssert beforeCheck[1].verified == 1
    doAssert tc.wantedProgress == 0.5 and tc.wantedBytesRemaining == 4
    doAssert p.activeRequests == @[(1, 0)] and p.amInterested
    runChecked(tc.setFilePriority(0, "skip"))
    runChecked(tc.setFilePriority(1, "skip"))
    doAssert not tc.wantedComplete and tc.wantedProgress == 0
    doAssert tc.wantedBytes == 0 and tc.wantedBytesRemaining == 0
    doAssert p.activeRequests.len == 0
    runChecked(tc.setFilePriority(3, "normal"))
    doAssert tc.wantedBytes == 2 and tc.wantedBytesRemaining == 2
    doAssert p.activeRequests == @[(2, 0)]
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 2, blockData: "ij"))
    doAssert tc.wantedComplete and tc.wantedProgress == 1
    runChecked(tc.setFilePriority(0, "normal"))
    doAssert tc.wantedComplete and tc.wantedBytes == 6
    runChecked(tc.setFilePriority(2, "normal"))
    doAssert tc.wantedBytes == 10 and tc.wantedProgress == 0.6
    tc.storageMgr.closeFiles()
  finally:
    removeDir(dir)
  echo "PASS: selected progress handles shared files, skip-all, short tail and recheck"

block promotionAnnouncements:
  # Piece 0 was already announced. Piece 1 crosses the lost file boundary,
  # and piece 2 shares its uTP batch but remains valid throughout.
  let dir = createTempDir("cps-promotion-", "")
  try:
    let data = ["abcd", "efgh", "ijkl", "m"]
    var info = TorrentInfo(name: "demo", multiFile: true, totalLength: 13, pieceLength: 4,
      files: @[FileEntry(path: "a", length: 7), FileEntry(path: "b", length: 6)])
    for chunk in data:
      for b in sha1mod.sha1(chunk): info.pieces.add(char(b))
    let tc = newTorrentClient(TorrentMetainfo(info: info))
    defer: tc.releaseTransfers()
    tc.storageMgr = newStorageManager(info, dir)
    tc.restoreVerifiedPieces(tc.storageMgr.openAndVerify())
    tc.state = csDownloading
    let p = tc.addTestPeer(5310, 4)
    p.transport = ptUtp
    p.peerSupportsExtensions = true
    p.peerSupportsFastExt = true
    p.peerBitfield.setLen(0)
    var remote = newExtensionRegistry()
    let withdraw = remote.registerExtension(ExtLtDontHave)
    p.extensions.decodeExtHandshake(encodeExtHandshake(remote, reqq = 4))
    tc.sendEvent(p, PeerEvent(kind: pekHaveAll))
    for pi in 0 .. 2:
      tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: pi.uint32, blockData: data[pi]))
      if pi == 0: tc.flushAnnouncements()
    doAssert p.deferredHaves == @[1'u32, 2'u32]
    runChecked(tc.setFilePriority(0, "skip"))
    removeFile(dir / "a")
    runChecked(tc.setFilePriority(0, "normal"))
    doAssert tc.pieceMgr.generateBitfield() == @[0x20'u8]
    # A peer losing piece 1 can trigger an early flush before the next tick.
    tc.sendEvent(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
      extPayload: encodeLtDonthave(1)))
    tc.flushAnnouncements()
    var announced: seq[uint32]
    var revoked = false
    while true:
      let cmd = p.commands.tryRecv()
      if cmd.isNone: break
      let msg = cmd.get()
      if msg.id == msgHave: announced.add(msg.pieceIndex)
      elif msg.id == msgExtended and msg.extId == withdraw and decodeLtDonthave(msg.extPayload) == 0:
        revoked = true
    doAssert revoked and announced == @[0'u32, 2'u32], $announced
  finally:
    removeDir(dir)
  echo "PASS: file promotion revokes published pieces and drops only invalid deferred HAVEs"

block pendingSelection:
  # All selected bytes are awaiting verification, including a short tail.
  # Skipped pieces remain missing, so whole-torrent completion cannot help.
  let length = BlockSize * 4
  let tail = BlockSize * 3 + 17
  let info = TorrentInfo(name: "demo", totalLength: length + tail, pieceLength: length,
    pieces: newString(40), files: @[FileEntry(path: "skip", length: length),
                                    FileEntry(path: "tail", length: tail)])
  var config = defaultConfig()
  config.enableOptimisticVerification = true
  let tc = newTorrentClient(TorrentMetainfo(info: info), config)
  tc.configureFiles(@["skip", "normal"])
  tc.state = csDownloading
  let a = tc.addTestPeer(5350, 4)
  let b = tc.addTestPeer(5351, 4)
  a.remotePeerId[0] = 1
  b.remotePeerId[0] = 2
  tc.requestBlocks(a)
  tc.requestBlocks(b)
  doAssert tc.needsBlocks and a.pendingRequests == 4 and b.pendingRequests == 4
  for bi in 0 ..< 3:
    for source in [a, b]:
      tc.sendEvent(source, PeerEvent(kind: pekBlock, blockIndex: 1,
        blockBegin: uint32(bi * BlockSize), blockData: newString(BlockSize)))
  tc.sendEvent(a, PeerEvent(kind: pekBlock, blockIndex: 1,
    blockBegin: uint32(3 * BlockSize), blockData: newString(17)))
  doAssert tc.pieceMgr.optimisticBytes == tail and not tc.needsBlocks
  doAssert tc.wantedBytesRemaining == tail and tc.wantedProgress == 0 and not tc.wantedComplete
  doAssert not tc.peerHasNeededSelectedPiece(a)
  doAssert tc.reserveWebPiece() == -1 and tc.webSearchStart[0] == 0
  tc.dropCandidates(all = true)
  doAssert tc.needsBlocks and tc.reserveWebPiece() == 1
  tc.requestBlocks(a)
  doAssert a.pendingRequests == 4
  echo "PASS: pending-only selections bypass the pickers until rollback"

block staleAndRetry:
  let tc = makeClient()
  tc.config.enableRacing = false
  let old = tc.addTestPeer(5400)
  let fresh = tc.addTestPeer(5401)
  old.lastPieceTime = epochTime() - 300
  tc.requestBlocks(old)
  let queued = old.requestProgressAt
  tc.refreshRequests(queued + 1)
  doAssert old.pendingRequests == 1 and fresh.pendingRequests == 0
  tc.refreshRequests(queued + StaleRequestTimeoutSec + 1)
  doAssert old.pendingRequests == 0 and fresh.pendingRequests == 1
  doAssert tc.pieceMgr.getRacingPeers(0, 0) == @[peerKey(fresh.ip, fresh.port)]
  tc.sendEvent(fresh, PeerEvent(kind: pekRejectRequest, reqLength: 1))
  doAssert fresh.pendingRequests == 1
  tc.sendEvent(fresh, PeerEvent(kind: pekBlock, blockData: "short"))
  doAssert fresh.pendingRequests == 0 and old.pendingRequests == 0
  doAssert tc.pieceMgr.downloaded == 0 and tc.pieceMgr.getNeededBlocks(0).len == 1
  tc.refreshRequests(old.requestRetryAt + 1)
  doAssert old.pendingRequests + fresh.pendingRequests == 1
  echo "PASS: timeouts measure outstanding work, retry after cooldown, ignore mismatched rejects"

block readBudgetExpiry:
  privateAccess(PeerConn)
  let tc = makeClient(2)
  tc.config.enableRacing = false
  let limited = tc.addTestPeer(5410)
  let silent = tc.addTestPeer(5411)
  doAssert tc.queueBlock(limited, limited.cachedAddr, 0, 0, BlockSize)
  doAssert tc.queueBlock(silent, silent.cachedAddr, 1, 0, BlockSize)
  let started = limited.requestProgressAt
  limited.readWaitAt = started + 10
  tc.refreshRequests(started + 70)
  doAssert limited.pendingRequests == 1 and limited.requestRetryAt == 0
  doAssert silent.pendingRequests == 0 and silent.requestRetryAt > 0
  # A 60-second grant wait preserves the ten seconds of prior silence.
  limited.readWaitAt = 0
  limited.readWaited = 60
  tc.refreshRequests(started + 60 + StaleRequestTimeoutSec - 1)
  doAssert limited.activeRequests == @[(0, 0)]
  tc.refreshRequests(started + 60 + StaleRequestTimeoutSec + 1)
  doAssert limited.pendingRequests == 0 and limited.requestRetryAt > 0
  echo "PASS: local throttling suspends only that reader, preserving prior silence"

block racingDuringBudgetWait:
  privateAccess(PeerConn)
  let tc = makeClient()
  tc.config.raceSlowPeerSec = 5
  tc.pieceMgr.raceTracker.maxRacers = 2
  let first = tc.addTestPeer(5420)
  let other = tc.addTestPeer(5421)
  first.readWaited = 40
  let now = epochTime()
  first.readWaitAt = now
  tc.requestBlocks(first)
  tc.refreshRequests(now + 61)
  doAssert first.pendingRequests == 1 and other.pendingRequests == 0
  first.readWaitAt = 0
  first.readWaited += 61
  tc.refreshRequests(now + 65)
  doAssert other.pendingRequests == 0
  tc.refreshRequests(now + 67)
  doAssert other.pendingRequests == 1
  discard tc.releaseRequests(first, first.cachedAddr)
  let race = tc.pieceMgr.raceTracker.raced[(0, 0)]
  # The same six seconds of productive time have elapsed on both clocks.
  doAssert race.requesters == @[other.cachedAddr]
  doAssert abs(other.requestClock(now + 67) - race.firstRequestTime - 6) < 0.001
  echo "PASS: race deadlines exclude budget waits and survive a change of owner"

block staleTransport:
  let tc = makeClient()
  let p = tc.addTestPeer(5500)
  p.connGeneration = 2
  tc.requestBlocks(p)
  tc.sendEvent(p, PeerEvent(kind: pekChoke, connGeneration: 1))
  tc.sendEvent(p, PeerEvent(kind: pekBlock, connGeneration: 1, blockData: "short"))
  doAssert not p.peerChoking and p.pendingRequests == 1
  tc.sendEvent(p, PeerEvent(kind: pekHaveNone, connGeneration: 2))
  doAssert p.pendingRequests == 0 and tc.pieceMgr.raceTracker.raced.len == 0
  tc.delPeer(peerKey(p.ip, p.port))
  tc.sendEvent(p, PeerEvent(kind: pekConnected, connGeneration: 2))
  doAssert tc.connectedPeerCount == 0
  echo "PASS: stale transport events cannot consume replacement requests"

block allowedFast:
  let tc = makeClient(2)
  let p = tc.addTestPeer(5600, 2)
  p.peerChoking = true
  p.peerBitfield = @[]
  tc.sendEvent(p, PeerEvent(kind: pekAllowedFast, haveIndex: 1))
  tc.sendEvent(p, PeerEvent(kind: pekHaveAll))
  doAssert p.activeRequests == @[(1, 0)]
  doAssert tc.requestStats().targetRequests == 1
  tc.sendEvent(p, PeerEvent(kind: pekUnchoke))
  doAssert p.pendingRequests == 2
  doAssert tc.requestStats().targetRequests == 2
  tc.sendEvent(p, PeerEvent(kind: pekChoke))
  doAssert p.activeRequests == @[(1, 0)]
  doAssert tc.requestStats().targetRequests == 1
  doAssert tc.pieceMgr.getNeededBlocks(0).len == 1
  echo "PASS: allowed-fast requests survive choke and availability ordering"

block allowedFastTarget:
  let tc = makeClient(4, 3)
  tc.restoreVerifiedPieces(@[true, false, false, false])
  let p = tc.addTestPeer(5601, 100)
  p.peerChoking = true
  p.peerBitfield = @[]
  tc.sendEvent(p, PeerEvent(kind: pekHaveAll))
  tc.sendEvent(p, PeerEvent(kind: pekAllowedFast, haveIndex: 0))
  tc.sendEvent(p, PeerEvent(kind: pekAllowedFast, haveIndex: 1000))
  doAssert p.amInterested and p.pendingRequests == 0
  doAssert tc.requestStats().targetRequests == 0
  tc.sendEvent(p, PeerEvent(kind: pekAllowedFast, haveIndex: 1))
  doAssert p.pendingRequests == 3 and tc.requestStats().targetRequests == 3
  tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 1, blockData: repeat('x', BlockSize)))
  doAssert p.pendingRequests == 2 and tc.requestStats().targetRequests == 2
  tc.sendEvent(p, PeerEvent(kind: pekBitfield, bitfield: @[0x30'u8]))
  doAssert p.amInterested and p.pendingRequests == 0
  doAssert tc.requestStats().targetRequests == 0
  tc.sendEvent(p, PeerEvent(kind: pekUnchoke))
  doAssert tc.requestStats().targetRequests == 16
  echo "PASS: choked request targets count only offered, unassembled allowed-fast blocks"

block partialLifetime:
  let tc = makeClient(34, 128)
  let pm = tc.pieceMgr
  tc.config.enableRacing = false
  discard pm.pieceRegions()
  for i in 0 ..< 33:
    let p = tc.addTestPeer(uint16(5620 + i), 2)
    p.peerBitfield = @[]
    tc.sendEvent(p, PeerEvent(kind: pekHave, haveIndex: uint32(i)))
    tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: uint32(i),
      blockData: repeat('a', BlockSize)))
    if i < 32:
      p.state = psDisconnected
      tc.sendEvent(p, PeerEvent(kind: pekDisconnected))
  doAssert pm.partialBufferBytes == 33 * BlockSize
  doAssert pm.downloaded == pm.partialBufferBytes and pm.verifiedCount == 0
  doAssert pm.raceTracker.raced.len == 2 and pm.pieceRegions()[0].partial == 1
  let before = pm.pieceRevision
  runChecked(tc.setFilePriority(0, "skip"))
  doAssert pm.partialBufferBytes == 0 and pm.downloaded == 0
  doAssert pm.raceTracker.raced.len == 0 and pm.pieceRevision > before
  for region in pm.pieceRegions(): doAssert region.partial == 0
  runChecked(tc.setFilePriority(0, "normal"))
  let p = tc.peers[peerKey("127.0.0.1", 5652)]
  doAssert p.activeRequests[0] == (32, 0)
  tc.sendEvent(p, PeerEvent(kind: pekBlock, blockIndex: 32, blockData: repeat('b', BlockSize)))
  tc.releaseTransfers()
  doAssert pm.partialBufferBytes == 0 and pm.raceTracker.raced.len == 0
  echo "PASS: skipped and stopped partials release active and disconnected peer buffers"

block partialLimits:
  let tc = makeClient(4, 8, 16 * BlockSize)
  let size = tc.metainfo.info.pieceLength
  let pm = tc.pieceMgr
  let first = tc.addTestPeer(5661)
  let helper = tc.addTestPeer(5662)
  let waiting = tc.addTestPeer(5663)
  let baseline = tc.addTestPeer(5664)
  for p in [first, helper, waiting, baseline]: p.peerBitfield = @[]
  tc.sendEvent(baseline, PeerEvent(kind: pekHave, haveIndex: 2))
  tc.sendEvent(first, PeerEvent(kind: pekHave, haveIndex: 0))
  tc.sendEvent(helper, PeerEvent(kind: pekHave, haveIndex: 0))
  tc.sendEvent(waiting, PeerEvent(kind: pekHave, haveIndex: 1))
  doAssert pm.atPartialLimit and first.activeRequests == @[(0, 0)]
  doAssert helper.activeRequests == @[(0, BlockSize)] and waiting.pendingRequests == 0
  tc.sendEvent(first, PeerEvent(kind: pekChoke))
  doAssert waiting.pendingRequests == 0
  tc.sendEvent(helper, PeerEvent(kind: pekChoke))
  doAssert waiting.activeRequests == @[(1, 0)]
  tc.sendEvent(first, PeerEvent(kind: pekUnchoke))
  doAssert first.pendingRequests == 0
  runChecked(tc.setPlaybackWindow(0, 0, size))
  doAssert first.activeRequests == @[(0, 0)] and waiting.activeRequests == @[(1, 0)]
  doAssert pm.atPartialLimit(urgent = true)
  tc.releaseTransfers()
  doAssert not pm.atPartialLimit
  echo "PASS: memory pressure preserves helpers, wakes deferred peers and reserves one seek"

block slowOversized:
  let tc = makeClient(4, 2048) # 32 MiB apiece with default admission
  doAssert tc.config.partialBytes == DefaultPartialBytes
  let pm = tc.pieceMgr
  let tail = tc.metainfo.info.pieceLength - BlockSize
  for offset in countup(0, tail - 1, BlockSize):
    doAssert not pm.receiveBlock(0, offset, newString(BlockSize))
  let slow = tc.addTestPeer(5665)
  let fast = tc.addTestPeer(5666)
  let movie = tc.addTestPeer(5667)
  for p in [slow, fast, movie]: p.peerBitfield = @[]
  # No source has piece 3. Waiting for that seek cannot block ordinary data.
  runChecked(tc.setPlaybackWindow(0, 3 * tc.metainfo.info.pieceLength, BlockSize))
  tc.sendEvent(slow, PeerEvent(kind: pekHave, haveIndex: 0))
  tc.sendEvent(fast, PeerEvent(kind: pekHave, haveIndex: 1))
  doAssert slow.activeRequests == @[(0, tail)] and fast.activeRequests == @[(1, 0)]
  tc.sendEvent(movie, PeerEvent(kind: pekHave, haveIndex: 2))
  doAssert movie.pendingRequests == 0 and pm.atPartialLimit(urgent = true)
  # A third piece can take the overflow slot on seek without first waiting
  # for a timeout or losing the useful blocks held by either source.
  tc.sendEvent(fast, PeerEvent(kind: pekBlock, blockIndex: 1, blockData: repeat('y', BlockSize)))
  runChecked(tc.setPlaybackWindow(0, 2 * tc.metainfo.info.pieceLength, BlockSize))
  doAssert movie.activeRequests == @[(2, 0)]
  doAssert slow.activeRequests == @[(0, tail)] and fast.pendingRequests == 0
  doAssert pm.partialBufferBytes == tail + 2 * BlockSize and pm.downloaded == tail + BlockSize
  doAssert pm.atPartialLimit(urgent = true)
  tc.releaseTransfers()
  doAssert pm.partialBufferBytes == 0 and not pm.atPartialLimit
  echo "PASS: one slow oversized piece cannot block another source or a playback seek"

block boundedRacing:
  let tc = makeClient(1, 2)
  tc.pieceMgr.raceTracker.maxRacers = 2
  let first = tc.addTestPeer(5700)
  let second = tc.addTestPeer(5701)
  let third = tc.addTestPeer(5702)
  tc.requestBlocks(first)
  let now = epochTime()
  tc.refreshRequests(now + tc.config.raceSlowPeerSec + 1)
  doAssert first.pendingRequests == 1
  doAssert second.pendingRequests + third.pendingRequests == 1
  tc.refreshRequests(now + tc.config.raceSlowPeerSec + 2)
  doAssert tc.pieceMgr.getRacingPeers(0, 0).len == 2
  tc.sendEvent(first, PeerEvent(kind: pekBlock, blockData: repeat('a', BlockSize)))
  doAssert tc.pieceMgr.getRacingPeers(0, 0).len == 0
  doAssert first.pendingRequests == 1 and second.pendingRequests == 0 and third.pendingRequests == 0
  doAssert first.activeRequests[0].offset == BlockSize
  echo "PASS: slow block racing obeys peer and per-block limits, then cancels losers"

block batchPipeline:
  let tc = makeClient(MaxPendingRequests + 50)
  tc.config.enableRacing = false
  let a = tc.addTestPeer(5800, MaxPendingRequests * 2)
  a.requestDepth = MaxPendingRequests  # Warm, high-throughput peer at the local ceiling
  let b = tc.addTestPeer(5801, 60)
  b.requestDepth = 128 # Warm peer, limited to 60 by the remote reqq.
  tc.requestBlocks(a)
  tc.requestBlocks(b)
  doAssert a.pendingRequests == MaxPendingRequests and b.pendingRequests == 50
  doAssert a.activeRequests.len + b.activeRequests.len == tc.pieceMgr.raceTracker.raced.len
  tc.sendEvent(a, PeerEvent(kind: pekDisconnected))
  doAssert b.pendingRequests == 60 and b.activeRequests.len == 60
  doAssert tc.pieceMgr.raceTracker.raced.len == 60
  let closed = tc.addTestPeer(5802)
  closed.commands.close()
  tc.requestBlocks(closed)
  doAssert closed.pendingRequests == 0 and tc.pieceMgr.raceTracker.raced.len == 60
  echo "PASS: batch refills respect peer limits, disconnections and closed command queues"

block agreementCleanup:
  let tc = makeClient(2)
  let a = tc.addTestPeer(5900, 2)
  let b = tc.addTestPeer(5901, 2)
  tc.requestBlocks(a)
  tc.requestBlocks(b)
  doAssert a.pendingRequests == 2 and b.pendingRequests == 2
  doAssert tc.cancelPieceRacers(1).len == 2
  doAssert a.activeRequests == @[(0, 0)] and b.activeRequests == @[(0, 0)]
  doAssert a.pendingRequests == 1 and b.pendingRequests == 1
  doAssert tc.pieceMgr.raceTracker.raced.len == 1
  echo "PASS: piece completion prunes only requests belonging to the finished piece"

block discoveryQueue:
  let tc = makeClient()
  for i in 0 ..< MaxPendingPeers:
    let port = uint16(10000 + i)
    doAssert tc.queuePeerIfNeeded("127.0.0.1", port, srcLsd)
    doAssert not tc.queuePeerIfNeeded("127.0.0.1", port, srcLsd)
  doAssert not tc.queuePeerIfNeeded("127.0.0.1", 15000, srcLsd)
  let hp = peerKey("127.0.0.1", 10002)
  tc.removePendingPeer(hp)
  doAssert not tc.isPeerQueued("127.0.0.1", 10002)
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 10002, srcLsd)
  for i in 0 ..< MaxPendingPeers:
    let port = tc.popPendingPeer().port.int
    if i == MaxPendingPeers - 1: doAssert port == 10002
    else: doAssert port == (if i < 2: 10000 + i else: 10001 + i)
  doAssert tc.pendingPeerKeys.len == 0
  tc.natMgr = NatManager(localIp: "192.168.10.13")
  for i in 1..40:
    doAssert tc.queuePeerIfNeeded("10.0." & $i & ".4", 10001, srcLsd)
  var previous: uint32
  while tc.pendingPeers.len > 0:
    let candidate = tc.popPendingPeer()
    let rank = peerPriority(tc.natMgr.localIp, candidate.ip)
    doAssert rank >= previous
    previous = rank
  doAssert tc.pendingPeerKeys.len == 0
  echo "PASS: bounded discovery queue preserves priorities, ties, and rendezvous removals"

block queuedAfterClose:
  # A slow upload closes while the client is busy committing a different
  # peer's piece. HAVE and DISCONNECTED are still pending in the event queue.
  let tc = makeClient()
  let peer = tc.addTestPeer(5910)
  peer.peerBitfield = @[]
  peer.wasConnected = true
  tc.connectedPeerCount = 1
  runChecked(peer.sendPieceBlock(0, 0, "queued upload"))
  peer.closeStream()
  doAssert peer.commands.isClosed
  tc.sendEvent(peer, PeerEvent(kind: pekHave, haveIndex: 0))
  doAssert tc.availability == @[0] and not peer.amInterested
  tc.sendEvent(peer, PeerEvent(kind: pekDisconnected))
  doAssert tc.peers.len == 0 and tc.connectedPeerCount == 0
  doAssert tc.state == csDownloading
  echo "PASS: a pending HAVE after upload shutdown does not fail the torrent"

block closedPeerFinalData:
  let tc = makeClient(1, 2)
  let p = tc.addTestPeer(5920, 2)
  tc.requestBlocks(p)
  doAssert p.pendingRequests == 2
  p.closeStream()
  tc.sendEvent(p, PeerEvent(kind: pekBlock, blockData: repeat('a', BlockSize)))
  doAssert tc.pieceMgr.downloaded == BlockSize
  tc.sendEvent(p, PeerEvent(kind: pekDisconnected))
  doAssert tc.pieceMgr.getNeededBlocks(0).len == 1
  echo "PASS: the last complete block survives transport shutdown"

block bulkPriorities:
  let info = TorrentInfo(name: "bulk", totalLength: 10, pieceLength: 4,
    files: @[FileEntry(path: "a", length: 3), FileEntry(path: "b", length: 5),
             FileEntry(path: "tail", length: 2)], pieces: repeat('x', 60))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.selectedFiles.incl(0)
  tc.buildSelectedPiecesMask()
  tc.state = csDownloading
  let peer = tc.addTestPeer(5930, 3)
  tc.requestBlocks(peer)
  doAssert peer.activeRequests == @[(0, 0)]
  runChecked(tc.setFilePriorities(@["skip", "skip", "high"]))
  doAssert tc.wantedBytes == 2 and tc.selectedFiles.len == 0
  doAssert peer.activeRequests == @[(2, 0)] and tc.highPriorityPiecesMask[2]
  for invalid in [@["normal"], @["normal", "unknown", "skip"]]:
    let update = tc.setFilePriorities(invalid)
    var rejected = false
    try:
      runChecked(update)
    except ValueError:
      rejected = true
    doAssert rejected and tc.wantedBytes == 2 and peer.activeRequests == @[(2, 0)]
  runChecked(tc.setFilePriorities(@["skip", "skip", "skip"]))
  doAssert tc.wantedBytes == 0 and peer.pendingRequests == 0
  doAssert not peer.amInterested and peer.activeRequests.len == 0
  runChecked(tc.setFilePriorities(@["normal", "normal", "normal"]))
  doAssert tc.wantedBytes == 10 and peer.pendingRequests == 3
  doAssert peer.amInterested and tc.filePriorities.len == 0
  echo "PASS: bulk priorities replace magnet filters and update active requests together"

block pressureEviction:
  privateAccess(PeerConn)
  let tc = makeClient()
  tc.config.maxPeers = 5
  tc.state = csSeeding
  var sockets: seq[BufferStream]
  for i in 0 ..< 5:
    let p = tc.addTestPeer(uint16(6000 + i), ip = "127.0.0." & $(1 + i))
    p.wasConnected = true
    p.markedSeedAt = 1
    let stream = newBufferStream()
    p.stream = stream
    sockets.add(stream)
    inc tc.connectedPeerCount
  doAssert tc.evictIdleSeeders(500) == 0
  doAssert tc.queuePeerIfNeeded("127.0.0.21", 7000, srcLsd)
  doAssert tc.evictIdleSeeders(30) == 0  # PEX grace period
  doAssert tc.evictIdleSeeders(500) == 1
  doAssert tc.knownSeeders.len == 1 and sockets[0].closed and not sockets[1].closed
  doAssert tc.connectedPeerCount == 5  # still waiting for the disconnect event
  doAssert tc.evictIdleSeeders(501) == 0
  let closing = tc.peers[peerKey("127.0.0.1", 6000)]
  tc.sendEvent(closing, PeerEvent(kind: pekDisconnected))
  doAssert tc.connectedPeerCount == 4 and tc.hasPeerSlot
  doAssert tc.evictIdleSeeders(502) == 0  # the waiting peer already fits
  doAssert tc.queuePeerIfNeeded("127.0.0.22", 7001, srcLsd)
  doAssert tc.evictIdleSeeders(503) == 0  # fill the vacancy before retiring anyone else
  let replacement = tc.addTestPeer(7000, ip = "127.0.0.21")
  replacement.wasConnected = true
  inc tc.connectedPeerCount
  tc.removePendingPeer(replacement.cachedAddr)
  doAssert tc.evictIdleSeeders(529) == 0
  doAssert tc.evictIdleSeeders(530) == 1
  doAssert tc.knownSeeders.len == 2
  echo "PASS: seeder eviction closes only the needed sockets and accounts for pending disconnects"

proc pexSeed(tc: TorrentClient, port: uint16, exchange: bool): PeerConn =
  result = tc.addTestPeer(port, ip = "127.0.0." & $(port.int mod 200 + 2))
  result.wasConnected = true
  result.markedSeedAt = 1.0
  if exchange:
    result.peerSupportsExtensions = true
    result.extensions = newExtensionRegistry()
    discard result.extensions.registerExtension(UtPexName)
    result.extensions.decodeExtHandshake("d1:md6:ut_pexi9eee")
  inc tc.connectedPeerCount

block trackerlessContacts:
  let tc = makeClient()
  tc.state = csSeeding
  tc.config.maxPeers = 3
  let first = tc.pexSeed(8111, true)
  doAssert tc.wantsSeedContacts(srPrimary)
  let second = tc.pexSeed(8112, true)
  doAssert not tc.wantsSeedContacts(srPrimary)
  let other = tc.pexSeed(8113, false)
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 8200, srcLsd)
  doAssert tc.evictIdleSeeders(500) == 1
  doAssert other.state == psDisconnected and other.slotRotated
  let key = other.cachedAddr
  doAssert tc.deferKnownSeed(key, 500 + SeedRetryDelaySec)
  tc.sendEvent(other, PeerEvent(kind: pekDisconnected))
  doAssert key notin tc.failedPeers and other.ip notin tc.failedIps
  doAssert first.usablePex and second.usablePex
  tc.dhtRefresh[srPrimary] = newCpsVoidFuture()
  tc.sendEvent(second, PeerEvent(kind: pekDisconnected))
  doAssert tc.dhtRefresh[srPrimary].finished and tc.wantsSeedContacts(srPrimary)
  doAssert second.cachedAddr in tc.knownSeeders and second.ip notin tc.failedIps
  tc.knownSeeders.del(second.cachedAddr)
  doAssert tc.deferKnownSeed(key, 500 + SeedRetryDelaySec - 1)
  doAssert not tc.deferKnownSeed(key, 500 + SeedRetryDelaySec) and tc.knownSeeders.len == 0
  tc.rememberRetiredSeed(first, 4000)
  tc.expireSeedHistory(4000 + KnownSeederTtlSec)
  doAssert tc.knownSeeders.len == 0
  tc.config.enablePex = false
  doAssert not tc.wantsSeedContacts(srPrimary)
  tc.config.enablePex = true
  tc.metainfo.announce = "https://tracker.invalid/announce"
  doAssert not tc.wantsSeedContacts(srPrimary)
  tc.metainfo.announce = ""
  tc.isPrivate = true
  doAssert not tc.wantsSeedContacts(srPrimary)
  echo "PASS: trackerless seeds keep negotiated PEX peers, wake discovery and expire rotations without false failures"

block keepActualPex:
  let tc = makeClient()
  tc.state = csSeeding
  tc.config.maxPeers = 2
  let exchange = tc.pexSeed(8114, true)
  let fresh = tc.pexSeed(8115, false)
  fresh.markedSeedAt = 499.0
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 8202, srcLsd)
  doAssert tc.evictIdleSeeders(500) == 0
  fresh.peerInterested = true
  doAssert tc.evictIdleSeeders(900) == 0
  fresh.peerInterested = false
  doAssert tc.evictIdleSeeders(901) == 1
  doAssert exchange.usablePex and not exchange.slotRotated and fresh.slotRotated
  echo "PASS: a new or busy seed cannot displace the only negotiated PEX link"

block trackerlessLimit:
  let tc = makeClient()
  tc.state = csSeeding
  tc.config.maxPeers = 2
  let first = tc.pexSeed(8121, true)
  let second = tc.pexSeed(8122, false)
  let third = tc.pexSeed(8123, true)
  tc.enforcePeerLimit()
  doAssert second.slotRotated and first.usablePex and third.usablePex
  tc.sendEvent(second, PeerEvent(kind: pekDisconnected))
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 8201, srcLsd)
  doAssert tc.evictIdleSeeders(500) == 1
  doAssert first.usablePex xor third.usablePex
  echo "PASS: reduced caps favor PEX links without denying a downloader the second slot"

block oneSlotEviction:
  let tc = makeClient()
  tc.config.maxPeers = 1
  tc.state = csSeeding
  let p = tc.addTestPeer(6200)
  p.wasConnected = true
  p.markedSeedAt = 1
  tc.connectedPeerCount = 1
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 7200, srcLsd)
  doAssert tc.evictIdleSeeders(500) == 1
  doAssert p.state == psDisconnected and p.commands.isClosed
  echo "PASS: a one-slot seeder can make room for a downloader"

block trackedRotation:
  let tc = makeClient()
  tc.metainfo.announce = "https://tracker.invalid/announce"
  tc.config.maxPeers = 50
  tc.state = csSeeding
  let now = epochTime()
  var incumbents: seq[PeerConn]
  for i in 0 ..< tc.config.maxPeers:
    let p = tc.pexSeed(uint16(9000 + i), i < 3)
    p.connectedAt = now - 240
    incumbents.add(p)
  incumbents[0].lastUsefulPexAt = now - 10
  incumbents[3].source = srcManual
  incumbents[4].peerInterested = true
  tc.hp.recordAttempt("203.0.113.188:6881", incumbents[5].cachedAddr, now)
  doAssert tc.queuePeerIfNeeded("203.0.113.51", 6881, srcPex, uint8(pexSeedOnly))
  doAssert tc.evictIdleSeeders(now) == 0
  doAssert tc.queuePeerIfNeeded("203.0.113.52", 6881, srcTracker)
  tc.failedIps["203.0.113.52"] = (IpFailThreshold, now)
  doAssert tc.queuePeerIfNeeded(incumbents[4].ip, 9070, srcLsd)
  doAssert tc.evictIdleSeeders(now) == 0  # no replacement can use an eligible slot
  for i in 1 .. 11:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 6881, srcTracker)
  doAssert tc.evictIdleSeeders(now) == 1
  doAssert tc.knownSeeders.len == 1
  for i in 0 .. 5: doAssert not incumbents[i].slotRotated
  doAssert incumbents[6].slotRotated
  doAssert tc.evictIdleSeeders(now + 31) == 0 # still awaiting confirmation
  echo "PASS: full tracked pools keep donors and relays and rotate one seed against a usable address"

block usefulPex:
  let tc = makeClient()
  tc.state = csSeeding
  tc.config.maxPeers = 3
  tc.metainfo.announce = "https://tracker.invalid/announce"
  let p = tc.pexSeed(8411, true)
  let other = tc.pexSeed(8412, true)
  let spare = tc.pexSeed(8413, true)
  let hint: CompactPeer = (ip: "203.0.113.190", port: 6881'u16)
  tc.processPexPeers(@[hint], @[0'u8], p.cachedAddr, 460)
  tc.processPexPeers(@[hint], @[0'u8], other.cachedAddr, 490)
  doAssert p.usefulPex(500) and not other.usefulPex(500)
  doAssert not p.usefulPex(460 + UsefulPexGraceSec)
  doAssert tc.evictIdleSeeders(500) == 1 and not p.slotRotated
  doAssert other.slotRotated xor spare.slotRotated
  echo "PASS: only new possible downloader referrals protect their sender from rotation"
