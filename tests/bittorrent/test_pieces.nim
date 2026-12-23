## Tests for the piece manager.

import cps/bittorrent/metainfo
import cps/bittorrent/pieces
import cps/bittorrent/peer_protocol
import cps/bittorrent/sha1

proc makeTorrentInfo(totalLength: int64, pieceLength: int): TorrentInfo =
  ## Create a TorrentInfo with computed piece hashes for test data.
  result.pieceLength = pieceLength
  result.totalLength = totalLength
  result.name = "test"
  result.files = @[FileEntry(path: "test", length: totalLength)]

  let numPieces = (totalLength.int + pieceLength - 1) div pieceLength
  var piecesStr = ""
  for i in 0 ..< numPieces:
    let start = i * pieceLength
    let size = min(pieceLength, totalLength.int - start)
    # Create predictable data for each piece
    var pieceData = newString(size)
    for j in 0 ..< size:
      pieceData[j] = char((start + j) mod 256)
    let hash = sha1(pieceData)
    for b in hash:
      piecesStr.add(char(b))
  result.pieces = piecesStr

# Basic piece manager creation
block testPieceManagerCreation:
  let info = makeTorrentInfo(1048576, 262144)  # 1MB, 256KB pieces
  let pm = newPieceManager(info)

  assert pm.totalPieces == 4
  assert not pm.isComplete
  assert pm.progress == 0.0
  assert pm.bytesRemaining == 1048576

  for i in 0 ..< 4:
    assert pm.pieces[i].state == psEmpty
    assert pm.pieces[i].totalLength == 262144

  echo "PASS: piece manager creation"

# Block calculation
block testBlockCalculation:
  let info = makeTorrentInfo(65536, 32768)  # 64KB, 32KB pieces
  let pm = newPieceManager(info)

  assert pm.totalPieces == 2
  # 32KB piece = 2 blocks of 16KB each
  assert pm.pieces[0].blocks.len == 2
  assert pm.pieces[0].blocks[0].offset == 0
  assert pm.pieces[0].blocks[0].length == 16384
  assert pm.pieces[0].blocks[1].offset == 16384
  assert pm.pieces[0].blocks[1].length == 16384

  echo "PASS: block calculation"

# Last piece with non-standard size
block testLastPieceSize:
  let info = makeTorrentInfo(300000, 262144)  # 300KB total, 256KB piece
  let pm = newPieceManager(info)

  assert pm.totalPieces == 2
  assert pm.pieces[0].totalLength == 262144
  assert pm.pieces[1].totalLength == 300000 - 262144  # 37856 bytes

  # Last piece should have smaller blocks
  let lastPiece = pm.pieces[1]
  var totalBlockSize = 0
  for blk in lastPiece.blocks:
    totalBlockSize += blk.length
  assert totalBlockSize == lastPiece.totalLength

  echo "PASS: last piece size"

# Receive blocks and verify
block testReceiveAndVerify:
  let pieceLength = 32768
  let info = makeTorrentInfo(32768, pieceLength)  # Single piece
  let pm = newPieceManager(info)

  # Create the expected data
  var expectedData = newString(pieceLength)
  for j in 0 ..< pieceLength:
    expectedData[j] = char(j mod 256)

  # Receive first block
  let complete1 = pm.receiveBlock(0, 0, expectedData[0 ..< 16384])
  assert not complete1
  assert pm.pieces[0].state == psPartial

  # Receive second block
  let complete2 = pm.receiveBlock(0, 16384, expectedData[16384 ..< 32768])
  assert complete2
  assert pm.pieces[0].state == psComplete

  # Verify
  let valid = pm.verifyPiece(0)
  assert valid
  assert pm.pieces[0].state == psVerified
  assert pm.isComplete

  echo "PASS: receive blocks and verify"

# Duplicate block handling
block testDuplicateBlock:
  let info = makeTorrentInfo(32768, 32768)
  let pm = newPieceManager(info)

  var data = newString(16384)
  for i in 0 ..< 16384:
    data[i] = char(i mod 256)

  let ok1 = pm.receiveBlock(0, 0, data)
  assert not ok1

  # Duplicate should return false
  let ok2 = pm.receiveBlock(0, 0, data)
  assert not ok2

  echo "PASS: duplicate block handling"

# Verification failure
block testVerificationFailure:
  let info = makeTorrentInfo(32768, 32768)
  let pm = newPieceManager(info)

  # Send wrong data
  var wrongData = newString(16384)
  discard pm.receiveBlock(0, 0, wrongData)

  wrongData = newString(16384)
  let complete = pm.receiveBlock(0, 16384, wrongData)
  assert complete

  let valid = pm.verifyPiece(0)
  assert not valid
  assert pm.pieces[0].state == psFailed

  echo "PASS: verification failure"

# Get needed blocks
block testGetNeededBlocks:
  let info = makeTorrentInfo(65536, 32768)
  let pm = newPieceManager(info)

  let blocks = pm.getNeededBlocks(0)
  assert blocks.len == 2
  assert blocks[0].offset == 0
  assert blocks[0].length == 16384
  assert blocks[1].offset == 16384
  assert blocks[1].length == 16384

  # Mark one as requested
  pm.markBlockRequested(0, 0)
  let blocks2 = pm.getNeededBlocks(0)
  assert blocks2.len == 1
  assert blocks2[0].offset == 16384

  echo "PASS: get needed blocks"

# Cancel block request
block testCancelBlockRequest:
  let info = makeTorrentInfo(65536, 32768)
  let pm = newPieceManager(info)

  pm.markBlockRequested(0, 0)
  let blocks1 = pm.getNeededBlocks(0)
  assert blocks1.len == 1

  pm.cancelBlockRequest(0, 0)
  let blocks2 = pm.getNeededBlocks(0)
  assert blocks2.len == 2

  echo "PASS: cancel block request"

# Piece selection (simple)
block testPieceSelectionSimple:
  let info = makeTorrentInfo(65536, 32768)
  let pm = newPieceManager(info)

  # Peer has both pieces
  var peerBf = newBitfield(2)
  setPiece(peerBf, 0)
  setPiece(peerBf, 1)

  let sel = pm.selectPieceSimple(peerBf)
  assert sel == 0  # Sequential: first piece

  # Mark first piece as complete
  pm.pieces[0].state = psComplete
  let sel2 = pm.selectPieceSimple(peerBf)
  assert sel2 == 1

  # Mark both complete
  pm.pieces[1].state = psComplete
  let sel3 = pm.selectPieceSimple(peerBf)
  assert sel3 == -1  # Nothing needed

  echo "PASS: simple piece selection"

# Piece selection - prefers partial pieces
block testPieceSelectionPartial:
  let info = makeTorrentInfo(3 * 32768, 32768)
  let pm = newPieceManager(info)

  var peerBf = newBitfield(3)
  setPiece(peerBf, 0)
  setPiece(peerBf, 1)
  setPiece(peerBf, 2)

  # Mark piece 1 as partial
  pm.pieces[1].state = psPartial

  let sel = pm.selectPieceSimple(peerBf)
  assert sel == 1  # Should prefer partial piece

  echo "PASS: piece selection prefers partial"

# Generate bitfield
block testGenerateBitfield:
  let info = makeTorrentInfo(3 * 32768, 32768)
  let pm = newPieceManager(info)

  pm.pieces[0].state = psVerified
  pm.pieces[2].state = psVerified

  let bf = pm.generateBitfield()
  assert hasPiece(bf, 0)
  assert not hasPiece(bf, 1)
  assert hasPiece(bf, 2)
  doAssert pm.generateBitfield() == @[0xa0'u8]

  echo "PASS: generate bitfield"

block verifiedSnapshots:
  let pm = newPieceManager(makeTorrentInfo(10, 1))
  doAssert pm.verifiedRevision == 0
  for pi in [0, 7, 9]: pm.restoreVerifiedPiece(pi)
  pm.restoreVerifiedPiece(9)
  doAssert pm.verifiedRevision == 3
  var first = pm.generateBitfield()
  var second = pm.generateBitfield()
  let checkpoint = pm.generateBitfield()
  doAssert first == @[0x81'u8, 0x40] and second == first and checkpoint == first
  # A snapshot can outlive recheck and be changed by its owner independently.
  first[0] = 0xff
  second[1] = 0xff
  doAssert first[1] == 0x40 and second[0] == 0x81
  doAssert pm.generateBitfield() == @[0x81'u8, 0x40]
  doAssert pm.verifiedRevision == 3
  pm.failAndResetPiece(0)
  pm.restoreVerifiedPiece(8)
  doAssert pm.verifiedCount == 3 and pm.verifiedRevision == 5
  doAssert pm.generateBitfield() == @[0x01'u8, 0xc0]
  pm.failPiece(7)
  pm.resetPiece(9)
  doAssert pm.verifiedRevision == 7 and pm.generateBitfield() == @[0'u8, 0x80]
  doAssert checkpoint == @[0x81'u8, 0x40]
  echo "PASS: owned verified snapshots and revisions survive equal-count rechecks"

block verifiedMembership:
  let pm = newPieceManager(makeTorrentInfo(2 * BlockSize, 2 * BlockSize))
  let data = newString(BlockSize)
  doAssert pm.generateBitfield() == @[0'u8]
  for success in [false, true]:
    doAssert not pm.receiveBlock(0, 0, data)
    doAssert pm.receiveBlock(0, BlockSize, data)
    pm.markOptimistic(0)
    doAssert pm.verifiedRevision == 0 and pm.generateBitfield() == @[0'u8]
    pm.applyOptimisticVerification(0, success)
    if not success:
      doAssert pm.verifiedRevision == 0 and pm.generateBitfield() == @[0'u8]
      pm.resetPiece(0)
  doAssert pm.verifiedRevision == 1 and pm.generateBitfield() == @[0x80'u8]
  discard pm.getPieceData(0)
  doAssert pm.verifiedRevision == 1
  pm.resetPiece(0)
  doAssert pm.verifiedRevision == 2 and pm.generateBitfield() == @[0'u8]
  doAssert not pm.receiveBlock(0, 0, data)
  doAssert pm.receiveBlock(0, BlockSize, data)
  pm.applyVerification(0, true)
  doAssert pm.verifiedRevision == 3 and pm.generateBitfield() == @[0x80'u8]
  echo "PASS: pending and failed optimistic candidates never enter the verified index"

block verifiedTail:
  for count in 0 .. 17:
    let pm = newPieceManager(makeTorrentInfo(count, 1))
    doAssert pm.generateBitfield() == newBitfield(count)
    for pi in 0 ..< count: pm.restoreVerifiedPiece(pi)
    let full = pm.generateBitfield()
    doAssert full.len == (count + 7) div 8
    for pi in 0 ..< full.len * 8: doAssert full.hasPiece(pi) == (pi < count)
    for pi in 0 ..< count: pm.failAndResetPiece(pi)
    doAssert pm.generateBitfield() == newBitfield(count)
    doAssert pm.verifiedRevision == uint64(count * 2)
  echo "PASS: verified snapshots support empty torrents and all tail lengths"

# Reset piece
block testResetPiece:
  let info = makeTorrentInfo(32768, 32768)
  let pm = newPieceManager(info)

  pm.pieces[0].state = psPartial
  pm.pieces[0].blocks[0].state = bsReceived

  pm.resetPiece(0)
  assert pm.pieces[0].state == psEmpty
  assert pm.pieces[0].blocks[0].state == bsEmpty
  assert pm.pieces[0].receivedBytes == 0

  echo "PASS: reset piece"

# Download accounting after hash-fail reset
block testDownloadAccountingDrift:
  let info = makeTorrentInfo(32768, 32768)
  let pm = newPieceManager(info)

  # Send wrong data (will fail verification)
  var wrongData1 = newString(16384)
  var wrongData2 = newString(16384)
  discard pm.receiveBlock(0, 0, wrongData1)
  let complete = pm.receiveBlock(0, 16384, wrongData2)
  assert complete
  assert pm.downloaded == 32768, "downloaded should be 32768 but got " & $pm.downloaded

  let valid = pm.verifyPiece(0)
  assert not valid
  assert pm.pieces[0].state == psFailed

  # After failed verification + reset, downloaded should be decremented
  pm.resetPiece(0)
  assert pm.downloaded == 0, "downloaded should be 0 after reset but got " & $pm.downloaded
  assert pm.bytesRemaining == 32768, "bytesRemaining should be 32768 but got " & $pm.bytesRemaining

  echo "PASS: download accounting after hash-fail reset"

# Rarest-first piece selection
block testRarestFirst:
  let info = makeTorrentInfo(4 * 32768, 32768)
  let pm = newPieceManager(info)

  var peerBf = newBitfield(4)
  setPiece(peerBf, 0)
  setPiece(peerBf, 1)
  setPiece(peerBf, 2)
  setPiece(peerBf, 3)

  # Simulate availability: piece 2 is rarest (1 peer has it)
  var avail = @[5, 3, 1, 4]

  let sel = pm.selectPiece(peerBf, avail)
  assert sel == 2  # Rarest piece

  echo "PASS: rarest-first piece selection"

block testPriorityAndEndgame:
  let info = TorrentInfo(pieceLength: BlockSize * 2, totalLength: BlockSize * 6,
                         pieces: newString(60))
  let pm = newPieceManager(info)
  let bf = @[0xe0'u8]
  let availability = @[1, 5, 3]
  let wanted = @[false, true, true]
  doAssert pm.selectPiece(bf, availability, wanted = wanted) == 2
  doAssert pm.selectPiece(bf, availability, wanted = wanted,
    highPriority = @[false, true, false]) == 1
  doAssert pm.selectPiece(bf, availability, sequential = wanted) == 1
  for pi in 1 .. 2:
    for offset in [0, BlockSize]: pm.markBlockRequested(pi, offset)
  doAssert not pm.inEndgame() and pm.inEndgame(wanted)
  pm.registerRacer(1, 0, "peer")
  let eg = pm.getEndgameBlocks(bf, 1, wanted, "peer")
  doAssert eg == @[(1, BlockSize, BlockSize)]
  doAssert pm.getEndgameBlocks(bf, 1, wanted, "peer", true, @[2'u32]) ==
    @[(2, 0, BlockSize)]
  doAssert pm.getNeededBlocks(0, 0).len == 0
  doAssert pm.selectPiece(bf, availability, wanted = wanted) == -1
  discard pm.receiveBlock(2, 0, newString(BlockSize))
  doAssert pm.getCrossRaceBlocks("other", bf, 8, wanted = wanted) ==
    @[(2, BlockSize, BlockSize)]
  doAssert pm.getCrossRaceBlocks("other", bf, 8, wanted = @[true, true, false]).len == 0
  echo "PASS: priority masks, selective endgame and unique racing"

block testRaceWithdrawal:
  let pm = newPieceManager(makeTorrentInfo(BlockSize, BlockSize))
  for key in ["a", "b", "c", "d"]: pm.registerRacer(0, 0, key)
  doAssert pm.withdrawRacer(0, 0, "b") == ""
  doAssert pm.getRacingPeers(0, 0) == @["a", "d", "c"]
  doAssert pm.withdrawRacer(0, 0, "a") == "c"
  doAssert pm.withdrawRacer(0, 0, "a") == ""
  doAssert pm.withdrawRacer(0, 0, "c") == "d"
  pm.unregisterRacer(0, 0, "d")
  doAssert pm.getRacingPeers(0, 0).len == 0
  echo "PASS: withdrawing a lead or secondary racer reports only actual promotions"

block testBatchPicker:
  let info = TorrentInfo(pieceLength: BlockSize * 2, totalLength: BlockSize * 16,
                         pieces: newString(160))
  let pm = newPieceManager(info)
  let bf = @[0xfe'u8] # Peer lacks piece 7.
  let availability = @[1, 4, 3, 5, 5, 1, 1, 1]
  let wanted = @[true, true, true, true, true, true, false, true]
  let priority = @[false, false, true, false, false, false, true, true]
  let ordered = @[false, false, false, true, true, false, false, false]
  discard pm.receiveBlock(1, 0, newString(BlockSize))
  pm.markBlockRequested(5, 0)
  pm.markBlockRequested(5, BlockSize)
  # Two sequential pieces, a high priority piece, a partial, then a rare one.
  let expected = @[3, 4, 2, 1, 0]
  for limit in 0 .. 10:
    doAssert pm.selectPieces(bf, availability, limit, wanted, priority, ordered) ==
      expected[0 ..< min(limit, expected.len)]
  pm.markBlockRequested(1, BlockSize)
  doAssert pm.selectPieceSimple(bf) == 0
  let ties = pm.selectPieces(bf, newSeq[int](8), 3)
  doAssert ties.len == 3 and ties[0] != ties[1] and ties[1] != ties[2] and ties[2] != ties[0]
  echo "PASS: batch picker limits, ranks, availability, exclusions and unique ties"

block changedPages:
  proc ranges(pm: PieceManager, since: uint64): seq[Slice[int]] =
    for changed in pm.changedPieceRanges(since): result.add(changed)
  let empty = newPieceManager(TorrentInfo())
  doAssert empty.ranges(high(uint64)).len == 0
  let pm = newPieceManager(makeTorrentInfo(517, 1))
  pm.restoreVerifiedPiece(0)
  let first = pm.pieceRevision
  doAssert pm.ranges(high(uint64)) == @[0 .. 516]
  doAssert pm.ranges(0) == @[0 .. 516]
  doAssert pm.ranges(first).len == 0
  pm.restoreVerifiedPiece(127)
  pm.restoreVerifiedPiece(128)
  let second = pm.pieceRevision
  doAssert pm.ranges(first) == @[0 .. 255]
  pm.resetPiece(127)
  pm.restoreVerifiedPiece(516)
  doAssert pm.ranges(second) == @[0 .. 127, 512 .. 516]
  doAssert pm.ranges(first) == @[0 .. 255, 512 .. 516]
  doAssert pm.ranges(pm.pieceRevision).len == 0
  doAssert pm.ranges(first) == @[0 .. 255, 512 .. 516]
  echo "PASS: independent piece change ranges cover adjacent, skipped and tail updates"

block orderedRegions:
  let empty = newPieceManager(TorrentInfo())
  doAssert empty.pieceRevision == 0 and empty.pieceRegions().len == 0
  # Uneven division puts three pieces in the first region and two in
  # each subsequent one. The first snapshot must include earlier changes.
  const count = 2 * MaxPieceRegions + 1
  let pm = newPieceManager(makeTorrentInfo(count, 1))
  pm.restoreVerifiedPiece(0)
  doAssert pm.receiveBlock(2, 0, "x")
  pm.markOptimistic(2)
  pm.restoreVerifiedPiece(count - 1)
  let rev = pm.pieceRevision
  let before = pm.pieceRegions()
  doAssert rev > 0 and pm.pieceRevision == rev
  doAssert before.len == MaxPieceRegions
  doAssert before[0] == PieceRegion(total: 3, verified: 1, pending: 1)
  doAssert before[^1] == PieceRegion(total: 2, verified: 1)
  for i in 1 ..< before.high: doAssert before[i] == PieceRegion(total: 2)

  pm.applyOptimisticVerification(2, true)
  pm.restoreVerifiedPiece(3)
  pm.restoreVerifiedPiece(3) # No change on an already restored piece.
  pm.failAndResetPiece(count - 1)
  doAssert pm.pieceRevision == rev + 3
  var snapshot = pm.pieceRegions()
  doAssert snapshot[0] == PieceRegion(total: 3, verified: 2, optimisticVerified: 1)
  doAssert snapshot[1] == PieceRegion(total: 2, verified: 1)
  doAssert snapshot[^1] == PieceRegion(total: 2)
  doAssert before[0].pending == 1 and before[^1].verified == 1
  snapshot[0].verified = 999
  doAssert pm.pieceRegions()[0].verified == 2
  echo "PASS: ordered piece regions are bounded, position-accurate and independent"

block regionTransitions:
  let pm = newPieceManager(makeTorrentInfo(3 * BlockSize, 3 * BlockSize))
  let data = newString(BlockSize)
  doAssert pm.pieceRegions() == @[PieceRegion(total: 1)]
  pm.markBlockRequested(0, 0)
  doAssert pm.pieceRevision == 0
  doAssert not pm.receiveBlock(0, 0, data)
  doAssert pm.pieceRevision == 1 and pm.pieceRegions()[0].partial == 1
  doAssert not pm.receiveBlock(0, 0, data)
  doAssert not pm.receiveBlock(0, BlockSize, data)
  doAssert pm.pieceRevision == 1 # Duplicate and further partial blocks are unchanged.
  doAssert pm.receiveBlock(0, BlockSize * 2, data)
  doAssert pm.pieceRevision == 2 and pm.pieceRegions()[0].partial == 1
  pm.markOptimistic(0)
  doAssert pm.pieceRegions() == @[PieceRegion(total: 1, pending: 1)]
  pm.applyOptimisticVerification(0, false)
  doAssert pm.pieceRegions() == @[PieceRegion(total: 1, failed: 1)]
  pm.resetPiece(0)
  doAssert pm.pieceRegions() == @[PieceRegion(total: 1)]
  doAssert pm.pieceRevision == 5
  echo "PASS: piece revision follows state changes, including failures and rollback"

echo "ALL PIECE MANAGER TESTS PASSED"
