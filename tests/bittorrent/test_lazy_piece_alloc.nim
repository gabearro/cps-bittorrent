## Tests for lazy piece buffer allocation.
## Verifies that piece buffers are not allocated upfront and are
## deallocated after verification or failure.

include cps/bittorrent/pieces
import cps/bittorrent/sha1

proc makeTestInfo(pieceLength: int, totalLength: int64): TorrentInfo =
  result.pieceLength = pieceLength
  result.totalLength = totalLength
  result.files = @[FileEntry(path: "test.bin", length: totalLength)]
  let numPieces = int((totalLength + int64(pieceLength) - 1) div int64(pieceLength))
  result.pieces = newString(numPieces * 20)

block: # pieces start with empty buffers (lazy allocation)
  let info = makeTestInfo(65536, 65536 * 100)  # 100 pieces of 64KB
  let pm = newPieceManager(info)

  var totalBufferSize = 0
  for i in 0 ..< pm.totalPieces:
    totalBufferSize += pm.pieces[i].data.len

  assert totalBufferSize == 0, "no buffers should be allocated upfront, got " & $totalBufferSize & " bytes"
  echo "PASS: pieces start with empty buffers"

block: # buffer allocated on first block receipt
  let info = makeTestInfo(32768, 32768)  # 1 piece of 32KB = 2 blocks
  let pm = newPieceManager(info)

  assert pm.pieces[0].data.len == 0, "buffer should be empty initially"

  let data = newString(BlockSize)
  discard pm.receiveBlock(0, 0, data)

  assert pm.pieces[0].data.len == 32768, "buffer should be allocated on first block, got " & $pm.pieces[0].data.len
  echo "PASS: buffer allocated on first block receipt"

block: # buffer released after getPieceData
  let pieceLen = 32768
  # Build a piece whose SHA1 we know
  var pieceData = newString(pieceLen)
  for i in 0 ..< pieceLen:
    pieceData[i] = char(i mod 256)
  let hash = sha1(pieceData)

  # Build info with correct hash
  var info: TorrentInfo
  info.pieceLength = pieceLen
  info.totalLength = int64(pieceLen)
  info.files = @[FileEntry(path: "test.bin", length: int64(pieceLen))]
  info.pieces = newString(20)
  copyMem(addr info.pieces[0], unsafeAddr hash[0], 20)

  let pm = newPieceManager(info)

  # Feed all blocks
  var offset = 0
  while offset < pieceLen:
    let blockLen = min(BlockSize, pieceLen - offset)
    discard pm.receiveBlock(0, offset, pieceData[offset ..< offset + blockLen])
    offset += blockLen

  assert pm.pieces[0].state == psComplete
  assert pm.pieces[0].data.len == pieceLen

  let valid = pm.verifyPiece(0)
  assert valid, "piece should verify correctly"

  # getPieceData should return the data and release the buffer
  let retrieved = pm.getPieceData(0)
  assert retrieved.len == pieceLen, "retrieved data should have correct length"
  assert pm.pieces[0].data.len == 0, "buffer should be released after getPieceData"
  echo "PASS: buffer released after getPieceData"

block: # buffer released on verification failure
  let pieceLen = 32768
  var info: TorrentInfo
  info.pieceLength = pieceLen
  info.totalLength = int64(pieceLen)
  info.files = @[FileEntry(path: "test.bin", length: int64(pieceLen))]
  # Wrong hash (all zeros)
  info.pieces = newString(20)

  let pm = newPieceManager(info)

  var pieceData = newString(pieceLen)
  for i in 0 ..< pieceLen:
    pieceData[i] = char(i mod 256)

  var offset = 0
  while offset < pieceLen:
    let blockLen = min(BlockSize, pieceLen - offset)
    discard pm.receiveBlock(0, offset, pieceData[offset ..< offset + blockLen])
    offset += blockLen

  assert pm.pieces[0].state == psComplete
  let valid = pm.verifyPiece(0)
  assert not valid, "piece should fail verification (wrong hash)"
  assert pm.pieces[0].data.len == 0, "buffer should be released on verification failure"
  echo "PASS: buffer released on verification failure"

block: # buffer released on resetPiece
  let info = makeTestInfo(32768, 32768)
  let pm = newPieceManager(info)

  let data = newString(BlockSize)
  discard pm.receiveBlock(0, 0, data)
  assert pm.pieces[0].data.len > 0, "buffer should exist after block receipt"

  pm.resetPiece(0)
  assert pm.pieces[0].data.len == 0, "buffer should be released on reset"
  echo "PASS: buffer released on resetPiece"

block: # re-download after failure re-allocates buffer
  let info = makeTestInfo(32768, 32768)
  let pm = newPieceManager(info)

  # First download attempt
  let data = newString(BlockSize)
  discard pm.receiveBlock(0, 0, data)
  assert pm.pieces[0].data.len == 32768

  # Reset (failure)
  pm.resetPiece(0)
  assert pm.pieces[0].data.len == 0

  # Second download attempt — buffer re-allocated
  discard pm.receiveBlock(0, 0, data)
  assert pm.pieces[0].data.len == 32768, "buffer should be re-allocated on retry"
  echo "PASS: re-download after failure re-allocates buffer"

block: # memory savings — only active pieces have buffers
  let pieceLen = 65536  # 64KB
  let numPieces = 1000
  let info = makeTestInfo(pieceLen, int64(pieceLen) * int64(numPieces))
  let pm = newPieceManager(info)

  # Only download 3 pieces
  for p in [0, 500, 999]:
    let data = newString(BlockSize)
    discard pm.receiveBlock(p, 0, data)

  var allocatedCount = 0
  for i in 0 ..< pm.totalPieces:
    if pm.pieces[i].data.len > 0:
      allocatedCount += 1

  assert allocatedCount == 3, "only 3 pieces should have allocated buffers, got " & $allocatedCount
  echo "PASS: memory savings — only active pieces have buffers"

block: # Empty, resumed and verified pieces have implicit block records.
  let length = BlockSize * 16
  let pm = newPieceManager(makeTestInfo(length, 1024 * length + 19))
  for i in 0 ..< pm.totalPieces:
    let piece = addr pm.pieces[i]
    let count = if i == 1024: 1 else: 16
    doAssert piece[].blockCount == count
    doAssert pm.getNeededBlocks(i, 16).len == count
    for b in piece[].blockEntries:
      doAssert b.state == bsEmpty
      doAssert b.length == (if i == 1024: 19 else: BlockSize)
    if i != 123:
      pm.restoreVerifiedPiece(i)
      doAssert piece[].blockAt(0).state == bsReceived
      doAssert pm.getNeededBlocks(i).len == 0
    doAssert piece.blockStorage.len == 0
  pm.markBlockRequested(123, 123) # Unaligned, must not allocate.
  doAssert pm.pieces[123].blockStorage.len == 0
  pm.markBlockRequested(123, BlockSize)
  doAssert pm.pieces[123].blockStorage.len == 16
  doAssert pm.pieces[123].blockAt(1).state == bsRequested
  pm.resetPiece(123)
  doAssert pm.pieces[123].blockStorage.len == 0
  for b in pm.pieces[123].blockEntries:
    discard pm.receiveBlock(123, b.offset, newString(b.length))
  doAssert pm.pieces[123].state == psComplete
  pm.applyVerification(123, true)
  doAssert pm.pieces[123].blockStorage.len == 0
  for b in pm.pieces[123].blockEntries: doAssert b.state == bsReceived
  pm.resetPiece(123)
  discard pm.receiveBlock(123, 0, newString(BlockSize))
  pm.failPiece(123)
  doAssert pm.pieces[123].blockStorage.len == 0
  doAssert pm.pieces[123].blockAt(0).state == bsEmpty
  echo "PASS: implicit block state survives restoration, cancellation, verification and reset"

block: # Failed peers must not force permanent allocation across the torrent.
  let length = BlockSize * 16
  let pm = newPieceManager(makeTestInfo(length, 256 * length + 19))
  for i in 0 ..< pm.totalPieces:
    pm.markBlockRequested(i, 0)
    if i != 256:
      pm.markBlockRequested(i, BlockSize)
      pm.cancelBlockRequest(i, BlockSize)
      doAssert pm.pieces[i].blockAt(0).state == bsRequested
    else:
      doAssert pm.pieces[i].blockAt(0).length == 19
    pm.cancelBlockRequest(i, 0)
    doAssert pm.pieces[i].blockStorage.len == 0
    doAssert pm.pieces[i].blockAt(0).state == bsEmpty
  doAssert pm.spareBlocks.len == 1
  pm.markBlockRequested(0, 0)
  doAssert pm.pieces[0].blockAt(0).length == BlockSize
  echo "PASS: cancellation churn retains at most one compatible spare array"

block: # A caller may cancel, verify or reset while iterating a mutable view.
  let pm = newPieceManager(makeTestInfo(2 * BlockSize, 2 * BlockSize))
  for slot in pm.pieces[0].blocks:
    pm.markBlockRequested(0, slot.offset)
  let borrowed = addr pm.pieces[0].blocks[0]
  var seen = 0
  for slot in pm.pieces[0].blocks:
    pm.cancelBlockRequest(0, slot.offset)
    inc seen
  doAssert seen == 2 and pm.getNeededBlocks(0).len == 2
  doAssert pm.spareBlocks.len == 0
  for slot in pm.pieces[0].blocks.mitems:
    if slot.offset == 0: pm.restoreVerifiedPiece(0)
    doAssert slot.state == bsReceived
  for slot in pm.pieces[0].blocks.mitems:
    if slot.offset == 0: pm.resetPiece(0)
    doAssert slot.state == bsEmpty
  doAssert borrowed == addr pm.pieces[0].blocks[0]
  doAssert pm.getNeededBlocks(0).len == 2
  echo "PASS: cancellation and transitions preserve borrowed mutable block slots"

block: # No public sequence was requested, so a live iterator can retire slots.
  let pm = newPieceManager(makeTestInfo(2 * BlockSize, 4 * BlockSize))
  pm.markBlockRequested(0, 0)
  var seen = 0
  for slot in pm.pieces[0].blockEntries:
    doAssert slot.offset == seen * BlockSize
    if seen == 0:
      doAssert slot.state == bsRequested
      pm.cancelBlockRequest(0, 0)
      doAssert pm.pieces[0].blockStorage.len == 0
      pm.markBlockRequested(1, BlockSize)
    else:
      doAssert slot.state == bsEmpty
    inc seen
  doAssert seen == 2 and pm.pieces[0].blockStorage.len == 0
  doAssert pm.pieces[1].blockAt(1).state == bsRequested
  echo "PASS: blockEntries tolerates cancellation and immediate slot reuse"

block: # Preserve mutable and immutable sequence access to block slots.
  var piece = PieceData(totalLength: BlockSize + 1)
  let snapshot = piece
  let values: seq[BlockInfo] = snapshot.blocks
  doAssert values.len == 2 and values[1].length == 1
  doAssert snapshot.blockStorage.len == 0
  for item in piece.blocks.mitems: item.state = bsRequested
  piece.blocks[0].state = bsReceived
  doAssert piece.blockAt(0).state == bsReceived
  doAssert piece.blockAt(1).state == bsRequested
  piece.blocks = values
  doAssert piece.blockAt(0).state == bsEmpty
  echo "PASS: mutable block sequences remain independent of immutable snapshots"

block: # One received block per abandoned piece used to allocate 64 MiB.
  const length = 2 * 1024 * 1024
  let pm = newPieceManager(makeTestInfo(length, 32 * length))
  for pi in 0 ..< pm.totalPieces:
    pm.markBlockRequested(pi, 0)
    pm.markBlockRequested(pi, BlockSize)
    doAssert not pm.receiveBlock(pi, 0, newString(BlockSize))
    pm.cancelBlockRequest(pi, BlockSize)
    doAssert pm.pieces[pi].data.len == 0
    doAssert pm.pieces[pi].blockAt(0).state == bsReceived
  doAssert pm.partialBufferBytes == 32 * BlockSize
  doAssert pm.downloaded == 32 * BlockSize and pm.completedCount == 0
  doAssert pm.activeCount == 0 and pm.idle.len == 32
  pm.discardUnfinished()
  doAssert pm.partialBufferBytes == 0 and pm.downloaded == 0
  doAssert pm.sparse.len == 0 and pm.idle.len == 0
  echo "PASS: 32 abandoned 2 MiB pieces retain just 512 KiB of payload"

block: # Oversized piece and a short final block arriving first.
  const length = 8 * BlockSize + 19
  var info = makeTestInfo(length, length)
  var expected = newString(length)
  for i in 0 ..< length: expected[i] = char((i div BlockSize) + 1)
  for i, b in sha1(expected): info.pieces[i] = char(b)
  let pm = newPieceManager(info, trackAgreement = true, partialBytes = BlockSize)
  var a, b: array[20, byte]
  a[1] = 1
  b[1] = 2
  for bi in [8, 6, 2, 4, 1, 0, 3, 5, 7]:
    let offset = bi * BlockSize
    let data = expected[offset ..< min(length, offset + BlockSize)]
    pm.markBlockRequested(0, offset)
    doAssert pm.receiveBlock(0, offset, data, a) == (bi == 7)
    doAssert pm.checkBlockAgreement(0, offset, data.toOpenArrayByte(0, data.high), b)
    if bi == 8: doAssert pm.partialBufferBytes == 19
    if bi == 1: doAssert pm.partialBufferBytes == length and pm.sparse.len == 0
  doAssert pm.partialBufferBytes == 0 and pm.idleBytes == 0
  doAssert pm.meetsOptimisticThreshold(0)
  doAssert pm.verifyPiece(0)
  doAssert pm.getPieceData(0) == expected
  echo "PASS: sparse agreement, short tail and dense assembly survive one-slot refills"

block: # Descriptor overhead for 128 MiB pieces counts against the cache.
  const length = 128 * 1024 * 1024
  let pm = newPieceManager(makeTestInfo(length, 64'i64 * length), partialBytes = 2 * 1024 * 1024)
  discard pm.pieceRegions()
  for pi in 0 ..< pm.totalPieces:
    pm.markBlockRequested(pi, 0)
    pm.markBlockRequested(pi, BlockSize)
    discard pm.receiveBlock(pi, 0, newString(BlockSize))
    pm.cancelBlockRequest(pi, BlockSize)
    doAssert pm.idleBytes <= pm.idleLimit and pm.activeCount == 0
    doAssert pm.pieces[pi].state == psPartial
  doAssert pm.pieces[0].state == psEmpty and pm.pieces[0].blockStorage.len == 0
  doAssert pm.pieceRegions()[0].partial == 0 and pm.getNeededBlocks(0, 1)[0].offset == 0
  doAssert pm.downloaded == pm.idle.len * BlockSize
  doAssert pm.partialBufferBytes == pm.downloaded and pm.sparse.len == pm.idle.len
  echo "PASS: disconnect churn charges block tables and invalidates evicted regions"

echo "ALL LAZY PIECE ALLOC TESTS PASSED"
