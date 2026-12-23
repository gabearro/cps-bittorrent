## Compare the same piece manager with implicit slots and with every block
## sequence materialized. Run with nim c -r -d:release benchmarks/piece_allocation.nim.
import std/[monotimes, times, strformat]
import cps/bittorrent/[metainfo, pieces]

proc measure(count, size: int, expand: bool) =
  let info = TorrentInfo(totalLength: count.int64 * size, pieceLength: size,
                         pieces: newString(count * 20))
  let before = getOccupiedMem()
  let started = getMonoTime()
  let pm = newPieceManager(info)
  if expand:
    for p in pm.pieces.mitems:
      doAssert p.blocks.len == size div BlockSize
  let initialized = getMonoTime()
  let initialBytes = getOccupiedMem() - before
  for i in 0 ..< count - 128: pm.restoreVerifiedPiece(i)
  for i in count - 128 ..< count: pm.markBlockRequested(i, 0)
  let activeBytes = getOccupiedMem() - before
  let restored = getMonoTime()
  var requests = 0
  for round in 0 ..< 32:
    for i in count - 128 ..< count:
      pm.cancelBlockRequest(i, 0)
      for b in pm.getNeededBlocks(i, 16):
        pm.markBlockRequested(i, b.offset)
        pm.cancelBlockRequest(i, b.offset)
        inc requests
      pm.markBlockRequested(i, 0)
  let finished = getMonoTime()
  doAssert pm.bytesRemaining == 128'i64 * size
  let mode = if expand: "expanded" else: "lazy"
  echo &"{count} pieces of {size} bytes, {mode}, " &
       &"initial {initialBytes} bytes in {(initialized - started).inMicroseconds} us, " &
       &"128 active {activeBytes} bytes, resume {(restored - initialized).inMicroseconds} us, " &
       &"{requests} request/cancel pairs in {(finished - restored).inMicroseconds} us"

for size in [BlockSize, 1024 * 1024]:
  let count = if size == BlockSize: 100_000 else: 50_000
  for expand in [true, false]:
    measure(count, size, expand)

proc sampleAbandoned(count, size: int) =
  let info = TorrentInfo(totalLength: count.int64 * size, pieceLength: size,
                         pieces: newString(count * 20))
  let pm = newPieceManager(info)
  let before = getOccupiedMem()
  let start = getMonoTime()
  for pi in 0 ..< count:
    pm.markBlockRequested(pi, 0)
    pm.markBlockRequested(pi, BlockSize)
    discard pm.receiveBlock(pi, 0, newString(BlockSize))
    pm.cancelBlockRequest(pi, BlockSize)
  let elapsed = (getMonoTime() - start).inMicroseconds
  let live = getOccupiedMem() - before
  doAssert pm.partialBufferBytes <= count * BlockSize
  doAssert pm.downloaded == pm.partialBufferBytes and pm.completedCount == 0
  let retained = pm.partialBufferBytes
  pm.discardUnfinished()
  doAssert pm.partialBufferBytes == 0
  let after = getOccupiedMem() - before
  echo &"{count} interrupted {size}-byte pieces in {elapsed} us, " &
       &"delivered {count * BlockSize} bytes, retained payload {retained}, " &
       &"live bytes including tables {live}, net heap change after discard {after}"

sampleAbandoned(32, 2 * 1024 * 1024)
sampleAbandoned(2048, 2 * 1024 * 1024)
sampleAbandoned(256, 128 * 1024 * 1024)
