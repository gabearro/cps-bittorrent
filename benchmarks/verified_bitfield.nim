## Run with nim c -r -d:release benchmarks/verified_bitfield.nim.
## Compare a first handshake, repeated snapshots, and equal-count rechecks.

import std/[monotimes, times]
import cps/bittorrent/[metainfo, pieces]

const
  Count = 100_003
  Rounds = 512

let info = TorrentInfo(totalLength: Count.int64 * BlockSize,
                       pieceLength: BlockSize, pieces: newString(Count * 20))
let pm = newPieceManager(info)
for pi in countup(0, Count - 1, 2):
  pm.restoreVerifiedPiece(pi)

let start = getMonoTime()
let original = pm.generateBitfield()
let first = getMonoTime()
doAssert original.len == (Count + 7) div 8 and original[^1] == 0xa0
for i in 0 ..< Rounds:
  let snapshot = pm.generateBitfield()
  doAssert snapshot[0] == 0xaa and snapshot[^1] == 0xa0
let copied = getMonoTime()
for i in 0 ..< Rounds:
  pm.failAndResetPiece(i and 1)
  pm.restoreVerifiedPiece(1 - (i and 1))
  let snapshot = pm.generateBitfield()
  doAssert snapshot[0] == (if (i and 1) == 0: 0x6a else: 0xaa)
  doAssert original[0] == 0xaa and snapshot[^1] == 0xa0
let swapped = getMonoTime()
echo "pieces=", Count, " bytes=", original.len, " rounds=", Rounds,
     " first_us=", (first - start).inMicroseconds,
     " copies_us=", (copied - first).inMicroseconds,
     " swaps_and_copies_us=", (swapped - copied).inMicroseconds
