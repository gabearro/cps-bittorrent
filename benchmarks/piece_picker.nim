## Run with nim c -d:release -r benchmarks/piece_picker.nim
import std/[monotimes, times, strformat, sets]
import cps/bittorrent/[metainfo, pieces, peer_protocol]

for count in [1_000, 10_000, 100_000]:
  let info = TorrentInfo(pieceLength: BlockSize, totalLength: count.int64 * BlockSize,
                         pieces: newString(count * 20))
  let pm = newPieceManager(info)
  var available = newSeq[int](count)
  var bf = newBitfield(count)
  for i in 0 ..< count:
    setPiece(bf, i)
    available[i] = 1 + (i * 43 mod 97)
  var excluded: HashSet[int]
  let iterations = 5_000_000 div count
  var samples: array[3, float]
  for sample in samples.mitems:
    let start = getMonoTime()
    for i in 0 ..< iterations:
      let picked = pm.selectPiece(bf, available, excluded)
      doAssert picked >= 0 and available[picked] == 1
    sample = (getMonoTime() - start).inNanoseconds.float / iterations.float / 1000
  echo &"{count} pieces, microseconds per selection: {samples}"
