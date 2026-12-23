## Compare the live index with a linear scan on the same peer and piece data.
## nim c -r -d:release benchmarks/candidate_index.nim
import std/[monotimes, times, strformat, sets, algorithm]
import cps/bittorrent/[metainfo, pieces, peer_protocol, utils]

proc linear(pm: PieceManager, bf: seq[byte], availability: seq[int],
            exclude: HashSet[int] = default(HashSet[int]),
            wanted, highPriority, sequential: seq[bool] = @[]): int {.noinline.} =
  # Reference implementation of the original priority, partial, rarity and
  # random tie-break rules, scanning all pieces and individual block states.
  result = -1
  var best: tuple[priority, progress, scarcity: int]
  var ties = 0
  for i in 0 ..< min(pm.totalPieces, bf.len * 8):
    if (wanted.len > 0 and (i >= wanted.len or not wanted[i])) or
       not bf.hasPiece(i) or (exclude.len > 0 and i in exclude): continue
    let piece = addr pm.pieces[i]
    if piece.state notin {psPartial, psEmpty}: continue
    var free = false
    for b in piece.blocks:
      if b.state == bsEmpty:
        free = true
        break
    if not free: continue
    if i < sequential.len and sequential[i]: return i
    let rarity = if i < availability.len: availability[i] else: 0
    let rank = (ord(i < highPriority.len and highPriority[i]), piece.receivedBytes, -rarity)
    if result < 0 or best < rank:
      best = rank
      ties = 1
      result = i
    elif rank == best:
      inc ties
      if btRand(ties) == 0: result = i

const count = 100_000
let info = TorrentInfo(pieceLength: BlockSize, totalLength: count.int64 * BlockSize,
                       pieces: newString(count * 20))
let pm = newPieceManager(info)
var availability = newSeq[int](count)
var peer = newBitfield(count)
for i in 0 ..< count:
  peer.setPiece(i)
  availability[i] = 1 + (i * 43 mod 97)
for stride in [1, 10, 100, 1_000]:
  for i in 0 ..< count:
    if i mod stride != 0: pm.restoreVerifiedPiece(i)
  let iterations = 40
  template measure(pick: untyped): float =
    let started = getMonoTime()
    for attempt in 0 ..< iterations:
      let pi = pick
      doAssert pi >= 0 and availability[pi] == 1
    (getMonoTime() - started).inNanoseconds.float / iterations.float / 1000
  var before, after: array[5, float]
  for i in 0..4:
    before[i] = measure(linear(pm, peer, availability))
    after[i] = measure(pm.selectPiece(peer, availability))
  before.sort()
  after.sort()
  echo &"{count div stride:>6} free of {count}: full scan {before[2]:.2f} us, index {after[2]:.2f} us"
