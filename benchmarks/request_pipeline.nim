## Run with nim c -d:release -r benchmarks/request_pipeline.nim
## Compare a cold pick with repeated refills. No sockets or disk access.
include cps/bittorrent/client
import std/monotimes

const
  count = 100_000
  slots = 250
let info = TorrentInfo(name: "demo", pieceLength: BlockSize,
  totalLength: count * BlockSize, pieces: newString(count * 20))
let tc = newTorrentClient(TorrentMetainfo(info: info))
tc.state = csDownloading
let p = newPeerConn("127.0.0.1", 5001, info.infoHash, tc.peerId, tc.peerEvents)
p.state = psActive
p.peerChoking = false
p.extensions.reqq = slots
p.requestDepth = slots # Time a full refill after the delivery window warmed up.
p.peerBitfield = newBitfield(count)
for i in 0 ..< count:
  setPiece(p.peerBitfield, i)
  tc.availability[i] = 1 + (i * 43 mod 97)
let key = peerKey(p.ip, p.port)
tc.setPeer(key, p)
for trial in 1..3:
  let start = getMonoTime()
  tc.requestBlocks(p)
  let elapsed = (getMonoTime() - start).inMicroseconds
  doAssert p.pendingRequests == slots and tc.pieceMgr.raceTracker.raced.len == slots
  for req in p.activeRequests: doAssert tc.availability[req.pieceIdx] == 1
  echo "250 requests, 100000 pieces: ", elapsed, " us"
  discard tc.releaseRequests(p, key)

proc refills(blocks: int) =
  # A single seeder with equally common pieces. Time only scheduling,
  # including ownership and commands. Retire replies outside the timer.
  const pieces = 32_768
  const rounds = 256
  const batch = 4
  let length = blocks * BlockSize
  let meta = TorrentInfo(name: "demo", pieceLength: length,
    totalLength: pieces.int64 * length, pieces: newString(pieces * 20))
  let client = newTorrentClient(TorrentMetainfo(info: meta))
  let pm = client.pieceMgr
  client.state = csDownloading
  let seed = newPeerConn("127.0.0.1", 5002, meta.infoHash, client.peerId, client.peerEvents)
  seed.state = psActive
  seed.peerChoking = false
  seed.extensions.reqq = batch
  seed.peerBitfield = newBitfield(pieces)
  for i in 0 ..< pieces:
    seed.peerBitfield.setPiece(i)
    client.availability[i] = 1
  client.setPeer(seed.cachedAddr, seed)
  var ns = 0'i64
  for i in 0 ..< rounds:
    let start = getMonoTime()
    client.requestBlocks(seed)
    ns += (getMonoTime() - start).inNanoseconds
    doAssert seed.pendingRequests == batch and seed.commands.len == batch
    while seed.pendingRequests > 0:
      let req = seed.activeRequests[^1]
      discard seed.commands.tryRecv()
      doAssert seed.removeActiveRequest(req.pieceIdx, req.offset)
      client.unregisterRacer(req.pieceIdx, req.offset, seed.cachedAddr)
      if pm.receiveBlock(req.pieceIdx, req.offset, newString(BlockSize), sample = false):
        pm.applyVerification(req.pieceIdx, true)
        discard pm.getPieceData(req.pieceIdx)
  doAssert pm.verifiedCount == rounds * batch div blocks
  echo "pieces=", pieces, " blocks_per_piece=", blocks, " batch=", batch,
    " refills=", rounds, " us_per_refill=", ns.float / (1000 * rounds)

for blocks in [1, 16, 64]: refills(blocks)
