## Run with nim c -d:release -r benchmarks/request_pipeline.nim
## Fill one peer pipeline from an empty torrent. No sockets or disk access.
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
