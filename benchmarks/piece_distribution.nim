## Replay 640 queue refills for one large, ordinary file. No network or disk.
## Compare equal availability with a last region that has only one source.
## A peer that continually suggests low indices must not override rarity.
include cps/bittorrent/client
import std/[monotimes, strformat]

const
  Count = 18_741
  Blocks = 16
  Samples = 640

proc profile(flat, hints: bool) =
  let length = Blocks * BlockSize
  let size = Count.int64 * length
  let info = TorrentInfo(name: "demo", pieceLength: length, totalLength: size,
    pieces: newString(Count * 20), files: @[FileEntry(path: "demo", length: size)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  let pm = tc.pieceMgr
  tc.state = csDownloading
  let peer = newPeerConn("127.0.0.1", 5002, info.infoHash, tc.peerId, tc.peerEvents)
  peer.state = psActive
  peer.peerChoking = false
  peer.extensions.reqq = Blocks
  peer.requestDepth = Blocks
  peer.peerBitfield = newBitfield(Count)
  tc.setPeer(peer.cachedAddr, peer)
  for i in 0 ..< Count:
    peer.peerBitfield.setPiece(i)
    tc.availability[i] = if flat or i >= Count * 7 div 10: 1 else: 2
  var bins: array[10, int]
  var rare = 0
  var ns = 0'i64
  for i in 0 ..< Samples:
    if hints: peer.suggestedPieces = @[i]
    let start = getMonoTime()
    tc.requestBlocks(peer)
    ns += (getMonoTime() - start).inNanoseconds
    doAssert peer.pendingRequests == Blocks
    while peer.pendingRequests > 0:
      let req = peer.activeRequests[^1]
      let pi = req.pieceIdx
      discard peer.commands.tryRecv()
      doAssert peer.removeActiveRequest(pi, req.offset)
      tc.unregisterRacer(pi, req.offset, peer.cachedAddr)
      if pm.receiveBlock(pi, req.offset, newString(BlockSize), sample = false):
        inc bins[(pi * 10) div Count]
        if tc.availability[pi] == 1: inc rare
        pm.applyVerification(pi, true)
        discard pm.getPieceData(pi)
  doAssert pm.verifiedCount == Samples
  let mode = if flat: "uniform" else: "rare tail"
  echo &"{mode} hints={hints} single-copy={rare}/{Samples} us/refill={ns.float / Samples / 1e3:.1f} deciles={bins}"
  doAssert rare == Samples

for hints in [false, true]:
  for flat in [true, false]:
    profile(flat, hints)
