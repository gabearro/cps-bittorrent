## Run with nim c -r -d:release benchmarks/peer_scheduling.nim.
## Synthetic delivery traces drive real request queues. No peers or files.
include cps/bittorrent/client
import std/monotimes

proc fixture(count, blocks: int): TorrentClient =
  let total = count * blocks * BlockSize
  let info = TorrentInfo(name: "demo", pieceLength: blocks * BlockSize,
    totalLength: total, pieces: newString(count * 20),
    files: @[FileEntry(path: "video", length: total)])
  result = newTorrentClient(TorrentMetainfo(info: info))
  result.state = csDownloading

proc source(client: TorrentClient, port, slots: int): PeerConn =
  result = newPeerConn("127.0.0.1", port.uint16, client.metainfo.info.infoHash,
    client.peerId, client.peerEvents)
  result.state = psActive
  result.peerChoking = false
  result.extensions.reqq = slots
  result.requestDepth = slots
  result.peerBitfield = newBitfield(client.pieceMgr.totalPieces)
  for i in 0 ..< client.pieceMgr.totalPieces: setPiece(result.peerBitfield, i)
  client.setPeer(result.cachedAddr, result)

discard getEventLoop()
block highDelay:
  # 600 ms to the first response, then a short burst. The first frame
  # alone says little about the peer's sustainable payload throughput.
  let tc = fixture(1024, 1)
  let seed = tc.source(4900, 128)
  seed.requestDepth = 0
  tc.requestBlocks(seed)
  let cold = seed.pendingRequests
  doAssert cold == 16
  let first = seed.requestProgressAt + 0.6
  for i in 0 ..< cold:
    let req = seed.activeRequests[0]
    let arrival = first + i.float * 0.001
    when compiles(seed.removeActiveRequest(req.pieceIdx, req.offset, arrival)):
      doAssert seed.removeActiveRequest(req.pieceIdx, req.offset, arrival)
    else:
      doAssert seed.removeActiveRequest(req.pieceIdx, req.offset)
    seed.recordDelivery(arrival)
  echo "delayed burst initial=", cold, " next_target=", tc.requestTarget(seed)

block endgame:
  let tc = fixture(16, 8)
  let primary = tc.source(5001, 128)
  tc.requestBlocks(primary)
  doAssert primary.pendingRequests == 128
  var duplicates = 0
  let started = getMonoTime()
  for i in 1 .. 16:
    let spare = tc.source(5001 + i, 128)
    tc.requestBlocks(spare)
    duplicates += spare.pendingRequests
  echo "endgame primary=128 fresh_duplicates=", duplicates,
       " extra_requested_bytes=", duplicates * BlockSize,
       " scheduler_us=", (getMonoTime() - started).inMicroseconds

block seeking:
  let tc = fixture(256, 1)
  let slow = tc.source(6001, 8)
  let fast = tc.source(6002, 8)
  for peer in [slow, fast]:
    let step = if peer == slow: 0.18 else: 0.005
    peer.startDeliveryWindow(1000)
    for i in 1 .. 100: peer.recordDelivery(1000.0 + step * i.float)
  let started = getMonoTime()
  var slowFirst = 0
  const Seeks = 80
  for i in 0 ..< Seeks:
    let piece = 16 + (i mod 8) * 24
    tc.configurePlayback(PlaybackWindow(active: true, fileIndex: 0,
      offset: piece * BlockSize, length: 16 * BlockSize, bytesPerSecond: BlockSize))
    let first = tc.pieceRequests(piece)
    doAssert first.requestCount > 0
    if slow.cachedAddr in first.peers: inc slowFirst
    for peer in [slow, fast]: discard tc.releaseRequests(peer, peer.cachedAddr)
  echo "seeks=", Seeks, " slow_first=", slowFirst, " fast_first=", Seeks - slowFirst,
       " scheduler_us=", (getMonoTime() - started).inMicroseconds
