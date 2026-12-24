## File selection masks demand. The underlying supply counts must stay live
## even while a file is skipped, including when a peer changes its bitfield.
include cps/bittorrent/client

proc deliver(tc: TorrentClient, event: PeerEvent): CpsVoidFuture {.cps.} =
  await lock(tc.mtx)
  try:
    await tc.handlePeerEvent(event)
  finally:
    unlock(tc.mtx)

proc exercise(): CpsVoidFuture {.cps.} =
  let info = TorrentInfo(name: "rebuild", pieceLength: BlockSize, totalLength: 4 * BlockSize,
    files: @[FileEntry(path: "a.bin", length: 2 * BlockSize),
             FileEntry(path: "b.bin", length: 2 * BlockSize)],
    pieces: repeat('x', 4 * 20))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = csDownloading
  let a = newPeerConn("127.0.0.1", 5201, info.infoHash, tc.peerId, tc.peerEvents)
  let b = newPeerConn("127.0.0.1", 5202, info.infoHash, tc.peerId, tc.peerEvents)
  for p in [a, b]:
    p.state = psActive
    tc.setPeer(p.cachedAddr, p)

  await tc.setFilePriority(1, "skip")
  await tc.deliver(PeerEvent(kind: pekBitfield, peerAddr: a.cachedAddr, bitfield: @[0xc0'u8]))
  await tc.deliver(PeerEvent(kind: pekBitfield, peerAddr: b.cachedAddr, bitfield: @[0x30'u8]))
  doAssert tc.selectedPiecesMask == @[true, true, false, false]
  doAssert tc.availability == @[1, 1, 1, 1]
  doAssert a.amInterested and not b.amInterested

  # While B is skipped, the only supplier of piece 2 changes from b to a.
  await tc.deliver(PeerEvent(kind: pekHave, peerAddr: a.cachedAddr, haveIndex: 2))
  doAssert tc.availability == @[1, 1, 2, 1]
  await tc.deliver(PeerEvent(kind: pekBitfield, peerAddr: b.cachedAddr, bitfield: @[0x10'u8]))
  await tc.deliver(PeerEvent(kind: pekUnchoke, peerAddr: b.cachedAddr))
  doAssert not b.amInterested and b.activeRequests.len == 0
  doAssert tc.availability == @[1, 1, 1, 1]

  # Newly selected work must immediately use the current suppliers.
  await tc.setFilePriorities(@["normal", "normal"])
  doAssert tc.selectedPiecesMask == @[true, true, true, true]
  doAssert b.amInterested and b.activeRequests == @[(3, 0)]
  await tc.setFilePriority(1, "skip")
  doAssert not b.amInterested and b.activeRequests.len == 0
  doAssert tc.availability == @[1, 1, 1, 1]
  await tc.setFilePriority(1, "high")
  doAssert b.amInterested and b.activeRequests == @[(3, 0)]
  doAssert tc.availability == @[1, 1, 1, 1]

let check = exercise()
runCps(check)
check.read()
echo "PASS: selection changes restore interest and requests using availability learned while skipped"
