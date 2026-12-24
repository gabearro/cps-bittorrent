## Count distinct suppliers through the live event handler, without sockets.
include cps/bittorrent/client

proc exercise(): CpsVoidFuture {.cps.} =
  let info = TorrentInfo(name: "dedup", pieceLength: 4, totalLength: 16,
    files: @[FileEntry(path: "dedup", length: 16)], pieces: repeat('x', 4 * 20))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = csDownloading
  let a = newPeerConn("127.0.0.1", 5101, info.infoHash, tc.peerId, tc.peerEvents)
  let b = newPeerConn("127.0.0.1", 5102, info.infoHash, tc.peerId, tc.peerEvents)
  await lock(tc.mtx)
  try:
    for p in [a, b]:
      p.state = psActive
      tc.setPeer(p.cachedAddr, p)

    # A peer can begin with HAVEs instead of a bitfield.
    let first = PeerEvent(kind: pekHave, peerAddr: a.cachedAddr, haveIndex: 2)
    await tc.handlePeerEvent(first)
    await tc.handlePeerEvent(first)
    doAssert tc.availability == @[0, 0, 1, 0]

    # The second peer already advertises 0, 1 and 3. Only piece 2 is new.
    await tc.handlePeerEvent(PeerEvent(kind: pekBitfield, peerAddr: b.cachedAddr,
                                       bitfield: @[0xd0'u8]))
    await tc.handlePeerEvent(PeerEvent(kind: pekHave, peerAddr: b.cachedAddr, haveIndex: 1))
    doAssert tc.availability == @[1, 1, 1, 1]
    await tc.handlePeerEvent(PeerEvent(kind: pekHave, peerAddr: b.cachedAddr, haveIndex: 2))
    await tc.handlePeerEvent(first)
    doAssert tc.availability == @[1, 1, 2, 1]

    # Removing a supplier must undo exactly one contribution. A duplicate
    # disconnect cannot erase the remaining supplier's copy.
    a.state = psDisconnected
    let gone = PeerEvent(kind: pekDisconnected, peerAddr: a.cachedAddr)
    await tc.handlePeerEvent(gone)
    await tc.handlePeerEvent(gone)
    doAssert tc.availability == @[1, 1, 1, 1]
    await tc.handlePeerEvent(PeerEvent(kind: pekHaveNone, peerAddr: b.cachedAddr))
    doAssert tc.availability == @[0, 0, 0, 0]
  finally:
    unlock(tc.mtx)

let check = exercise()
runCps(check)
check.read()
echo "PASS: duplicate HAVE and disconnect events preserve the exact number of suppliers"
