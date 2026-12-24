## Reconcile a round in which both grants are held by peers that no
## longer want data. Exercise the actual scheduler and its queued controls.
include cps/bittorrent/client

proc checkGrantHandoff(state: ClientState) =
  let info = TorrentInfo(name: "slots", pieceLength: 4, totalLength: 4,
    files: @[FileEntry(path: "slots", length: 4)], pieces: repeat('x', 20))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = state
  tc.config.uploadSlots = 2  # One regular and one optimistic grant.
  var members: array[4, PeerConn]
  for i in 0 ..< members.len:
    let p = newPeerConn("127.0.0.1", uint16(6200 + i), info.infoHash, tc.peerId, tc.peerEvents)
    p.state = psActive
    p.peerInterested = i < 2
    p.amChoking = i < 2
    # In either ranking mode, the idle incumbents have the best interval.
    p.bytesDownloaded = if i < 2: 100 else: 10000
    p.bytesUploaded = p.bytesDownloaded
    tc.setPeer(p.cachedAddr, p)
    members[i] = p

  tc.optimisticPeerKey = members[3].cachedAddr
  tc.optimisticSince = 99
  tc.refreshUnchokes(100)
  doAssert tc.unchokedPeerCount == 2
  doAssert tc.optimisticPeerKey in [members[0].cachedAddr, members[1].cachedAddr]
  for i, p in members:
    doAssert p.amChoking == (i >= 2)
    doAssert p.commands.len == 1
    doAssert p.commands.tryRecv().unsafeGet().id == (if i < 2: msgUnchoke else: msgChoke)

  # An empty interested set must also release the optimistic incumbent
  # before its normal rotation deadline, without repeating prior CHOKEs.
  for p in members: p.peerInterested = false
  tc.refreshUnchokes(110)
  doAssert tc.unchokedPeerCount == 0 and tc.optimisticPeerKey.len == 0
  for i, p in members:
    doAssert p.amChoking
    if i < 2:
      doAssert p.commands.len == 1
      doAssert p.commands.tryRecv().unsafeGet().id == msgChoke
    doAssert p.commands.isEmpty

checkGrantHandoff(csDownloading)
checkGrantHandoff(csSeeding)
echo "PASS: simultaneous loss of interest frees regular and optimistic upload grants"
