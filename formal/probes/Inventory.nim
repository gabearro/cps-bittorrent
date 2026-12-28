## Two remote inventories cross metadata installation at different cuts.
## The two senders remain choked, so requests cannot change file contents.
include cps/bittorrent/client
import cps/bittorrent/sha1 as fixtureHash
import std/tempfiles

proc deliver(tc: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peer.cachedAddr
  evt.connGeneration = peer.connGeneration
  let f = tc.handlePeerEvent(move(evt))
  runCps(f)
  f.read()

proc attach(tc: TorrentClient, port: uint16): PeerConn =
  result = newPeerConn("127.0.0.1", port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.source = srcTracker
  result.peerSupportsExtensions = true
  result.peerSupportsFastExt = true
  result.connGeneration = port
  tc.setPeer(result.cachedAddr, result)
  tc.deliver(result, PeerEvent(kind: pekConnected))

proc observe(line, root, raw: string): string =
  let words = line.splitWhitespace()
  let tc = newMagnetClient(fixtureHash.sha1(raw), @[], "",
    ClientConfig(downloadDir: root / words[0], maxPeers: 4))
  tc.state = csDownloading
  runCps(lock(tc.mtx))
  defer:
    unlock(tc.mtx)
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
  let senders = [tc.attach(5701), tc.attach(5702)]
  for i in 1 ..< words.len:
    let word = words[i]
    if word == "ready":
      let f = tc.receiveMetainfo(raw, epochTime())
      runCps(f)
      f.read()
      doAssert tc.pieceMgr != nil
      doAssert tc.pieceMgr.verifiedCount ==
        (if words[0] == "all": 9 elif words[0] == "edges": 2 else: 0)
      continue
    let p = senders[ord(word[0]) - ord('A')]
    case word[1 .. ^1]
    of "all": tc.deliver(p, PeerEvent(kind: pekHaveAll))
    of "empty": tc.deliver(p, PeerEvent(kind: pekHaveNone))
    of "edges": tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8, 0x80]))
    of "left":
      p.state = psDisconnected
      tc.deliver(p, PeerEvent(kind: pekDisconnected))
    else:
      let piece = parseInt(word[2 .. ^1])
      if word[1] == '+':
        tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: piece.uint32))
      elif word[1] == '-':
        tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
          extPayload: encodeLtDonthave(piece)))
      else: raise newException(ValueError, word)
  result = tc.availability.join("")
  for p in senders:
    if p.cachedAddr notin tc.peers:
      result.add(" 0/false")
    else:
      result.add(" " & $p.peerPieceCount(tc.pieceMgr.totalPieces) & "/" & $p.amInterested)

discard getEventLoop()
let directory = createTempDir("model-inventory-", "")
try:
  for name in ["empty", "all", "edges"]:
    createDir(directory / name / "demo")
  writeFile(directory / "all" / "demo" / "demo", repeat('x', 9))
  writeFile(directory / "edges" / "demo" / "demo", "x-------x")
  var raw = "d6:lengthi9e4:name4:demo12:piece lengthi1e6:pieces180:"
  for _ in 0 ..< 9:
    for c in fixtureHash.sha1("x"): raw.add(char(c))
  raw.add('e')
  for trace in stdin.lines:
    echo observe(trace, directory, raw)
finally:
  removeDir(directory)
