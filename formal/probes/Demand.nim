## Let two real peer queues pick among three one-block pieces. The
## observation has no preference between equally legitimate owners.
include cps/bittorrent/client

proc dispatch(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = p.cachedAddr
  evt.connGeneration = p.connGeneration
  let f = tc.handlePeerEvent(move(evt))
  runCps(f)
  f.read()

proc observe(line: string): string =
  let words = line.splitWhitespace()
  let info = TorrentInfo(name: "demo", totalLength: 3 * BlockSize, pieceLength: BlockSize,
    pieces: repeat('x', 60), files: @[FileEntry(path: "demo", length: 3 * BlockSize)])
  var cfg = defaultConfig()
  cfg.enableRacing = false
  cfg.enableOptimisticVerification = false
  let tc = newTorrentClient(TorrentMetainfo(info: info), cfg)
  tc.state = csDownloading
  runCps(lock(tc.mtx))
  defer:
    unlock(tc.mtx)
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
  let standby = words[0] == "standby"
  if standby: doAssert tc.setDownloadStandby(true)
  var peers: array[2, PeerConn]
  for i in 0 .. 1:
    let p = newPeerConn("192.0.2." & $(1+i), 6010, info.infoHash,
      tc.peerId, tc.peerEvents, tc.localExtensions)
    peers[i] = p
    p.state = psActive
    p.peerSupportsExtensions = true
    let label = if i == 0: "A" else: "B"
    p.peerSupportsFastExt = (label & "fast") in line
    p.connGeneration = (1+i).uint32
    tc.setPeer(p.cachedAddr, p)
    tc.dispatch(p, PeerEvent(kind: pekConnected))
    var field = newBitfield(3)
    let mask = parseInt(words[i+1])
    for bit in 0 .. 2:
      if (mask and (1 shl bit)) != 0: setPiece(field, bit)
    tc.dispatch(p, PeerEvent(kind: pekBitfield, bitfield: field))

  for i in 3 ..< words.len:
    let event = words[i]
    let p = peers[ord(event[0]) - ord('A')]
    let act = event[1 .. ^1]
    case act
    of "open": tc.dispatch(p, PeerEvent(kind: pekUnchoke))
    of "choke": tc.dispatch(p, PeerEvent(kind: pekChoke))
    of "left":
      p.state = psDisconnected
      tc.dispatch(p, PeerEvent(kind: pekDisconnected))
    else:
      let pi = ord(act[^1]) - ord('0')
      doAssert pi in 0 .. 2
      if act.startsWith("fast"):
        tc.dispatch(p, PeerEvent(kind: pekAllowedFast, haveIndex: pi.uint32))
      elif act[0] == '+':
        tc.dispatch(p, PeerEvent(kind: pekHave, haveIndex: pi.uint32))
      elif act[0] == '-':
        tc.dispatch(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
          extPayload: encodeLtDonthave(pi)))
      else: raise newException(ValueError, "unknown event " & act)
    if standby and tc.pieceMgr.raceTracker.raced.len > 0: return "standby issued requests"

  let ready = tc.seedStats.readyPeers
  if standby: doAssert tc.setDownloadStandby(false)
  var owners: array[3, int]
  for p in peers:
    if p.cachedAddr notin tc.peers: continue
    for (pi, offset) in p.activeRequests:
      if offset != 0 or pi notin 0 .. 2: return "invalid block"
      if not p.peerBitfield.hasPiece(pi): return "unavailable " & $pi
      if p.peerChoking and pi.uint32 notin p.allowedFastSet: return "no grant " & $pi
      if p.cachedAddr notin tc.pieceMgr.raceTracker.raced.getOrDefault((pi, 0)).requesters:
        return "missing owner " & $pi
      inc owners[pi]
  for pi in 0 .. 2:
    if owners[pi] != tc.pieceMgr.raceTracker.raced.getOrDefault((pi, 0)).requesters.len:
      return "extra owner " & $pi
    if (tc.pieceMgr.pieces[pi].blockAt(0).state == bsRequested) != (owners[pi] > 0):
      return "unmatched reservation " & $pi
    result.add($owners[pi])
  result.add(if tc.setDownloadStandby(true): " idle" else: " busy")
  result.add(" " & $ready)

discard getEventLoop()
for line in stdin.lines:
  echo observe(line)
