## Run the real selector before any metadata has arrived, while the
## transport still owns its slot until the terminal event is processed.
include cps/bittorrent/client

proc occupy(tc: TorrentClient, ip, status: string) =
  let p = newPeerConn(ip, 6010, tc.swarmHash(srPrimary), tc.peerId,
    tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  p.connGeneration = tc.nextConnGeneration
  p.source = srcTracker
  tc.setPeer(p.cachedAddr, p)
  inc tc.halfOpenCount
  if status == "trying": return
  p.state = psActive
  let connected = tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration))
  runCps(connected)
  connected.read()
  if status in ["stale", "serving"]: p.connectedAt = epochTime() - MetadataTimeoutSec - 1
  case status
  of "closing": p.closeStream()
  of "serving":
    var reg = newExtensionRegistry()
    discard reg.registerExtension(UtMetadataName)
    p.extensions.decodeExtHandshake(reg.encodeExtHandshake(800))
    let announced = tc.handlePeerEvent(PeerEvent(kind: pekExtHandshake, peerAddr: p.cachedAddr,
      connGeneration: p.connGeneration, extRegistry: p.extensions))
    runCps(announced)
    announced.read()
    doAssert tc.metadataWindow.pending.len > 0
  of "grace", "stale": discard
  else: raise newException(ValueError, status)

proc closed(tc: TorrentClient): int =
  for p in tc.peers.values:
    if p.state == psDisconnected: inc result

proc decide(tc: TorrentClient): string =
  let before = tc.closed()
  let idx = tc.nextDial()
  let retired = tc.closed() - before
  if idx >= 0:
    if retired != 0: return "dial-and-retire"
    let chosen = tc.nextPeer(idx)
    for p in tc.peers.values:
      if p.ip == chosen.ip: return "busy-IP"
    return "dial"
  if retired == 0: return "wait"
  if retired == 1: return "retire"
  "multiple"

proc observe(line: string): string =
  let steps = line.splitWhitespace()
  var magnet = MagnetLink(hasV1: true)
  magnet.infoHash[0] = 1
  if steps[0] != "single": magnet.infoHashV2[0] = 2
  let tc = newMagnetClient(magnet, ClientConfig(metadataOnly: true, maxPeers: parseInt(steps[1])))
  tc.state = csDownloading
  runCps(lock(tc.mtx))
  defer:
    unlock(tc.mtx)
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
  for i in 2 ..< steps.high:
    let token = steps[i]
    let status = token[0 .. ^2]
    let ip = "192.0.2." & $(1 + ord(token[^1]) - ord('A'))
    if status == "offer":
      let v2 = steps[0] == "dual" or (steps[0] == "mixed" and token[^1] != 'C')
      doAssert tc.queuePeerIfNeeded(ip, 6011, srcTracker,
        swarm = (if v2: srAlternate else: srPrimary))
    else:
      tc.occupy(ip, status)
  result = tc.decide()
  # Poll twice while a handoff has not yet been consumed. A real dial
  # would start an asynchronous handshake and ends this observation.
  if result in ["wait", "retire"]: result.add(" " & tc.decide())

discard getEventLoop()
for line in stdin.lines:
  echo observe(line)
