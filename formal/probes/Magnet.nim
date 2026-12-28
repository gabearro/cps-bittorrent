## Unsent candidates for one magnet and a single configured tracker.
## No workers, DNS, discovery sockets, or outbound dials. Ports distinguish
## two endpoints on the same host. Resolve via the actual BEP 9 handler.
include cps/bittorrent/client
import cps/bittorrent/sha1 as fixtureHash
import std/[tempfiles, options]

proc deliver(tc: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peer.cachedAddr
  evt.connGeneration = peer.connGeneration
  runCps(lock(tc.mtx))
  try:
    let operation = tc.handlePeerEvent(move(evt))
    runCps(operation)
    operation.read()
  finally:
    unlock(tc.mtx)

proc observe(trace: string, root: string): string =
  let steps = trace.splitWhitespace()
  let raw = "d6:lengthi8e4:name4:demo12:piece lengthi4e6:pieces40:" & repeat('x', 40) &
    (if "private" in steps: "7:privatei1ee" else: "e")
  var cfg = defaultConfig()
  cfg.downloadDir = root
  cfg.enableLsd = false
  let tc = newMagnetClient(fixtureHash.sha1(raw), @["https://example.invalid/announce"], "", cfg)
  tc.state = csDownloading
  defer:
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
  let peer = newPeerConn("127.0.0.1", 5800, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  peer.source = srcTracker
  peer.connGeneration = 1
  peer.state = psActive
  peer.peerSupportsExtensions = true
  tc.setPeer(peer.cachedAddr, peer)
  tc.deliver(peer, PeerEvent(kind: pekConnected))
  var ext = newExtensionRegistry()
  discard ext.registerExtension(UtMetadataName)
  discard ext.registerExtension(UtPexName)
  peer.extensions.decodeExtHandshake(ext.encodeExtHandshake(raw.len))
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  let request = peer.commands.tryRecv().get()
  doAssert request.id == msgExtended and decodeMetadataMsg(request.extPayload).msgType == mtRequest
  for step in steps:
    if step in ["private", "public"]:
      tc.deliver(peer, PeerEvent(kind: pekExtMessage, extName: UtMetadataName,
        extPayload: encodeMetadataData(0, raw.len, raw)))
      doAssert tc.rawInfoDict == raw and tc.pieceMgr != nil
      continue
    let port = if step[^1] == 'A': 4500'u16 else: 4501'u16
    let source = case step[0 .. ^2]
      of "tracker": srcTracker
      of "dht": srcDht
      of "pex": srcPex
      else: raise newException(ValueError, "unknown referral")
    discard tc.queuePeerIfNeeded("203.0.113.8", port, source)
  var counts: array[2, int]
  while tc.pendingPeers.len > 0:
    let entry = tc.popPendingPeer()
    inc counts[entry.port.int - 4500]
  result = $counts[0] & $counts[1]

discard getEventLoop()
let directory = createTempDir("model-magnet-", "")
try:
  for trace in stdin.lines:
    echo observe(trace, directory)
finally:
  removeDir(directory)
