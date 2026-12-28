## Exercise the v2 route selector on a magnet that only lacks piece layers.
## Do not start the client, the dial worker or any transport.
include cps/bittorrent/client
# Resolve the shared fixture through the engine source path in either checkout.
include "cps/../../tests/bittorrent/v2_fixture"

const
  Hosts = ["192.0.2.1", "192.0.2.2", "192.0.2.3"]
  ActivePort = 6000'u16
  NewPort = 6001'u16

proc handle(tc: TorrentClient, peer: PeerConn, kind: PeerEventKind) =
  var msg = PeerEvent(kind: kind, peerAddr: peer.cachedAddr, connGeneration: peer.connGeneration)
  let task = tc.handlePeerEvent(msg)
  runCps(task)
  task.read()

proc fixture(primary: string, limit: int): TorrentClient =
  let meta = parseTorrent(encode(v2Fixture(true)))
  let v2 = meta.info.infoHashV2
  let magnet = MagnetLink(infoHash: (if primary == "primary1": meta.info.infoHash else: v2.truncated),
    hasV1: primary == "primary1", infoHashV2: v2)
  result = newMagnetClient(magnet, ClientConfig(metadataOnly: true, maxPeers: limit))
  result.state = csDownloading
  let task = result.receiveMetainfo(meta.rawInfoDict, epochTime())
  runCps(task)
  task.read()
  doAssert result.layerExchange != nil and result.storageMgr == nil and result.hasAlternate

proc route(tc: TorrentClient, modern: bool): SwarmRoute =
  let info = tc.metainfo.info
  tc.swarmFor(if modern: info.infoHashV2.truncated else: info.infoHashV1)

proc occupy(tc: TorrentClient, ip, state: string) =
  let wire = tc.swarmHash(tc.route(state == "ready"))
  let peer = newPeerConn(ip, ActivePort, wire, tc.peerId, tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  peer.connGeneration = tc.nextConnGeneration
  peer.source = srcTracker
  peer.usingV2 = state == "ready"
  tc.setPeer(peer.cachedAddr, peer)
  inc tc.halfOpenCount
  if state != "trying":
    peer.state = psActive
    tc.handle(peer, pekConnected)
    if state == "closing": peer.closeStream()

proc closing(tc: TorrentClient): int =
  for p in tc.peers.values:
    if p.state == psDisconnected: inc result

proc choose(tc: TorrentClient): string =
  let before = tc.closing
  let index = tc.nextDial()
  if index < 0:
    if tc.closing == before: return "wait"
    return "retire" & $(tc.closing - before)
  let peer = tc.nextPeer(index)
  let hash = tc.swarmHash(peer.swarm)
  let kind = if hash == tc.metainfo.info.infoHashV2.truncated: "v2"
             elif hash == tc.metainfo.info.infoHashV1: "v1"
             else: "unknown"
  kind & $char(ord('A') + Hosts.find(peer.ip)) & (if peer.port == ActivePort: "-old" else: "")

proc runTrace(line: string): string =
  let words = line.splitWhitespace()
  let tc = fixture(words[0], parseInt(words[1]))
  defer: tc.releaseTransfers()
  var steps: seq[string]
  for i in 2..<words.len:
    let token = words[i]
    case token
    of "poll": steps.add(tc.choose())
    of "drain":
      for key in tc.snapshotPeerKeys():
        let peer = tc.peers[key]
        if peer.state == psDisconnected: tc.handle(peer, pekDisconnected)
    else:
      let host = Hosts[ord(token[^1]) - ord('A')]
      let kind = token[0..^2]
      case kind
      of "legacy", "trying", "ready", "closing": tc.occupy(host, kind)
      of "finish":
        let peer = tc.peers[peerKey(host, ActivePort)]
        peer.state = psActive
        tc.handle(peer, pekConnected)
      of "v1", "v2", "alias":
        let port = if kind == "alias": ActivePort else: NewPort
        discard tc.queuePeerIfNeeded(host, port, srcTracker, swarm = tc.route(kind != "v1"))
      else: raise newException(ValueError, "Unknown event " & token)
  var requests = 0
  for p in tc.peers.values:
    while not p.commands.isEmpty:
      if p.commands.recv().read().id == msgHashRequest: inc requests
  steps.join("/") & " queued=" & $tc.pendingPeers.len & " closing=" & $tc.closing &
    " requests=" & $requests

discard getEventLoop()
for line in stdin.lines:
  echo runTrace(line)
