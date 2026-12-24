## Inspect actual BEP 11 messages. A local uTP manager is available even to
## TCP connections, so its presence says nothing about the remote endpoint.
include cps/bittorrent/client

proc addMember(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  result.state = psActive
  result.wasConnected = true
  tc.setPeer(result.cachedAddr, result)

proc announcement(receiver: PeerConn): PexMessage =
  doAssert receiver.commands.len == 1
  let frame = receiver.commands.tryRecv().unsafeGet()
  doAssert frame.id == msgExtended and frame.extId == 7
  decodePexMessage(frame.extPayload)

let info = TorrentInfo(name: "pex", pieceLength: 4, totalLength: 4,
  files: @[FileEntry(path: "pex", length: 4)], pieces: repeat('x', 20))
let tc = newTorrentClient(TorrentMetainfo(info: info))
tc.config.enablePex = true
tc.state = csDownloading
let receiver = tc.addMember("127.0.0.1", 6100)
receiver.peerSupportsExtensions = true
receiver.extensions.decodeExtHandshake("d1:md6:ut_pexi7eee")

let tcpPeer = tc.addMember("127.0.0.1", 6101)
tcpPeer.transport = ptTcp
tcpPeer.peerUploadOnly = true
tcpPeer.utpManager = UtpManager()  # Inert, no socket.
let utpPeer = tc.addMember("::1", 6102)
utpPeer.transport = ptUtp
utpPeer.utpManager = tcpPeer.utpManager

let now = getMonoTime()
tc.runPexUpdate(now)
let initial = receiver.announcement()
doAssert initial.added == @[(tcpPeer.ip, tcpPeer.port)]
doAssert initial.addedFlags == @[uint8(pexOutgoing) or uint8(pexSeedOnly)]
doAssert initial.added6 == @[(utpPeer.ip, utpPeer.port)]
doAssert initial.added6Flags == @[uint8(pexOutgoing) or uint8(pexUtp)]

# A flag-only change for the same TCP endpoint must reach the next delta.
tcpPeer.pexHasUtp = true
tcpPeer.pexFlags = uint8(pexUtp)
tc.runPexUpdate(now + initDuration(milliseconds = PexIntervalMs))
let update = receiver.announcement()
doAssert update.added == @[(tcpPeer.ip, tcpPeer.port)]
doAssert update.addedFlags == @[uint8(pexOutgoing) or uint8(pexSeedOnly) or uint8(pexUtp)]
doAssert update.added6.len == 0 and update.dropped.len == 0 and update.dropped6.len == 0
echo "PASS: PEX advertises uTP only for a uTP transport or a remote capability hint"
