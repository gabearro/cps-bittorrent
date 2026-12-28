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

# A downloader still knows when a peer is a full seed. The remote
# encryption preference is independent of the mode used on this link.
utpPeer.extensions.decodeExtHandshake("d1:ei1e1:mdee")
utpPeer.extensions.decodeExtHandshake("d1:pi6102ee")
tcpPeer.encryptionMode = emPreferEncrypted
tcpPeer.extensions.decodeExtHandshake("d1:ei0e1:mdee")
let inventory = tc.handlePeerEvent(PeerEvent(kind: pekBitfield,
  peerAddr: utpPeer.cachedAddr, bitfield: @[0x80'u8]))
runCps(inventory)
inventory.read()
doAssert tc.peerIsSeed(utpPeer) and utpPeer.markedSeedAt == 0
tc.runPexUpdate(now + initDuration(milliseconds = 2 * PexIntervalMs))
let complete = receiver.announcement()
let seedFlags = uint8(pexOutgoing) or uint8(pexUtp) or uint8(pexSeedOnly)
doAssert complete.added.len == 0 and complete.added6 == @[(utpPeer.ip, utpPeer.port)]
doAssert complete.added6Flags == @[seedFlags or uint8(pexEncryption)]
utpPeer.extensions.decodeExtHandshake("d1:ei0ee")
tc.runPexUpdate(now + initDuration(milliseconds = 3 * PexIntervalMs))
doAssert receiver.announcement().added6Flags == @[seedFlags]
tc.releaseTransfers()
echo "PASS: PEX relays remote seed status and explicit encryption preference"
