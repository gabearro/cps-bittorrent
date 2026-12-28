## Two established peers on one public two-piece fixture. No sockets or disk.
include cps/bittorrent/client

proc member(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.peerSupportsExtensions = true
  result.peerSupportsFastExt = true
  result.encryptionMode = tc.config.encryptionMode
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc deliver(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = p.cachedAddr
  evt.connGeneration = p.connGeneration
  runCps(lock(tc.mtx))
  try:
    let task = tc.handlePeerEvent(move(evt))
    runCps(task)
    task.read()
  finally:
    unlock(tc.mtx)

proc capture(receiver: PeerConn): string =
  var tokens: seq[string]
  while not receiver.commands.isEmpty:
    let frame = receiver.commands.tryRecv().unsafeGet()
    doAssert frame.id == msgExtended and frame.extId == 7
    let msg = decodePexMessage(frame.extPayload)
    template changes(family: string, added, flags, dropped: untyped) =
      for i, peer in added:
        tokens.add(family & ":" & $peer.port & "+" & (if i < flags.len: $flags[i] else: "?"))
      for peer in dropped: tokens.add(family & ":" & $peer.port & "-")
    changes("4", msg.added, msg.addedFlags, msg.dropped)
    changes("6", msg.added6, msg.added6Flags, msg.dropped6)
  if tokens.len == 0: "none" else: tokens.join(",")

proc observe(trace: string): string =
  let words = trace.splitWhitespace()
  var cfg = defaultConfig()
  cfg.enablePex = true
  cfg.enableDht = false
  cfg.enableLsd = false
  cfg.enableDiskPipeline = false
  cfg.listenPort = 0
  cfg.encryptionMode = if words[1] == "plain": emPreferPlaintext else: emPreferEncrypted
  let info = TorrentInfo(name: "exchange", pieceLength: BlockSize, totalLength: 2 * BlockSize,
    files: @[FileEntry(path: "exchange", length: 2 * BlockSize)], pieces: repeat('x', 40))
  let tc = newTorrentClient(TorrentMetainfo(info: info), cfg)
  defer: tc.releaseTransfers()
  tc.state = if words[0] == "seed": csSeeding else: csDownloading
  if tc.state == csSeeding:
    for pi in 0 ..< tc.pieceMgr.totalPieces: tc.pieceMgr.restoreVerifiedPiece(pi)
  let receiver = tc.member("192.0.2.2", 6100)
  receiver.extensions.decodeExtHandshake("d1:md6:ut_pexi7eee")
  let ip = if words[2][^1] == '6': "2001:db8::1" else: "192.0.2.1"
  let temporaryPort = words[3] == "in" and words[2].startsWith("tcp")
  let target = tc.member(ip, if temporaryPort: 51000 else: 6881)
  target.transport = if words[2].startsWith("utp"): ptUtp else: ptTcp
  target.inbound = words[3] == "in"
  let origin = getMonoTime()
  var frames: seq[string]
  for token in words[4 .. ^1]:
    case token
    of "e0", "e1", "unlisten", "listen":
      var fields = bDict()
      fields["m"] = bDict()
      fields["p"] = bInt(if token == "unlisten": 0 else: 6881)
      if token in ["e0", "e1"]: fields["e"] = bInt(if token == "e1": 1 else: 0)
      target.extensions.decodeExtHandshake(encode(fields))
      tc.deliver(target, PeerEvent(kind: pekExtHandshake, extRegistry: target.extensions))
    of "full", "partial":
      let bits = if token == "full": 0xc0'u8 else: 0x80'u8
      tc.deliver(target, PeerEvent(kind: pekBitfield, bitfield: @[bits]))
    of "all": tc.deliver(target, PeerEvent(kind: pekHaveAll))
    of "finish": tc.deliver(target, PeerEvent(kind: pekHave, haveIndex: 1))
    of "upload", "resume":
      tc.deliver(target, PeerEvent(kind: pekExtMessage, extName: ExtUploadOnly,
        extPayload: if token == "upload": "\1" else: "\0"))
    of "leave": tc.releasePeerSlot(target.cachedAddr)
    else:
      doAssert token[0] == '@'
      tc.runPexUpdate(origin + initDuration(seconds = parseInt(token[1 .. ^1])))
      frames.add(capture(receiver))
  frames.join(" ")

discard getEventLoop()
for line in stdin.lines:
  echo observe(line)
