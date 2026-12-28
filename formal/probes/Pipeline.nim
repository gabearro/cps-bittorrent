## Synthetic peer, real extension negotiation and public window operations.
include cps/bittorrent/client
import std/importutils

const Width = 2 * BlockSize

proc runWindow(operation: CpsVoidFuture) =
  runCps(operation)
  operation.read()

proc negotiate(p: PeerConn, limit: int) =
  p.extensions.decodeExtHandshake(encodeExtHandshake(newExtensionRegistry(), reqq = limit))

proc exercise(trace: string): string =
  privateAccess(PeerConn)
  let info = TorrentInfo(name: "movie", pieceLength: Width, totalLength: 3 * Width,
    files: @[FileEntry(path: "movie", length: 3 * Width)], pieces: newString(60))
  var cfg = defaultConfig()
  cfg.enableRacing = false
  cfg.partialBytes = Width
  let tc = newTorrentClient(TorrentMetainfo(info: info), cfg)
  tc.state = csDownloading
  let p = newPeerConn("127.0.0.1", 6341, info.infoHash, tc.peerId, tc.peerEvents)
  p.state = psActive
  p.amInterested = true
  p.peerChoking = false
  p.peerSupportsExtensions = true
  p.peerSupportsFastExt = true
  p.peerBitfield = @[0xe0'u8]
  tc.setPeer(p.cachedAddr, p)
  tc.updateAvailability(p.peerBitfield, true)
  var initial, cancelled, requests: int
  for token in trace.splitWhitespace:
    case token
    of "ready": discard
    of "missing": p.peerBitfield.clearPiece(2)
    of "choke": p.peerChoking = true
    of "draining": p.slotDraining = true
    of "retry": p.requestRetryAt = epochTime() + 10
    of "disk-full":
      tc.disk = newDiskQueue(Width, 1)
      tc.disk.maxPiece = Width
      tc.disk.jobs.add(DiskPiece())
      tc.disk.stats.queueBytes = Width
    of "reader-wait": p.readWaitAt = epochTime()
    of "slow":
      p.startDeliveryWindow(100)
      p.recordDelivery(103)
      p.recordDelivery(106)
    of "seek-streaming": runWindow tc.setStreamingWindow(0, 2 * Width, Width)
    of "seek-playback": runWindow tc.setPlaybackWindow(0, 2 * Width, Width)
    else:
      if token.startsWith("fill-"):
        p.negotiate(parseInt(token[5..^1]))
        runWindow tc.setStreamingWindow(0, 0, 2 * Width)
        while not p.commands.isEmpty:
          if p.commands.tryRecv().unsafeGet.id == msgRequest: inc initial
      elif token.startsWith("reqq-"):
        p.negotiate(parseInt(token[5..^1]))
      else: raise newException(ValueError, token)
  while not p.commands.isEmpty:
    let msg = p.commands.tryRecv().unsafeGet
    if msg.id == msgCancel: inc cancelled
    if msg.id == msgRequest: inc requests
  var first = -1
  for pi in 0..2:
    if tc.pieceDeadline(pi) > 0:
      first = pi
      break
  result = "initial=" & $initial & " cancel=" & $cancelled & " request=" & $requests &
    " pending=" & $p.pendingRequests & " new=" & $tc.pieceRequests(2).requestCount &
    " deadline=" & $first
  if tc.disk != nil: tc.disk.jobs.setLen(0)
  tc.releaseTransfers()

discard getEventLoop()
for trace in stdin.lines:
  echo exercise(trace)
