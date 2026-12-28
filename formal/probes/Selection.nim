## Run the client and storage paths in isolation. No client.start, socket or worker.
include cps/bittorrent/client
import cps/bittorrent/sha1 as selectionHash
import std/[tempfiles, options]

const UnitBytes = 4096

proc priority(c: char): string =
  case c
  of 'n': "normal"
  of 'x': "skip"
  of 'h': "high"
  of 's': "sequential"
  else: raise newException(ValueError, "unknown file priority")

proc priorities(s: string): seq[string] =
  for c in s: result.add(priority(c))

proc finish(f: CpsVoidFuture) =
  runCps(f)
  f.read()

proc deliver(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = p.cachedAddr
  evt.connGeneration = p.connGeneration
  finish(lock(tc.mtx))
  try: finish(tc.handlePeerEvent(evt))
  finally: unlock(tc.mtx)

proc progressTick(tc: TorrentClient) =
  if tc.havesPending and tc.mtx.tryLock():
    try: tc.flushAnnouncements()
    finally: unlock(tc.mtx)

proc observeSelection(trace: string): string =
  let words = trace.splitWhitespace()
  let root = createTempDir("swell-selection-", "")
  defer: removeDir(root)
  var info = TorrentInfo(name: "synthetic", multiFile: true, pieceLength: 4 * UnitBytes)
  let sizes = words[1].split(',')
  for i, size in sizes:
    let length = parseInt(size) * UnitBytes
    info.files.add(FileEntry(path: "item" & $i, length: length))
    info.totalLength += length
  var chunks: seq[string]
  while chunks.len * info.pieceLength < info.totalLength:
    let length = min(info.pieceLength, info.totalLength.int - chunks.len * info.pieceLength)
    let bytes = repeat(chr(65 + chunks.len), length)
    for b in selectionHash.sha1(bytes): info.pieces.add(char(b))
    chunks.add(bytes)
  let tc = newTorrentClient(TorrentMetainfo(info: info),
    ClientConfig(downloadDir: root, maxPeers: 4, maxRacersPerBlock: 1,
                 disableIncomingPeers: true, enableUtp: words[0] == "utp"))
  defer:
    tc.stop()
    tc.releaseTransfers()
  tc.configureFiles(priorities(words[2]))
  tc.state = csStarting
  tc.restoreVerifiedPieces(runCps(tc.scanStorage(initialize = true)))
  tc.state = csDownloading

  # One unchoked source, room for all missing pieces, no competition for slots.
  let p = newPeerConn("127.0.0.1", 5001, info.infoHash, tc.peerId,
                      tc.peerEvents, tc.localExtensions)
  p.state = psActive
  p.transport = if words[0] == "utp": ptUtp else: ptTcp
  p.peerSupportsExtensions = true
  p.peerSupportsFastExt = true
  var remote = newExtensionRegistry()
  let withdraw = remote.registerExtension(ExtLtDontHave)
  p.extensions.decodeExtHandshake(encodeExtHandshake(remote, reqq = 16))
  tc.setPeer(p.cachedAddr, p)
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))

  for j in 3 ..< words.len:
    let op = words[j]
    if op == "tick":
      tc.progressTick()
    elif op == "check":
      finish(tc.recheckAllPieces())
    elif op.startsWith("all="):
      finish(tc.setFilePriorities(priorities(op[4..^1])))
    elif op.startsWith("f"):
      finish(tc.setFilePriority(parseInt(op[1..^2]), priority(op[^1])))
    elif op.startsWith("loss"):
      let i = parseInt(op[4..^1])
      let path = root / info.name / info.files[i].path
      doAssert fileExists(path)
      removeFile(path)
    elif op.startsWith("withdraw"):
      tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
                              extPayload: encodeLtDonthave(parseInt(op[8..^1]))))
    elif op.startsWith("get") or op.startsWith("bad"):
      let i = parseInt(op[3..^1])
      if (i, 0) notin p.activeRequests: return "no-request-" & $i
      let data = if op.startsWith("get"): chunks[i] else: repeat('?', chunks[i].len)
      tc.deliver(p, PeerEvent(kind: pekBlock, blockIndex: i.uint32, blockData: data))
    else:
      raise newException(ValueError, "unknown event " & op)

  # Observe what the remote has actually been told after the progress tick.
  tc.progressTick()
  var advertised = newBitfield(chunks.len)
  while true:
    let item = p.commands.tryRecv()
    if item.isNone: break
    let cmd = item.get()
    if cmd.id == msgHave:
      setPiece(advertised, cmd.pieceIndex.int)
    elif cmd.id == msgExtended and cmd.extId == withdraw:
      clearPiece(advertised, decodeLtDonthave(cmd.extPayload))

  let payload = chunks.join()
  var files: string
  var start = 0
  for file in info.files:
    let path = root / info.name / file.path
    let past = start + file.length.int
    files.add(if past == start: '-'
              elif fileExists(path) and readFile(path) == payload[start ..< past]: '1'
              else: '0')
    start = past
  let verified = tc.pieceMgr.generateBitfield()
  var rank, local, wire, asks: string
  for i in 0 ..< chunks.len:
    rank.add(if not tc.selectedPiecesMask[i]: 'x'
             elif i < tc.sequentialPiecesMask.len and tc.sequentialPiecesMask[i]: 's'
             elif tc.highPriorityPiecesMask[i]: 'h' else: 'n')
    local.add(if hasPiece(verified, i): '1' else: '0')
    wire.add(if hasPiece(advertised, i): '1' else: '0')
    asks.add(if (i, 0) in p.activeRequests: '1' else: '0')
  result = "rank=" & rank & " wanted=" & $tc.wantedBytes & " need=" & $tc.wantedBytesRemaining &
    " done=" & $ord(tc.wantedComplete) & " left=" & $tc.pieceMgr.bytesRemaining &
    " seed=" & $ord(tc.state == csSeeding) & " asks=" & asks & " interested=" &
    $ord(p.amInterested) & " files=" & files & " local=" & local & " peer=" & wire

discard getEventLoop()
for line in stdin.lines:
  echo observeSelection(line)
