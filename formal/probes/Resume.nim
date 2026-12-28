## Run only the disk and piece-map portions of a client session. No start(),
## sockets, workers, timers, shared state or user download paths.
include cps/bittorrent/client
import cps/bittorrent/sha1 as fixtureHash
import std/tempfiles

proc decodeBytes(s: string): string =
  if s != "~": result = s.replace('_', '\0')

proc showBytes(s: string): string =
  if s.len == 0: "~" else: s.replace('\0', '_')

proc fixture(layout: string): tuple[info: TorrentInfo, bytes: string] =
  let fields = layout.split(':', 1)
  result.info = TorrentInfo(name: "payload", pieceLength: parseInt(fields[0]))
  let files = fields[1].split('+')
  for i, file in files:
    let data = decodeBytes(file)
    result.bytes.add(data)
    result.info.files.add(FileEntry(path: $i, length: data.len))
  result.info.totalLength = result.bytes.len
  for i in countup(0, result.bytes.high, result.info.pieceLength):
    let piece = result.bytes[i ..< min(i + result.info.pieceLength, result.bytes.len)]
    for b in fixtureHash.sha1(piece): result.info.pieces.add(char(b))
  result.info.infoHash = fixtureHash.sha1(result.info.pieces)

proc edit(dir, change: string) =
  let fields = change.split('=', 1)
  let atomic = fields[0].startsWith("!")
  let index = parseInt(if atomic: fields[0][1 .. ^1] else: fields[0])
  let path = dir / $index
  if fields[1] == "-":
    removeFile(path)
  elif atomic:
    writeFile(dir / "replacement", decodeBytes(fields[1]))
    moveFile(dir / "replacement", path)
  else:
    writeFile(path, decodeBytes(fields[1]))

proc scan(tc: TorrentClient, step: string): seq[bool] =
  let fields = step.split('@', 1)
  let op = fields[0]
  let sm = tc.storageMgr
  let hook = if fields.len == 2: fields[1].split(':', 1) else: @[]
  var fired = false
  proc betweenPieces(): bool {.gcsafe.} =
    if fired or hook.len == 0 or sm.verificationProgress.checked != parseInt(hook[0]):
      return false
    fired = true
    if hook[1] == "cancel": return true
    for change in hook[1].split(','): edit(sm.baseDir, change)
  try:
    if op == "check":
      result = sm.verifyExistingFiles(sm.info, betweenPieces)
    else:
      result = sm.openAndVerify(tc.config.resumeDir, cancelled = betweenPieces)
  except StorageError:
    # Refusing to publish an unstable result is legal. Never swallow unrelated
    # errors or an error that happened before the scheduled edit.
    if not fired or hook[1] == "cancel": raise
    return @[]
  if hook.len != 0 and not fired:
    raise newException(ValueError, "scan did not reach requested position")

proc observe(tc: TorrentClient, unstable: bool): string =
  if unstable:
    let complete = tc != nil and tc.pieceMgr.isComplete
    result = "complete=" & $complete
    if complete:
      let sm = tc.storageMgr
      var reads: seq[string]
      for i in 0 ..< tc.pieceMgr.totalPieces:
        try:
          reads.add(showBytes(sm.readBlock(i, 0, sm.info.pieceSize(i))))
        except StorageError:
          reads.add("unreadable")
      result.add(",read=" & reads.join("+"))
    return
  let pm = tc.pieceMgr
  let sm = tc.storageMgr
  var bits = ""
  let field = pm.generateBitfield()
  for i in 0 ..< pm.totalPieces: bits.add(if field.hasPiece(i): '1' else: '0')
  var files: seq[string]
  for file in sm.info.files:
    let path = sm.baseDir / file.path
    files.add(if fileExists(path): showBytes(readFile(path)) else: "-")
  "bits=" & bits & ",left=" & $pm.bytesRemaining & ",complete=" & $pm.isComplete &
    ",disk=" & files.join("+")

proc replay(line: string): string =
  let steps = line.splitWhitespace()
  let (info, bytes) = fixture(steps[0])
  let root = createTempDir("swarm-resume-", "")
  defer: removeDir(root)
  let dir = root / info.name
  let cache = root / "resume"
  createDir(dir)
  var tc: TorrentClient
  defer:
    if tc != nil:
      tc.stop()
      tc.releaseTransfers()
  for k in 1 .. steps.high:
    let step = steps[k]
    let op = step.split('@', 1)[0]
    case op
    of "start", "cold", "check":
      if op != "check":
        let cfg = ClientConfig(downloadDir: root, resumeDir: (if op == "cold": "" else: cache))
        tc = newTorrentClient(TorrentMetainfo(info: info), cfg)
        tc.prepareStorage(info)
      let unstable = '@' in step and not step.endsWith(":cancel")
      let verified = tc.scan(step)
      if verified.len == 0:
        tc.stop()
        tc.releaseTransfers()
        tc = nil
        if k == steps.high:
          return (if unstable: observe(nil, true) else: "aborted")
      else:
        if op == "check":
          tc.applyRecheck(verified)
        else:
          tc.restoreVerifiedPieces(verified)
          tc.state = if tc.pieceMgr.isComplete: csSeeding else: csDownloading
        if k == steps.high: return tc.observe(unstable)
    of "stop", "drop":
      if tc == nil: continue # an aborted scan is already closed
      tc.stop()
      if op == "stop": tc.storageMgr.closeWithResume(tc.pieceMgr.generateBitfield())
      tc.releaseTransfers()
      tc = nil
    of "forget":
      removeFile(cache / (info.infoHashHex & ".resume"))
    of "damage":
      writeFile(cache / (info.infoHashHex & ".resume"), "incomplete checkpoint")
    else:
      if step.startsWith("piece"):
        let i = parseInt(step["piece".len .. ^1])
        let first = i * info.pieceLength
        let data = bytes[first ..< first + info.pieceSize(i)]
        if not tc.pieceMgr.receiveWholePiece(i, data):
          raise newException(ValueError, "piece already present")
        if not info.pieceCheck(i).checkPiece(data):
          raise newException(ValueError, "inconsistent fixture")
        tc.storageMgr.writePiece(i, data)
        tc.pieceMgr.applyVerification(i, true)
        if k == steps.high: return tc.observe(false)
      else:
        edit(dir, step)
  raise newException(ValueError, "trace must end at an observation")

for trace in stdin.lines:
  echo replay(trace)
