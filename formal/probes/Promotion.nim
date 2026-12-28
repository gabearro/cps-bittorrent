## Direct storage calls for selective revalidation, with no background tasks.
import std/[importutils, os, strutils, tempfiles]
import cps/bittorrent/[storage, metainfo, sha1]

privateAccess(StorageManager)

proc mask(input: string): seq[bool] =
  for c in input: result.add(c == '1')

proc edit(sm: StorageManager, changes: string) =
  let dir = sm.baseDir
  if changes == "-": return
  for change in changes.split(','):
    let fields = change.split('=', 1)
    let atomic = fields[0].startsWith('!')
    let location = if atomic: fields[0][1 .. ^1] else: fields[0]
    var path: string
    if location.startsWith('p'):
      let pair = location[1 .. ^1].split('.')
      path = sm.partsDir / ($parseInt(pair[0]) & "-" & $parseInt(pair[1]) & ".part")
      if not fileExists(path): raise newException(ValueError, "missing test fragment")
    else:
      path = dir / $parseInt(location)
    if fields[1] == "-": removeFile(path)
    elif atomic:
      writeFile(dir / "new", fields[1])
      moveFile(dir / "new", path)
    else:
      writeFile(path, fields[1])

proc replay(trace: string): string =
  let fields = trace.splitWhitespace()
  let pieces = fields[0].split(':', 1)
  let width = parseInt(pieces[0])
  let files = pieces[1].split('+')
  let fragment = fields[1] == "parts"
  let selection = fields[2].split('>')
  let old = mask(selection[0])
  let wanted = mask(selection[1])
  let dir = createTempDir("swarm-promotion-", "")
  defer: removeDir(dir)
  var info = TorrentInfo(name: "demo", pieceLength: width, multiFile: true)
  var payload = ""
  for i, contents in files:
    info.files.add(FileEntry(path: $i, length: contents.len))
    payload.add(contents)
    if not fragment: writeFile(dir / $i, contents)
  info.totalLength = payload.len
  var chunks: seq[string]
  for pos in countup(0, payload.high, width):
    let bytes = payload[pos ..< min(payload.len, pos + width)]
    chunks.add(bytes)
    for b in sha1(bytes): info.pieces.add(char(b))
  info.infoHash = sha1(info.pieces)
  let sm = newStorageManager(info, dir)
  defer: sm.closeFiles()
  var trusted: seq[bool]
  if fragment:
    sm.openFiles(selected = old)
    for pi, chunk in chunks: sm.writePiece(pi, chunk)
    trusted = sm.verifyExistingFiles(info)
  else:
    trusted = sm.openAndVerify()
    discard sm.updateSelection(old, @[])
  if trusted.len != chunks.len or false in trusted:
    raise newException(ValueError, "fixture did not establish the old verification")
  edit(sm, fields[3])
  let during = fields.len > 4
  let target = if during: parseInt(fields[4][1 .. ^1]) * width else: 0
  let before = sm.selectionRevision
  let initial = sm.hashedBytes
  var fired = false
  proc betweenPieces(): bool {.gcsafe.} =
    # Instrument the first completed hash, independent of how often the
    # storage worker checks cancellation while collecting metadata.
    if during and not fired and sm.hashedBytes - initial >= target:
      fired = true
      edit(sm, fields[5])
  var lost: seq[int]
  try:
    lost = sm.updateSelection(wanted, trusted, betweenPieces)
  except StorageError:
    if not fired or sm.selectionRevision != before: raise
  if during:
    if not fired: raise newException(ValueError, "missed scheduled edit")
    let keptAll = sm.selectionRevision != before and lost.len == 0
    result = "kept-all=" & $keptAll
    if keptAll:
      var reads: seq[string]
      for i in 0 ..< chunks.len:
        try: reads.add(sm.readPiece(i, info.pieceSize(i)))
        except StorageError: reads.add("unreadable")
      result.add(",read=" & reads.join("+"))
    return
  if sm.selectionRevision == before: return "refused"
  "lost=" & (if lost.len == 0: "-" else: lost.join(","))

for trace in stdin.lines: echo replay(trace)
