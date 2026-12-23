## Fast startup is only a shortcut for the same, unchanged payload.
## All fixtures are local and under a unique temporary directory.
import std/[os, tempfiles]
import cps/bittorrent/[storage, metainfo, sha1]

proc fixture(): TorrentInfo =
  result = TorrentInfo(name: "demo", totalLength: 11, pieceLength: 4,
    files: @[FileEntry(path: "a", length: 3), FileEntry(path: "b", length: 5),
             FileEntry(path: "c", length: 3)])
  for data in ["abcd", "efgh", "ijk"]:
    for b in sha1(data): result.pieces.add(char(b))
  result.infoHash = sha1(result.pieces)

const Complete = @[true, true, true]
const FullBits = @[0xe0'u8]

template withFiles(body: untyped) =
  block:
    let root {.inject.} = createTempDir("cps-fast-resume-", "")
    defer: removeDir(root)
    let info {.inject.} = fixture()
    let cache {.inject.} = root / "resume"
    let record {.inject.} = cache / (info.infoHashHex & ".resume")
    let dir {.inject.} = root / "payload"
    createDir(dir)
    writeFile(dir / "a", "abc")
    writeFile(dir / "b", "defgh")
    writeFile(dir / "c", "ijk")
    let sm {.inject.} = newStorageManager(info, dir)
    body

proc seed(sm: StorageManager, cache: string) =
  doAssert sm.openAndVerify(cache) == Complete
  doAssert sm.resumeStats.hits == 0 and sm.resumeStats.bytesHashed == 11
  sm.closeWithResume(FullBits)
  doAssert sm.resumeStats.checkpointSaved

withFiles:
  sm.seed(cache)
  doAssert fileExists(record)
  doAssert sm.openAndVerify(cache) == Complete
  doAssert not fileExists(record) # no clean flag throughout an active session
  let warm = sm.resumeStats()
  doAssert warm.checkpointLoaded and warm.hits == 3 and warm.misses == 0
  doAssert warm.fallbackReason.len == 0
  doAssert warm.bytesSkipped == 11 and warm.bytesHashed == 0
  doAssert sm.verifyExistingFiles(info) == Complete
  let checked = sm.resumeStats()
  doAssert not checked.checkpointLoaded and checked.hits == 0
  doAssert checked.bytesSkipped == 0 and checked.bytesHashed == 11
  sm.closeFiles() # Interrupted shutdown does not republish the consumed record.
  doAssert not fileExists(record)
  sm.seed(cache)
  echo "PASS: unchanged startup skips every byte, explicit rechecks and unclean stops hash"

when defined(posix):
  withFiles:
    let payload = dir / (info.infoHashHex & ".resume")
    writeFile(payload, "keep")
    createSymlink(dir, cache)
    doAssert sm.openAndVerify(cache) == Complete
    sm.closeWithResume(FullBits)
    doAssert not sm.resumeStats.checkpointSaved
    doAssert readFile(payload) == "keep"
    doAssert sm.openAndVerify(cache / "nested") == Complete
    sm.closeWithResume(FullBits)
    doAssert not dirExists(dir / "nested")
    echo "PASS: a symlinked cache cannot consume or replace payload files"

withFiles:
  sm.seed(cache)
  let timestamp = getLastModificationTime(dir / "b")
  moveFile(dir / "b", dir / "old")
  writeFile(dir / "b", "deXgh")
  setLastModificationTime(dir / "b", timestamp)
  doAssert sm.openAndVerify(cache) == @[true, false, true]
  let mixed = sm.resumeStats()
  doAssert mixed.hits == 1 and mixed.bytesSkipped == 3
  doAssert mixed.misses == 2 and mixed.bytesHashed == 8
  sm.closeWithResume(@[0xa0'u8])
  doAssert sm.openAndVerify(cache) == @[true, false, true]
  doAssert sm.resumeStats.hits == 3 # includes the known bad, unchanged piece
  sm.writePiece(1, "efgh")
  sm.closeWithResume(FullBits)
  doAssert sm.openAndVerify(cache) == Complete and sm.resumeStats.hits == 3
  sm.closeWithResume(FullBits)
  removeFile(dir / "a")
  doAssert sm.openAndVerify(cache) == @[false, true, true]
  doAssert sm.resumeStats.hits == 2 and sm.resumeStats.bytesHashed == 4
  sm.closeFiles()
  echo "PASS: same-size replacements and missing files only invalidate intersecting pieces"

withFiles:
  sm.seed(cache)
  let path = dir / "b"
  let prior = getLastModificationTime(path)
  let f = open(path, fmReadWriteExisting)
  try:
    f.setFilePos(1)
    f.write('X')
  finally:
    f.close()
  setLastModificationTime(path, prior)
  doAssert sm.openAndVerify(cache) == @[true, false, true]
  let mixed = sm.resumeStats()
  doAssert mixed.fallbackReason.len == 0 and mixed.hits == 1
  doAssert mixed.misses == 2 and mixed.bytesHashed == 8
  sm.closeFiles()
  echo "PASS: a same-inode edit with restored mtime invalidates the affected pieces"

withFiles:
  sm.seed(cache)
  doAssert sm.openAndVerify(cache) == Complete
  # The close-time stat must not bless an external edit, even if a later
  # legitimate write to a different piece in this file changes mtime again.
  writeFile(dir / "b", "Xefgh")
  sm.writePiece(1, "efgh")
  sm.closeWithResume(FullBits)
  doAssert sm.openAndVerify(cache) == @[false, true, true]
  doAssert sm.resumeStats.bytesHashed == 8
  writeFile(dir / "c", "bad")
  sm.closeWithResume(@[0x60'u8])
  doAssert sm.openAndVerify(cache) == @[false, true, false]
  doAssert sm.resumeStats.bytesHashed == 3
  sm.closeFiles()
  echo "PASS: active edits before a write or clean close are never cached as verified"

withFiles:
  sm.seed(cache)
  proc changedDuringScan(sm: StorageManager, dir, cache: string): seq[bool] =
    var changed = false
    proc edit(): bool {.gcsafe.} =
      if not changed and sm.verificationProgress.checked == 1:
        changed = true
        writeFile(dir / "a", "xxx")
    result = sm.openAndVerify(cache, cancelled = edit)
    doAssert changed
  doAssert sm.changedDuringScan(dir, cache) == @[false, true, true]
  doAssert sm.resumeStats.hits == 0 and sm.resumeStats.bytesHashed == 11
  sm.closeWithResume(@[0x60'u8])
  proc interrupted(sm: StorageManager, cache: string) =
    proc cancel(): bool {.gcsafe.} = sm.verificationProgress.checked == 1
    doAssert sm.openAndVerify(cache, cancelled = cancel).len == 0
    sm.closeWithResume(FullBits)
  sm.interrupted(cache)
  doAssert not fileExists(record)
  doAssert sm.openAndVerify(cache) == @[false, true, true]
  doAssert not sm.resumeStats.checkpointLoaded
  sm.closeFiles()
  echo "PASS: unstable scans retry and cancellation never publishes partial state"

withFiles:
  sm.seed(cache)
  var damaged = readFile(record)
  damaged[^1] = char(ord(damaged[^1]) xor 1)
  writeFile(record, damaged)
  sm.seed(cache)
  writeFile(record, "partial")
  sm.seed(cache)
  var modified = info
  modified.pieces[0] = char(ord(modified.pieces[0]) xor 1)
  let other = newStorageManager(modified, dir)
  doAssert other.openAndVerify(cache) == @[false, true, true]
  doAssert not other.resumeStats.checkpointLoaded
  other.closeFiles()
  sm.seed(cache)
  let next = root / "other"
  moveDir(dir, next)
  let moved = newStorageManager(info, next)
  doAssert moved.openAndVerify(cache) == Complete
  doAssert not moved.resumeStats.checkpointLoaded
  moved.closeFiles()
  let unavailable = root / "unavailable"
  writeFile(unavailable, "keep")
  doAssert moved.openAndVerify(unavailable) == Complete
  moved.closeWithResume(FullBits)
  doAssert not moved.resumeStats.checkpointSaved
  doAssert readFile(unavailable) == "keep"
  echo "PASS: corrupt, truncated, wrong metadata, moved or unavailable cache falls back"

withFiles:
  removeFile(dir / "b")
  let mask = @[true, false, true]
  sm.openFiles(selected = mask)
  sm.writePiece(0, "abcd")
  sm.closeFiles()
  let part = dir / (".cps-parts-" & info.infoHashHex) / "0-1.part"
  doAssert readFile(part) == "d"
  doAssert sm.openAndVerify(cache, mask) == @[true, false, true]
  sm.closeWithResume(@[0xa0'u8])
  writeFile(part, "x")
  doAssert sm.openAndVerify(cache, mask) == @[false, false, true]
  doAssert sm.resumeStats.hits == 1 and sm.resumeStats.misses == 2
  sm.closeWithResume(@[0x20'u8])
  writeFile(part, "d")
  doAssert sm.openAndVerify(cache) == @[true, false, true]
  doAssert not fileExists(part) and readFile(dir / "b")[0] == 'd'
  sm.closeFiles()
  echo "PASS: skipped boundary fragments always rehash and promote only verified data"

withFiles:
  removeDir(dir)
  doAssert sm.openAndVerify(cache).len == 0
  sm.writePiece(0, "abcd")
  sm.writePiece(1, "efgh")
  sm.writePiece(2, "ijk")
  sm.closeWithResume(FullBits)
  doAssert sm.openAndVerify(cache) == Complete
  doAssert sm.resumeStats.hits == 3
  sm.closeFiles()
  doAssert sm.openAndVerify() == Complete
  doAssert sm.resumeStats.hits == 0 and sm.resumeStats.bytesHashed == 11
  sm.closeWithResume(FullBits)
  doAssert not fileExists(record)
  echo "PASS: fresh downloads checkpoint and default configuration remains disk-verified"

withFiles:
  removeDir(dir)
  doAssert sm.openAndVerify(cache).len == 0
  sm.writePiece(1, "efgh")
  sm.closeWithResume(@[0x40'u8])
  doAssert sm.resumeStats.checkpointSaved
  # A stop requested before this startup performs I/O must not consume
  # the previous clean marker.
  doAssert sm.openAndVerify(cache, cancelled = proc(): bool {.gcsafe.} = true).len == 0
  doAssert fileExists(record)
  doAssert sm.openAndVerify(cache) == @[false, true, false]
  doAssert sm.resumeStats.hits == 3 and sm.resumeStats.bytesHashed == 0
  doAssert sm.verifyExistingFiles(info) == @[false, true, false]
  doAssert sm.resumeStats.bytesHashed == 11
  sm.closeFiles()
  echo "PASS: first partial resume skips fresh holes and preserves the written piece"

withFiles:
  sm.seed(cache)
  removeDir(dir)
  createDir(dir)
  doAssert sm.openAndVerify(cache) == @[false, false, false]
  doAssert sm.resumeStats.checkpointLoaded
  doAssert sm.resumeStats.hits == 0 and sm.resumeStats.bytesHashed == 0
  sm.closeFiles()
  # Ordinary preexisting data can look sparse and still contain valid bytes.
  writeFile(dir / "a", "abc")
  writeFile(dir / "b", "defgh")
  writeFile(dir / "c", "")
  doAssert sm.openAndVerify(cache) == @[true, true, false]
  doAssert sm.resumeStats.bytesHashed == 8 and getFileSize(dir / "c") == 0
  sm.closeFiles()
  echo "PASS: existing empty directory skips fresh holes but preserves existing short files"

withFiles:
  removeDir(dir)
  createDir(dir)
  proc populateDuringScan(sm: StorageManager, dir, cache: string): seq[bool] =
    var changed = false
    proc edit(): bool {.gcsafe.} =
      if not changed and sm.verificationProgress.checked == 1:
        changed = true
        writeFile(dir / "a", "abc")
        writeFile(dir / "b", "defgh")
    result = sm.openAndVerify(cache, cancelled = edit)
    doAssert changed
  doAssert sm.populateDuringScan(dir, cache) == @[true, true, false]
  doAssert sm.resumeStats.hits == 0 and sm.resumeStats.bytesHashed == 11
  sm.closeFiles()
  echo "PASS: an external write during a fresh sparse scan forces a full verification"

withFiles:
  removeDir(dir)
  var withZero = info
  for i, b in sha1(newString(4)): withZero.pieces[i] = char(b)
  let zero = newStorageManager(withZero, dir)
  doAssert zero.openAndVerify(cache).len == 0
  zero.writePiece(1, "efgh")
  zero.closeWithResume(@[0x40'u8])
  doAssert zero.openAndVerify(cache) == @[true, true, false]
  doAssert zero.resumeStats.hits == 2 and zero.resumeStats.bytesHashed == 4
  zero.closeFiles()
  echo "PASS: a valid zero-filled piece spanning fresh files still verifies from disk"

when defined(posix):
  withFiles:
    let path = dir / "b"
    let original = dir / "original"
    moveFile(path, original)
    createSymlink(original, path)
    doAssert sm.openAndVerify(cache) == Complete
    sm.writePiece(1, "efgh")
    let replacement = dir / "other"
    writeFile(replacement, "other")
    removeFile(path)
    createSymlink(replacement, path)
    var failed = false
    try: sm.writePiece(1, "XXXX")
    except StorageError: failed = true
    doAssert failed and readFile(original) == "defgh" and readFile(replacement) == "other"
    sm.closeFiles()
    echo "PASS: retargeting a symlink during a download rejects the stale write"
