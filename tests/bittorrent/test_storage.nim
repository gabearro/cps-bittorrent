## Tests for BitTorrent disk storage.

include cps/bittorrent/storage
import cps/bittorrent/sha1

proc makeTorrentInfo(totalLength: int64, pieceLength: int,
                     files: seq[FileEntry]): TorrentInfo =
  result.pieceLength = pieceLength
  result.totalLength = totalLength
  result.name = "test_torrent"
  result.files = files
  let numPieces = (totalLength.int + pieceLength - 1) div pieceLength
  var piecesStr = ""
  for i in 0 ..< numPieces:
    let start = i * pieceLength
    let size = min(pieceLength, totalLength.int - start)
    var pieceData = newString(size)
    for j in 0 ..< size:
      pieceData[j] = char((start + j) mod 256)
    let hash = sha1(pieceData)
    for b in hash:
      piecesStr.add(char(b))
  result.pieces = piecesStr

let testDir = getTempDir() / "bt_storage_test_" & $getCurrentProcessId()

block conflictingPaths:
  let dir = testDir / "conflicting"
  for last in ["folder/file", "folder", "folder/file/child"]:
    let info = makeTorrentInfo(3, 3, @[FileEntry(path: "folder/file", length: 1),
      FileEntry(path: "other", length: 1), FileEntry(path: last, length: 1)])
    let sm = newStorageManager(info, dir)
    var failed = false
    try: sm.openFiles(selected = @[true, true, false])
    except StorageError: failed = true
    doAssert failed and not dirExists(dir)
  echo "PASS: conflicting paths fail before storage creates a file, even for skipped files"

block caseVariants:
  for alias in ["Images/Ä.png", "IMAGES/ä.PNG/preview"]:
    let files = @[FileEntry(path: "images/ä.png", length: 1), FileEntry(path: alias, length: 1)]
    validatePayloadPaths(files)
    var rejected = false
    try: validatePayloadPaths(files, ignoreCase = true)
    except MetainfoError: rejected = true
    doAssert rejected
    when defined(macosx):
      if volumeCapabilitiesAt(getTempDir()).explicitlyUnsupported(CaseSensitive):
        let dir = testDir / "case-conflict"
        let sm = newStorageManager(makeTorrentInfo(2, 1, files), dir)
        rejected = false
        try: sm.openFiles(selected = @[true, false])
        except StorageError: rejected = true
        doAssert rejected and not dirExists(dir)
  echo "PASS: case variants remain valid on case-sensitive storage only"

when defined(macosx):
  block filenameEquivalence:
    for pair in [("café", "cafe\u0301"), ("Å", "A\u030a"), ("σ", "ς"),
                 ("Straße", "STRASSE"), ("ﬀ", "ff")]:
      doAssert payloadPathKey(pair[0], true) == payloadPathKey(pair[1], true)
    doAssert payloadPathKey("Ａ", true) != payloadPathKey("A", true)
    doAssert payloadPathKey("café", false) != payloadPathKey("CAFÉ", false)
    doAssert payloadPathKey("X\xff", true) == "x\xff"
    for alias in ["cafe\u0301.bin", "cafe\u0301.bin/sub"]:
      let files = @[FileEntry(path: "café.bin", length: 1), FileEntry(path: alias, length: 1)]
      validatePayloadPaths(files)  # Keep both raw names on the wire.
      let dir = testDir / "normalize-conflict"
      let sm = newStorageManager(makeTorrentInfo(2, 1, files), dir)
      var rejected = false
      try: sm.openFiles(selected = @[true, false])
      except StorageError: rejected = true
      doAssert rejected and not dirExists(dir)
    echo "PASS: disk preflight rejects canonically equivalent names without changing metainfo"

when defined(macosx) or defined(linux):
  block physicalAllocation:
    let dir = testDir / "allocation"
    let info = makeTorrentInfo(10, 5, @[FileEntry(path: "a", length: 5),
                                       FileEntry(path: "b", length: 5)])
    let sm = newStorageManager(info, dir)
    doAssert sm.allocatedWantedBytes() == 0
    doAssert not dirExists(dir)
    createDir(dir)
    writeFile(dir / "a", "train")
    writeFile(dir / "b", "track")
    sm.openFiles(selected = @[true, false])
    doAssert sm.allocatedWantedBytes() == 5
    let firstVersion = sm.selectionRevision
    discard sm.updateSelection(@[false, true], @[])
    doAssert sm.allocatedWantedBytes() == 5 and sm.selectionRevision != firstVersion
    discard sm.updateSelection(@[], @[false, false])
    doAssert sm.allocatedWantedBytes() == 10
    removeFile(dir / "a")
    doAssert sm.allocatedWantedBytes() == 5
    sm.closeFiles()
    echo "PASS: allocated bytes exclude skipped files, missing files and block rounding"

# Single file write/read
block testSingleFileWriteRead:
  let dir = testDir / "single"
  let files = @[FileEntry(path: "test.bin", length: 65536)]
  let info = makeTorrentInfo(65536, 32768, files)

  let sm = newStorageManager(info, dir)
  sm.openFiles()

  # Write first piece
  var piece0 = newString(32768)
  for i in 0 ..< 32768:
    piece0[i] = char(i mod 256)
  sm.writePiece(0, piece0)
  for wrong in ["", newString(32767), newString(32769)]:
    var rejected = false
    try: sm.writePiece(0, wrong)
    except StorageError: rejected = true
    doAssert rejected
  doAssert sm.readPiece(0, piece0.len) == piece0
  var rejected = false
  try: discard sm.readBlock(0, 32767, 2)
  except StorageError: rejected = true
  doAssert rejected

  # Write second piece
  var piece1 = newString(32768)
  for i in 0 ..< 32768:
    piece1[i] = char((32768 + i) mod 256)
  sm.writePiece(1, piece1)

  # Read back and verify
  let read0 = sm.readPiece(0, 32768)
  assert read0 == piece0
  let read1 = sm.readPiece(1, 32768)
  assert read1 == piece1

  # Read a block
  let block0 = sm.readBlock(0, 16384, 16384)
  assert block0 == piece0[16384 ..< 32768]

  sm.closeFiles()
  echo "PASS: single file write/read"

# Multi-file torrent (piece spans files)
block testMultiFileWriteRead:
  let dir = testDir / "multi"
  let files = @[
    FileEntry(path: "file1.bin", length: 20000),
    FileEntry(path: "subdir/file2.bin", length: 30000)
  ]
  let info = makeTorrentInfo(50000, 32768, files)

  let sm = newStorageManager(info, dir)
  sm.openFiles()

  # First piece: 32768 bytes spanning file1 (20000) + file2 (12768)
  var piece0 = newString(32768)
  for i in 0 ..< 32768:
    piece0[i] = char(i mod 256)
  sm.writePiece(0, piece0)

  # Second piece: remaining 17232 bytes of file2
  var piece1 = newString(50000 - 32768)
  for i in 0 ..< piece1.len:
    piece1[i] = char((32768 + i) mod 256)
  sm.writePiece(1, piece1)

  # Read back first piece
  let read0 = sm.readPiece(0, 32768)
  assert read0 == piece0

  # Read back second piece
  let read1 = sm.readPiece(1, piece1.len)
  assert read1 == piece1

  sm.closeFiles()

  # Verify the actual files on disk
  assert fileExists(dir / "file1.bin")
  assert fileExists(dir / "subdir" / "file2.bin")
  assert getFileSize(dir / "file1.bin") == 20000
  assert getFileSize(dir / "subdir" / "file2.bin") == 30000

  echo "PASS: multi-file write/read"

# Verify existing files
block testVerifyExisting:
  let dir = testDir / "verify"
  let files = @[FileEntry(path: "data.bin", length: 65536)]
  let info = makeTorrentInfo(65536, 32768, files)

  let sm = newStorageManager(info, dir)
  sm.openFiles()

  # Write correct data for piece 0
  var piece0 = newString(32768)
  for i in 0 ..< 32768:
    piece0[i] = char(i mod 256)
  sm.writePiece(0, piece0)

  # Write WRONG data for piece 1
  var piece1 = newString(32768)
  for i in 0 ..< 32768:
    piece1[i] = char(0xFF)  # All 0xFF instead of correct data
  sm.writePiece(1, piece1)

  # A scan reports work done even before the verified map is committed.
  # A cancelled scan must stop publishing its last position.
  doAssert sm.verificationProgress == (0, 0)
  proc cancelSecond(storage: StorageManager): seq[bool] =
    var steps = 0
    proc cancelled(): bool {.gcsafe.} =
      doAssert storage.verificationProgress == (steps, 2)
      inc steps
      steps == 2
    result = storage.verifyExistingFiles(storage.info, cancelled)
    doAssert steps == 2
  doAssert cancelSecond(sm).len == 0
  doAssert sm.verificationProgress == (0, 0)
  let verified = sm.verifyExistingFiles(info)
  doAssert sm.verificationProgress == (0, 0)
  assert verified.len == 2
  assert verified[0] == true, "piece 0 should verify"
  assert verified[1] == false, "piece 1 should fail verification"

  sm.closeFiles()
  echo "PASS: verify existing files"

block testShortScan:
  for length in [0, 3]:
    let dir = testDir / ("tiny-" & $length)
    let info = makeTorrentInfo(length, 16 * 1024 * 1024,
      @[FileEntry(path: "small", length: length)])
    let sm = newStorageManager(info, dir)
    sm.openFiles()
    if length > 0: sm.writePiece(0, "\0\1\2")
    let verified = sm.verifyExistingFiles(info)
    doAssert verified.len == info.pieceCount
    doAssert length == 0 or verified[0]
    doAssert sm.verificationProgress == (0, 0)
    sm.closeFiles()
  echo "PASS: disk checks of empty files and short single-piece payloads"

# Zero-length file should not crash storage init
block testZeroLengthFile:
  let dir = testDir / "zero"
  let files = @[
    FileEntry(path: "empty.txt", length: 0),
    FileEntry(path: "data.bin", length: 32768)
  ]
  let info = makeTorrentInfo(32768, 32768, files)

  let sm = newStorageManager(info, dir)
  var initOk = true
  try:
    sm.openFiles()
  except CatchableError as e:
    initOk = false
  except Exception as e:
    initOk = false
  assert initOk, "openFiles should not crash on zero-length files"

  # The zero-length file should exist
  assert fileExists(dir / "empty.txt")

  sm.closeFiles()
  echo "PASS: zero-length file init"

# Verify existing files with truncated file (short read)
block testVerifyShortRead:
  let dir = testDir / "shortread"
  let files = @[FileEntry(path: "data.bin", length: 65536)]
  let info = makeTorrentInfo(65536, 32768, files)

  let sm = newStorageManager(info, dir)
  sm.openFiles()

  # Write only partial data — piece 0 correct, piece 1 truncated file
  var piece0 = newString(32768)
  for i in 0 ..< 32768:
    piece0[i] = char(i mod 256)
  sm.writePiece(0, piece0)

  sm.closeFiles()

  # Now truncate the file to only have piece 0 (remove piece 1 data)
  let filePath = dir / "data.bin"
  let f = open(filePath, fmReadWriteExisting)
  # Truncate to just 40000 bytes (piece 1 starts at 32768, needs 32768 but only 7232 available)
  f.setFilePos(39999)
  f.write('\0')
  f.close()
  # Actually set file size by rewriting
  let content = readFile(filePath)
  writeFile(filePath, content[0 ..< 40000])

  let sm2 = newStorageManager(info, dir)
  sm2.openFiles()
  let verified = sm2.verifyExistingFiles(info)
  assert verified[0] == true, "piece 0 should still verify"
  assert verified[1] == false, "piece 1 should fail (short read from truncated file)"
  sm2.closeFiles()
  echo "PASS: verify existing files with short read"

proc sample(start, length: int): string =
  result = newString(length)
  for i in 0 ..< length:
    result[i] = char((start + i) mod 256)

block readOnlyInspection:
  let dir = testDir / "inspection"
  let info = makeTorrentInfo(14, 4, @[
    FileEntry(path: "missing/empty", length: 0),
    FileEntry(path: "a", length: 4), FileEntry(path: "missing/b", length: 4),
    FileEntry(path: "c", length: 2), FileEntry(path: "d", length: 4)])
  let sm = newStorageManager(info, dir)
  doAssert sm.inspectStoredPieces() == @[false, false, false, false]
  doAssert not dirExists(dir)
  createDir(sm.partsDir)
  writeFile(dir / "a", sample(0, 4))
  setFilePermissions(dir / "a", {fpUserRead})
  writeFile(dir / "c", sample(8, 2))
  let part = sm.partsDir / partName(2, 4)
  writeFile(part, sample(10, 2))
  doAssert sm.inspectStoredPieces() == @[true, false, true, false]
  doAssert not dirExists(dir / "missing") and not fileExists(dir / "d")
  doAssert readFile(part) == sample(10, 2)
  doAssert not sm.opened and sm.selected.len == 0
  for slot in sm.slots: doAssert slot.handle == nil
  proc cancelScan(storage: StorageManager): seq[bool] =
    proc cancelled(): bool {.gcsafe.} =
      if storage.verificationProgress.checked == 1:
        doAssert storage.slots[1].handle != nil and not storage.slots[1].writable
        return true
    storage.inspectStoredPieces(cancelled)
  doAssert sm.cancelScan().len == 0 and sm.verificationProgress == (0, 0)
  for slot in sm.slots: doAssert slot.handle == nil
  writeFile(part, "xx")
  doAssert sm.inspectStoredPieces() == @[true, false, false, false]
  writeFile(dir / "d", sample(10, 4))
  doAssert sm.inspectStoredPieces() == @[true, false, true, true]
  doAssert readFile(part) == "xx" # Intact data wins without deleting stale parts.
  removeFile(dir / "a")
  writeFile(dir / "d", sample(10, 3))
  doAssert sm.inspectStoredPieces() == @[false, false, true, false]
  doAssert getFileSize(dir / "d") == 3 and not dirExists(dir / "missing")
  sm.openFiles(selected = @[false, false, false, false, false])
  doAssertRaises(StorageError): discard sm.inspectStoredPieces()
  doAssert sm.opened
  sm.closeFiles()
  echo "PASS: read-only inspection checks files and fragments without creating or repairing data"

block skippedTail:
  # The first two pieces are missing. The final selected piece starts
  # eight bytes into the skipped file and needs just its very last byte.
  let dir = testDir / "tail"
  let info = makeTorrentInfo(12, 4, @[
    FileEntry(path: "skip", length: 9), FileEntry(path: "want", length: 3)])
  let sm = newStorageManager(info, dir)
  sm.openFiles(selected = @[false, true])
  sm.writePiece(2, sample(8, 4))
  let part = sm.partsDir / partName(2, 0)
  doAssert not fileExists(dir / "skip") and readFile(part) == sample(8, 1)
  doAssert readFile(dir / "want") == sample(9, 3)
  doAssert sm.readBlock(2, 0, 2) == sample(8, 2)
  doAssert sm.verifyExistingFiles(info) == @[false, false, true]
  sm.closeFiles()
  let resumed = newStorageManager(info, dir)
  resumed.openFiles(selected = @[false, true])
  doAssert resumed.verifyExistingFiles(info) == @[false, false, true]
  doAssert resumed.readPiece(2, 4) == sample(8, 4) and not fileExists(dir / "skip")
  resumed.closeFiles()
  # Changing the saved selection between launches promotes the verified
  # tail into its true file position without losing the remaining piece.
  resumed.openFiles()
  doAssert resumed.verifyExistingFiles(info) == @[false, false, true]
  doAssert not fileExists(part) and readFile(dir / "skip")[8] == char(8)
  when defined(posix): doAssert not dirExists(resumed.partsDir)
  resumed.writePiece(0, sample(0, 4))
  resumed.writePiece(1, sample(4, 4))
  doAssert readFile(dir / "skip") == sample(0, 9)
  resumed.closeFiles()
  echo "PASS: a skipped tail stays compact across restart and promotes on selection"

block failedFragmentWrite:
  let dir = testDir / "conflicting-part"
  let info = makeTorrentInfo(4, 4, @[
    FileEntry(path: "skip", length: 1), FileEntry(path: "want", length: 3)])
  let sm = newStorageManager(info, dir)
  sm.openFiles(selected = @[false, true])
  let conflict = sm.partsDir / partName(0, 0)
  createDir(conflict)
  writeFile(conflict / "keep", "preserve")
  doAssertRaises(OSError): sm.writePiece(0, sample(0, 4))
  for kind, path in walkDir(sm.partsDir): doAssert kind == pcDir and path == conflict
  doAssert readFile(conflict / "keep") == "preserve"
  sm.closeFiles()

block bothBoundaries:
  let dir = testDir / "two-edges"
  let info = makeTorrentInfo(16, 8, @[
    FileEntry(path: "left", length: 2), FileEntry(path: "middle", length: 12),
    FileEntry(path: "right", length: 2)])
  let sm = newStorageManager(info, dir)
  createDir(dir)
  writeFile(dir / "middle", "user content")
  sm.openFiles()
  doAssert sm.updateSelection(@[true, false, true], @[]).len == 0
  for i in 0 .. 1:
    sm.writePiece(i, sample(i * 8, 8))
    doAssert getFileSize(sm.partsDir / partName(i, 1)) == 6
  doAssert readFile(dir / "middle") == "user content"
  doAssert sm.verifyExistingFiles(info) == @[true, true]
  doAssert sm.readBlock(0, 4, 4) == sample(4, 4)
  doAssert sm.readBlock(1, 2, 5) == sample(10, 5)
  doAssert sm.readBlock(1, 6, 2) == sample(14, 2)
  doAssert sm.updateSelection(@[], @[true, true]).len == 0
  doAssert readFile(dir / "middle") == sample(2, 12)
  for i in 0 .. 1:
    doAssert not fileExists(sm.partsDir / partName(i, 1))
  doAssert sm.verifyExistingFiles(info) == @[true, true]
  sm.closeFiles()
  echo "PASS: skipped user data stays untouched, partial uploads span both shared boundaries"

proc retained(sm: StorageManager): int =
  for slot in sm.slots:
    doAssert not slot.transient
    if slot.handle != nil: inc result

block sharedFileCache:
  let budget = newFileCacheBudget(2)
  let dir = testDir / "library"
  let files = @[FileEntry(path: "a", length: 1), FileEntry(path: "b", length: 3)]
  let info = makeTorrentInfo(4, 4, files)
  var managers: seq[StorageManager]
  for i in 0 ..< 20:
    let sm = newStorageManager(info, dir / $i, fileCacheBudget = budget)
    managers.add(sm)
    doAssert sm.openAndVerify(dir / "resume").len == 0
    doAssert sm.retained == 0
    sm.writePiece(0, sample(0, 4))
    doAssert sm.readPiece(0, 4) == sample(0, 4)
    doAssert sm.retained == (if i == 0: 2 else: 0)
    doAssert budget.held.load(moRelaxed) == 2
  let first = managers[0]
  let original = first.slots[0].handle
  doAssert first.readPiece(0, 4) == sample(0, 4)
  doAssert first.slots[0].handle == original
  first.closeWithResume(@[0x80'u8])
  first.closeFiles() # Idempotent even after checking fclose for resume.
  doAssert budget.held.load(moRelaxed) == 0
  for sm in managers:
    doAssert sm.openAndVerify() == @[true]
    doAssert sm.retained == 0 and budget.held.load(moRelaxed) == 0
  let last = managers[^1]
  doAssert last.readPiece(0, 4) == sample(0, 4)
  doAssert last.retained == 2 and budget.held.load(moRelaxed) == 2
  doAssert last.verifyExistingFiles(info) == @[true]
  doAssert last.retained == 0 and budget.held.load(moRelaxed) == 0
  for sm in managers: sm.closeFiles()
  echo "PASS: two shared cached handles serve twenty torrents and return after scans and close"

block budgetFailure:
  let budget = newFileCacheBudget(1)
  let dir = testDir / "failed-open"
  let info = makeTorrentInfo(2, 1, @[FileEntry(path: "a", length: 1),
                                     FileEntry(path: "b", length: 1)])
  createDir(dir / "b")
  let sm = newStorageManager(info, dir, fileCacheBudget = budget)
  doAssertRaises(CatchableError): sm.openFiles()
  doAssert sm.retained == 0 and budget.held.load(moRelaxed) == 0
  removeDir(dir / "b")
  sm.openFiles()
  doAssert sm.retained == 1
  proc cancelScan(storage: StorageManager): seq[bool] =
    proc cancelled(): bool {.gcsafe.} =
      storage.verificationProgress.checked == 1
    storage.verifyExistingFiles(storage.info, cancelled)
  doAssert sm.cancelScan().len == 0
  doAssert sm.retained == 0 and budget.held.load(moRelaxed) == 0
  sm.openFiles()
  writeFile(dir / "a", "")
  doAssertRaises(StorageError): discard sm.readBlock(0, 0, 1)
  doAssert sm.retained == 0 and budget.held.load(moRelaxed) == 0
  sm.closeFiles()
  echo "PASS: failed opens, interrupted scans and short reads release shared capacity"

block uncachedSource:
  let budget = newFileCacheBudget(0)
  let dir = testDir / "uncached-seed"
  let info = makeTorrentInfo(4, 4, @[FileEntry(path: "test_torrent", length: 4)])
  createDir(dir)
  let path = dir / info.name
  writeFile(path, sample(0, 4))
  let sm = newStorageManager(info, path, seedSource = sskFile, fileCacheBudget = budget)
  doAssert sm.openAndVerify() == @[true] and sm.retained == 0
  doAssert sm.readBlock(0, 1, 3) == sample(1, 3) and sm.retained == 0
  doAssertRaises(StorageError): sm.writePiece(0, "edit")
  writeFile(dir / "next", "next")
  moveFile(dir / "next", path)
  doAssertRaises(StorageError): discard sm.readBlock(0, 0, 4)
  doAssert sm.retained == 0 and budget.held.load(moRelaxed) == 0
  sm.closeFiles()
  echo "PASS: a zero budget still enforces read-only source verification and identity"

when defined(posix):
  block evictedPayload:
    let budget = newFileCacheBudget(1)
    let dir = testDir / "evicted-payload"
    var files: seq[FileEntry]
    for i in 0 .. MaxOpenFiles: files.add(FileEntry(path: $i, length: 1))
    let info = makeTorrentInfo(files.len, 1, files)
    let sm = newStorageManager(info, dir, fileCacheBudget = budget)
    sm.openFiles()
    doAssert sm.retained == 1 and sm.slots[0].index == MaxOpenFiles
    doAssert budget.held.load(moRelaxed) == 1
    if sm.hasStableFileIds():
      writeFile(dir / "new", "x")
      moveFile(dir / "new", dir / "0")
      doAssertRaises(StorageError): sm.writePiece(0, "a")
      doAssert readFile(dir / "0") == "x"
      doAssert budget.held.load(moRelaxed) == 0
      removeFile(dir / "0")
      doAssertRaises(StorageError): sm.writePiece(0, "a")
      doAssert not fileExists(dir / "0")
      doAssert not sm.verifyExistingFiles(info)[0]
      sm.writePiece(0, sample(0, 1))
      doAssert readFile(dir / "0") == sample(0, 1)
    sm.closeFiles()
    doAssert budget.held.load(moRelaxed) == 0
    echo "PASS: eviction releases capacity and a replaced file requires rechecking"

block originalFile:
  let info = makeTorrentInfo(7, 4, @[FileEntry(path: "test_torrent", length: 7)])
  let dir = testDir / "original-file"
  let file = dir / info.name
  let sm = newStorageManager(info, file, seedSource = sskFile)
  doAssertRaises(StorageError): discard sm.openAndVerify()
  doAssert not dirExists(dir)
  createDir(dir)
  for bad in ["short", "toolong!", "corrupt"]:
    writeFile(file, bad)
    doAssertRaises(StorageError): discard sm.openAndVerify()
    doAssert not sm.opened and readFile(file) == bad
  let data = sample(0, 7)
  writeFile(file, data)
  var other = info
  other.files[0].path = "unrelated"
  doAssertRaises(StorageError):
    newStorageManager(other, file, seedSource = sskFile).openFiles()
  when defined(posix): setFilePermissions(file, {fpUserRead})
  let cache = dir / "resume"
  doAssert sm.openAndVerify(cache, @[false]) == @[true, true]
  doAssert sm.resumeStats.bytesHashed == 7 and not sm.slots[0].writable
  doAssert sm.readBlock(1, 0, 3) == sample(4, 3)
  doAssertRaises(StorageError): sm.writePiece(0, "edit")
  doAssert sm.updateSelection(@[], @[true, true]).len == 0
  doAssert sm.verifyExistingFiles(info) == @[true, true]
  sm.closeWithResume(@[0xc0'u8])
  doAssert not dirExists(cache) and readFile(file) == data
  doAssert sm.inspectStoredPieces() == @[true, true] and not sm.opened
  when defined(posix): setFilePermissions(file, {fpUserRead, fpUserWrite})
  echo "PASS: seed an original file directly, read-only, with exact size and full hashes"

block originalFolder:
  let dir = testDir / "original-folder"
  let info = makeTorrentInfo(6, 4, @[FileEntry(path: "sub/a", length: 3),
    FileEntry(path: "b", length: 3), FileEntry(path: "empty", length: 0)])
  let sm = newStorageManager(info, dir, seedSource = sskFolder)
  let selected = @[false, true, false]
  doAssertRaises(StorageError): sm.openFiles(selected = selected)
  doAssert not dirExists(dir)
  createDir(dir / "sub")
  createDir(sm.partsDir)
  let part = sm.partsDir / partName(0, 0)
  writeFile(part, sample(0, 3))
  writeFile(dir / "b", sample(3, 3))
  writeFile(dir / "empty", "")
  doAssertRaises(StorageError): discard sm.openAndVerify(selected = selected)
  doAssert not fileExists(dir / "sub/a")
  writeFile(dir / "sub/a", "bad")
  doAssertRaises(StorageError): discard sm.openAndVerify(selected = selected)
  doAssert readFile(dir / "sub/a") == "bad"
  writeFile(dir / "sub/a", sample(0, 3))
  doAssert sm.openAndVerify(selected = selected) == @[true, true]
  doAssert sm.readBlock(0, 1, 3) == sample(1, 3)
  doAssertRaises(StorageError): sm.writePiece(0, "edit")
  doAssert sm.updateSelection(@[], @[true, true]).len == 0
  doAssert sm.updateSelection(selected, @[]).len == 0
  removeFile(dir / "empty")
  doAssertRaises(StorageError): discard sm.updateSelection(@[], @[true, true])
  doAssertRaises(StorageError): discard sm.verifyExistingFiles(info)
  doAssert not fileExists(dir / "empty") and readFile(part) == sample(0, 3)
  writeFile(dir / "empty", "")
  sm.openFiles()
  writeFile(dir / "b", "bad")
  doAssertRaises(StorageError): discard sm.verifyExistingFiles(info)
  doAssert not sm.opened and readFile(dir / "b") == "bad"
  echo "PASS: source selections require every original file and ignore boundary fragments"

block interruptedSource:
  let dir = testDir / "changing-source"
  let info = makeTorrentInfo(8, 4, @[FileEntry(path: "payload", length: 8)])
  let sm = newStorageManager(info, dir, seedSource = sskFolder)
  createDir(dir)
  writeFile(dir / "payload", sample(0, 8))
  proc checkInterruption(sm: StorageManager, path: string, change: bool): seq[bool] =
    proc cancelled(): bool {.gcsafe.} =
      if sm.verificationProgress.checked == 1:
        if not change: return true
        writeFile(path, "edit" & sample(4, 4))
    sm.openAndVerify(cancelled = cancelled)
  doAssert sm.checkInterruption(dir / "payload", false).len == 0
  doAssert not sm.opened and sm.verificationProgress == (0, 0)
  doAssertRaises(StorageError): discard sm.checkInterruption(dir / "payload", true)
  doAssertRaises(StorageError): discard sm.readBlock(0, 0, 4)
  echo "PASS: cancelled or unstable source checks never publish partial data"

when defined(posix):
  block sourceSubstitution:
    let dir = testDir / "source-links"
    let info = makeTorrentInfo(4, 4, @[FileEntry(path: "sub/data", length: 4)])
    let sm = newStorageManager(info, dir, seedSource = sskFolder)
    createDir(dir / "sub")
    let path = dir / "sub/data"
    writeFile(path, sample(0, 4))
    sm.openFiles()
    writeFile(dir / "next", sample(0, 4))
    moveFile(dir / "next", path)
    doAssertRaises(StorageError): discard sm.readBlock(0, 0, 4)
    doAssert sm.verifyExistingFiles(info) == @[true]
    moveDir(dir / "sub", dir / "moved")
    createSymlink(dir / "moved", dir / "sub")
    doAssertRaises(StorageError): discard sm.readBlock(0, 0, 4)
    doAssertRaises(StorageError): discard sm.verifyExistingFiles(info)
    removeFile(dir / "sub")
    moveDir(dir / "moved", dir / "sub")
    createSymlink(dir, dir & "-alias")
    doAssertRaises(StorageError):
      newStorageManager(info, dir & "-alias", seedSource = sskFolder).openFiles()
    moveFile(path, dir / "other")
    createSymlink(dir / "other", path)
    doAssertRaises(StorageError): sm.openFiles()
    echo "PASS: source checks reject replacements and symbolic links at every source level"

  when defined(macosx):
    block provisionalIdentity:
      # On exFAT, syncing a newly allocated file can change its ID on
      # both the path and the descriptor. Model a stale cached ID even
      # on APFS. The detached cases below must still reject replacements.
      let dir = testDir / "provisional-id"
      let info = makeTorrentInfo(8, 4, @[FileEntry(path: "payload", length: 8)])
      let sm = newStorageManager(info, dir)
      sm.openFiles()
      sm.writePiece(0, "data")
      let actual = getFileInfo(dir / "payload").id
      sm.slots[0].identity.file = actual.file xor 1
      sm.writePiece(1, "more")
      doAssert sm.slots[0].identity == actual
      sm.closeFiles()
      doAssert readFile(dir / "payload") == "datamore"
      echo "PASS: an assigned file ID is refreshed only when path and descriptor match"

  block detachedPayload:
    for mode in ["removed", "renamed", "replaced"]:
      let dir = testDir / mode
      let info = makeTorrentInfo(8, 4, @[FileEntry(path: "payload", length: 8)])
      let sm = newStorageManager(info, dir)
      sm.openFiles()
      sm.writePiece(0, "data")
      let path = dir / "payload"
      if mode == "removed":
        removeFile(path)
      elif mode == "renamed":
        moveFile(path, dir / "old")
        writeFile(path, "new-file")
      else:
        writeFile(dir / "new", "new-file")
        moveFile(dir / "new", path)
      var failed = false
      try: sm.writePiece(1, "more")
      except StorageError: failed = true
      doAssert failed
      if mode == "removed": doAssert not fileExists(path)
      else: doAssert readFile(path) == "new-file"
      if mode == "renamed": doAssert readFile(dir / "old") == "data" & newString(4)
      sm.closeFiles()
    echo "PASS: detached payload descriptors cannot accept another committed piece"

block failedPromotion:
  for damage in ["deleted", "short", "corrupt"]:
    let dir = testDir / damage
    let info = makeTorrentInfo(4, 4, @[
      FileEntry(path: "a", length: 1), FileEntry(path: "b", length: 2),
      FileEntry(path: "c", length: 1)])
    let sm = newStorageManager(info, dir)
    sm.openFiles(selected = @[true, false, false])
    sm.writePiece(0, sample(0, 4))
    let part = sm.partsDir / partName(0, 1)
    case damage
    of "deleted": removeFile(part)
    of "short": writeFile(part, "x")
    else:
      let replacement = dir / "replacement"
      writeFile(replacement, "xx")
      moveFile(replacement, part)
    var failedRead = false
    try:
      discard sm.readBlock(0, 1, 1)
    except StorageError:
      failedRead = true
    doAssert failedRead
    # Both files share the same invalid piece. Do not copy any bytes and
    # report it only once, even though both newly selected files need it.
    doAssert sm.updateSelection(@[], @[true]) == @[0]
    doAssert not fileExists(dir / "b") and not fileExists(dir / "c")
    doAssert sm.verifyExistingFiles(info) == @[false]
    sm.writePiece(0, sample(0, 4))
    doAssert sm.verifyExistingFiles(info) == @[true]
    doAssert not fileExists(part) and not fileExists(sm.partsDir / partName(0, 2))
    doAssert readFile(dir / "b") == sample(1, 2)
    sm.closeFiles()
  echo "PASS: missing, truncated and damaged parts never reach payload files"

block intactPayload:
  let dir = testDir / "intact"
  let info = makeTorrentInfo(4, 4, @[
    FileEntry(path: "first", length: 3), FileEntry(path: "last", length: 1)])
  let sm = newStorageManager(info, dir)
  sm.openFiles(selected = @[true, false])
  sm.writePiece(0, sample(0, 4))
  let part = sm.partsDir / partName(0, 1)
  writeFile(part, "x")
  writeFile(dir / "last", sample(3, 1))
  doAssert sm.verifyExistingFiles(info) == @[true]
  doAssert sm.readPiece(0, 4) == sample(0, 4) and not fileExists(part)
  sm.closeFiles()
  echo "PASS: an intact real file overrides a stale part"

block selectionRevalidation:
  let dir = testDir / "revalidate"
  let info = makeTorrentInfo(8, 4, @[
    FileEntry(path: "first", length: 4), FileEntry(path: "last", length: 4),
    FileEntry(path: "empty", length: 0)])
  let sm = newStorageManager(info, dir)
  createDir(dir)
  writeFile(dir / "first", sample(0, 4))
  writeFile(dir / "last", sample(4, 4))
  sm.openFiles(selected = @[false, true, false])
  let verified = sm.verifyExistingFiles(info)
  doAssert verified == @[true, true]
  # External changes while the old handles still exist. The selection
  # change only checks promoted content. A full scan notices the other loss.
  removeFile(dir / "first")
  removeFile(dir / "last")
  proc stopped(): bool {.gcsafe.} = true
  let version = sm.selectionRevision
  doAssert sm.updateSelection(@[], verified, stopped).len == 0
  doAssert sm.selectionRevision == version
  doAssert not fileExists(dir / "empty")
  doAssert sm.updateSelection(@[], verified) == @[0]
  doAssert fileExists(dir / "empty")
  removeFile(dir / "empty")
  doAssert sm.verifyExistingFiles(info) == @[false, false]
  doAssert fileExists(dir / "empty")
  sm.closeFiles()
  echo "PASS: promotion rechecks cached data and explicit scans restore missing empty files"

block fragmentNamespace:
  let dir = testDir / "namespace"
  let reserved = ".cps-parts-" & repeat('0', 40)
  let info = makeTorrentInfo(4, 4, @[
    FileEntry(path: reserved / "0-1.part", length: 3),
    FileEntry(path: "skip", length: 1)])
  let sm = newStorageManager(info, dir)
  sm.openFiles(selected = @[true, false])
  sm.writePiece(0, sample(0, 4))
  doAssert sm.partsDir != dir / reserved
  doAssert readFile(dir / reserved / "0-1.part") == sample(0, 3)
  doAssert sm.verifyExistingFiles(info) == @[true]
  sm.closeFiles()
  when defined(macosx):
    let alias = reserved.replace(".cps-", ".cpſ-")
    let sameRoot = makeTorrentInfo(4, 4, @[FileEntry(path: alias, length: 4)])
    doAssert newStorageManager(sameRoot, dir).partsDir != dir / reserved
  echo "PASS: fragment directory cannot overlap a declared payload path"

# Path traversal prevention
block testPathTraversal:
  let dir = testDir / "traverse"
  let files = @[
    FileEntry(path: "../../escape.txt", length: 100),
    FileEntry(path: "normal.bin", length: 100)
  ]
  let info = makeTorrentInfo(200, 200, files)
  let sm = newStorageManager(info, dir)

  var caught = false
  try:
    sm.openFiles()
  except StorageError:
    caught = true
  assert caught, "openFiles should reject paths with .."

  # Also test absolute path
  let files2 = @[FileEntry(path: "/etc/evil.txt", length: 100)]
  let info2 = makeTorrentInfo(100, 100, files2)
  let sm2 = newStorageManager(info2, dir)
  var caught2 = false
  try:
    sm2.openFiles()
  except StorageError:
    caught2 = true
  assert caught2, "openFiles should reject absolute paths"
  echo "PASS: path traversal prevention"

block localStorage:
  doAssert storageVolumeId(testDir) == ""
  when not defined(macosx):
    doAssert storageVolumeId("/Volumes/example/files") == ""

when defined(macosx):
  block driveTraits:
    var caps: VolumeCaps
    doAssert not caps.explicitlyUnsupported(SparseFiles)
    caps.valid[FormatIndex] = SparseFiles
    doAssert caps.explicitlyUnsupported(SparseFiles)
    caps.capabilities[FormatIndex] = SparseFiles
    doAssert not caps.explicitlyUnsupported(SparseFiles)
    for code in [EACCES, EPERM]:
      var denied = false
      try: checkDrivePermission(OSErrorCode(code), "/Volumes/Test")
      except StorageError as e:
        denied = "Access denied" in e.msg and "Reconnect" notin e.msg
      doAssert denied
    checkDrivePermission(OSErrorCode(ENOENT), "/Volumes/Test")
    echo "PASS: volume capabilities and permission failures are distinct from disconnection"

  block optionalMountedStorage:
    let destination = getEnv("CPS_TORRENT_TEST_VOLUME")
    if destination.len > 0:
      let volume = storageVolumeId(destination)
      let dir = createTempDir("cps-storage-", "", destination)
      try:
        let length = 4 * 1024 * 1024
        let info = makeTorrentInfo(length, 65536, @[FileEntry(path: "download", length: length)])
        let base = dir / "test"
        let sm = newStorageManager(info, base, volume)
        let sparse = not volumeCapabilitiesAt(destination).explicitlyUnsupported(SparseFiles)
        doAssert sm.openAndVerify(dir / "cache").len == 0
        let path = base / "download"
        doAssert getFileSize(path) == (if sparse: length else: 0)
        sm.writePiece(2, sample(0, 65536))
        doAssert getFileSize(path) == (if sparse: length else: 3 * 65536)
        sm.closeFiles()
        let verified = sm.openAndVerify(dir / "cache")
        for i, ok in verified: doAssert ok == (i == 2)
        if volume.len == 0:
          doAssert "stable drive ID" in sm.resumeStats().fallbackReason
        sm.closeFiles()
        echo "PASS: external file sizing and partial restart, sparse=", sparse
      finally:
        removeDir(dir)

  block removableStorage:
    # Exercise the guard with a normal temporary directory in place of a
    # mount point. Do not query or create anything in the real /Volumes.
    doAssert volumeRoot("/Volumes/External SSD/sub/demo") == "/Volumes/External SSD"
    doAssert volumeRoot("/Volumes/External SSD") == "/Volumes/External SSD"
    doAssert volumeRoot("/VolumesBackup/demo") == ""
    let placeholder = testDir / "disconnected"
    let info = makeTorrentInfo(4, 4, @[FileEntry(path: "a", length: 4)])
    let sm = newStorageManager(info, placeholder / "sub" / "demo")
    sm.mountRoot = placeholder
    template denied(action: untyped) =
      block:
        var failed = false
        try:
          action
        except StorageError:
          failed = true
        doAssert failed
    denied(sm.openFiles())
    denied:
      discard sm.inspectStoredPieces()
    var creationFailed = false
    try:
      sm.createVolumeDirs(sm.baseDir)
    except OSError:
      creationFailed = true
    doAssert creationFailed
    doAssert not dirExists(placeholder)
    createDir(placeholder)
    denied(sm.openFiles())
    denied:
      discard sm.inspectStoredPieces()
    doAssert not dirExists(placeholder / "sub")
    sm.createVolumeDirs(sm.baseDir)
    doAssert dirExists(sm.baseDir)

    # Fail on a previously cached handle. A short read with healthy
    # storage stays a normal I/O error. Simulating a lost mount changes
    # its diagnosis without adding a mount lookup on every block.
    sm.mountRoot = ""
    writeFile(sm.baseDir / "a", "")
    sm.openFiles()
    for detached in [false, true]:
      if detached: sm.mountRoot = placeholder
      var message: string
      try: discard sm.readBlock(0, 0, 4)
      except StorageError as err: message = err.msg
      if detached: doAssert "Reconnect" in message, message
      else: doAssert "short read" in message, message
      message = ""
      try:
        sm.diagnoseVolumeLoss:
          raise newException(IOError, "flush failed")
      except CatchableError as err: message = err.msg
      if detached: doAssert "Reconnect" in message, message
      else: doAssert message == "flush failed", message
    sm.closeFiles()

    # An unmounted path encountered mid-transfer must not become a fresh
    # file on the system disk on either a scan or a subsequent cache miss.
    sm.mountRoot = ""
    sm.openFiles()
    sm.writePiece(0, "data")
    sm.mountRoot = placeholder
    denied:
      discard sm.updateSelection(@[], @[true])
    denied:
      discard sm.verifyExistingFiles(info)
    removeFile(sm.baseDir / "a")
    denied(sm.writePiece(0, "data"))
    doAssert not fileExists(sm.baseDir / "a")
    sm.closeFiles()
    sm.mountRoot = ""
    sm.openFiles(selected = @[false])
    sm.mountRoot = placeholder
    denied(sm.writePiece(0, "data"))
    doAssert not dirExists(sm.partsDir)
    sm.closeFiles()

    # Device numbers may change after a clean stop. A known stable identity
    # still has to match, even on a remount using the original device number.
    sm.acceptVolume(DeviceId(11), "original")
    denied(sm.acceptVolume(DeviceId(11), "different"))
    denied(sm.acceptVolume(DeviceId(11), ""))
    denied(sm.acceptVolume(DeviceId(12), "original"))
    sm.closeFiles()
    sm.acceptVolume(DeviceId(12), "original")
    let saved = newStorageManager(info, sm.baseDir, "original")
    saved.mountRoot = placeholder
    denied(saved.acceptVolume(DeviceId(11), "different"))
    saved.acceptVolume(DeviceId(11), "original")
    echo "PASS: missing mounts, unmounted directories and replacement drives stop storage"

proc checkFullScan(dir: string) =
  const size = 128 * 1024
  let path = dir / "data"
  createDir(dir)
  var bytes = ""
  var info = TorrentInfo(name: "check", pieceLength: size)
  for i in 0 .. 7:
    let data = repeat(char(ord('a') + i), if i == 7: 73 else: size)
    for b in sha1(data): info.pieces.add(char(b))
    bytes.add(data)
  info.files = @[FileEntry(path: "data", length: bytes.len)]
  info.totalLength = bytes.len
  writeFile(path, bytes)
  var outstanding, peak, borrowed: int
  var available = 2
  proc permit(acquire: bool): bool {.gcsafe.} =
    if acquire:
      if outstanding == available: return false
      inc outstanding
      inc borrowed
      peak = max(peak, outstanding)
    else:
      doAssert outstanding > 0
      dec outstanding
    true
  let sm = newStorageManager(info, dir, fileCacheBudget = newFileCacheBudget(0),
                             scanWorker = permit)
  let all = @[true, true, true, true, true, true, true, true]
  doAssert sm.openAndVerify() == all
  doAssert sm.resumeStats.bytesHashed == bytes.len and outstanding == 0
  when defined(macosx) and defined(gcAtomicArc):
    doAssert peak == 2 and borrowed == 4
  else:
    doAssert borrowed == 0

  # Same length, same mtime and only the middle hash in the first batch
  # changed. A clean close must never turn this into a successful full scan.
  sm.closeWithResume(@[0xff'u8])
  let originalTime = getLastModificationTime(path)
  var changed = bytes
  changed[size + 3] = '!'
  writeFile(path, changed)
  setLastModificationTime(path, originalTime)
  var damaged = all
  damaged[1] = false
  doAssert sm.openAndVerify() == damaged
  doAssert sm.resumeStats.bytesHashed == bytes.len and sm.resumeStats.hits == 0
  doAssert sm.verifyExistingFiles(info) == damaged
  doAssert outstanding == 0

  # All borrowed work must have joined before cancellation or a retry.
  proc cancel(): bool {.gcsafe.} =
    doAssert outstanding == 0
    sm.verificationProgress.checked == 1
  doAssert sm.verifyExistingFiles(info, cancel).len == 0
  doAssert sm.verificationProgress == (0, 0) and outstanding == 0
  sm.closeFiles()

  # A short read in a later lane must not discard an earlier whole piece
  # or authenticate old data still present in the reusable buffer.
  writeFile(path, bytes[0 ..< 4 * size + 8])
  let partial = @[true, true, true, true, false, false, false, false]
  doAssert sm.inspectStoredPieces() == partial
  doAssert sm.resumeStats.bytesHashed == 4 * size and outstanding == 0
  available = 1
  peak = 0
  doAssert sm.openAndVerify() == partial
  when defined(macosx) and defined(gcAtomicArc): doAssert peak == 1
  sm.closeFiles()
  available = 0
  writeFile(path, bytes)
  doAssert sm.openAndVerify() == all and outstanding == 0
  sm.closeFiles()
  removeFile(path)
  available = 2
  doAssert sm.inspectStoredPieces() == newSeq[bool](8)
  doAssert not fileExists(path) and outstanding == 0

  # File replacement during verification must retry even when the new
  # bytes belong to a piece already read by a parallel worker. Keep the
  # original handle open to exercise the final snapshot comparison.
  sm.fileCacheBudget = nil
  writeFile(path, bytes)
  var replaced = false
  proc replaceDuringScan(): bool {.gcsafe.} =
    if not replaced and sm.verificationProgress.checked == 1:
      replaced = true
      writeFile(dir / "other", changed)
      moveFile(dir / "other", path)
  doAssert sm.openAndVerify(cancelled = replaceDuringScan) == damaged
  doAssert replaced and outstanding == 0 and sm.resumeStats.bytesHashed == bytes.len
  sm.closeFiles()
  if sm.hasStableFileIds():
    # With a transient handle the very next open must reject a new inode.
    sm.fileCacheBudget = newFileCacheBudget(0)
    replaced = false
    doAssertRaises(StorageError):
      discard sm.openAndVerify(cancelled = replaceDuringScan)
    doAssert replaced and outstanding == 0 and sm.verificationProgress == (0, 0)
    sm.closeFiles()

  # Retain fragments for a skipped file across the shared boundary. Full
  # pieces later in the second file can still use the available workers.
  var split = info
  split.files = @[FileEntry(path: "skip", length: 3 * size + 1),
                  FileEntry(path: "keep", length: bytes.len - (3 * size + 1))]
  let mixed = newStorageManager(split, dir / "mixed", scanWorker = permit)
  let selected = @[false, true]
  mixed.openFiles(selected = selected)
  for i in 0 ..< split.pieceCount:
    mixed.writePiece(i, bytes[i * size ..< i * size + split.pieceSize(i)])
  mixed.closeFiles()
  borrowed = 0
  doAssert mixed.openAndVerify(selected = selected) == all
  doAssert outstanding == 0 and not fileExists(mixed.baseDir / "skip")
  when defined(macosx) and defined(gcAtomicArc): doAssert borrowed > 0
  mixed.closeFiles()
  doAssert mixed.openAndVerify() == all and outstanding == 0
  mixed.closeFiles()
  doAssert readFile(mixed.baseDir / "skip") & readFile(mixed.baseDir / "keep") == bytes

  when defined(macosx):
    sm.scanWorker = nil
    sm.volatileFileIds = true
    sm.resume = startResume(info, dir, dir.parentDir / "cache", "")
    doAssert sm.resume != nil
    doAssert sm.beginResumeCheck(info, true, nil)
    doAssert sm.resume == nil and sm.resumeStats.fallbackReason.len > 0
  when defined(posix):
    var scratch: char
    doAssertRaises(IOError):
      checkScanRead(readScanAt(-1, addr scratch, 1, 0))
  echo "PASS: full checks preserve every hash, EOF, cancellation, retry and worker limits"

checkFullScan(testDir / "full-scan")

# Cleanup
block cleanup:
  removeDir(testDir)
  echo "PASS: cleanup"

echo "ALL STORAGE TESTS PASSED"
