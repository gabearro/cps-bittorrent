## Clean-stop and changed-file startup cost on a local volume. Optionally
## pass the parent of the disposable test directory. Uses 128 MiB of space.
import std/[monotimes, os, strutils, tempfiles, times]
import cps/bittorrent/[metainfo, sha1, storage]

const
  pieceSize = 256 * 1024
  perFile = 32
  files = 16
  count = perFile * files
  payloadSize = count * pieceSize

proc measure(directory: string) =
  let base = directory / "payload"
  let cache = directory / "state"
  createDir(base)
  var info = TorrentInfo(name: "payload", pieceLength: pieceSize, totalLength: payloadSize)
  for i in 0 ..< files:
    let path = "part" & $i
    info.files.add(FileEntry(path: path, length: perFile * pieceSize))
    let data = repeat(char(65 + i), pieceSize)
    let digest = sha1(data)
    let f = open(base / path, fmWrite)
    try:
      for j in 0 ..< perFile:
        for b in digest: info.pieces.add(char(b))
        f.write(data)
    finally:
      f.close()
  info.infoHash = sha1(info.pieces)
  let storage = newStorageManager(info, base, storageVolumeId(base))
  var limitation = ""

  proc scan(label: string, hits: int, damaged = false) =
    let started = getMonoTime()
    let verified = storage.openAndVerify(cache)
    let elapsed = (getMonoTime() - started).inMicroseconds
    let stats = storage.resumeStats()
    if hits == 0:
      limitation = stats.fallbackReason
      if limitation.len > 0: echo "Full scan: ", limitation
    doAssert stats.fallbackReason == limitation
    let expected = if limitation.len == 0: hits else: 0
    doAssert stats.checkpointLoaded == (expected > 0)
    doAssert verified.len == count and stats.hits == expected
    doAssert stats.misses == count - expected
    doAssert stats.bytesSkipped == expected * pieceSize
    doAssert stats.bytesHashed == (count - expected) * pieceSize
    var bits = newSeq[byte](count div 8)
    for i, ok in verified:
      doAssert ok == (not damaged or i != 0)
      if ok: bits[i div 8] = bits[i div 8] or (0x80'u8 shr (i mod 8))
    storage.closeWithResume(bits)
    doAssert storage.resumeStats().checkpointSaved == (limitation.len == 0)
    echo label, " ", elapsed, " us, ", stats.hits, "/", count,
      " hits, ", stats.bytesHashed div (1024 * 1024), " MiB hashed"

  scan("Initial scan", 0)
  scan("Clean restart", count)
  # Replacing one file (same path and byte length) must invalidate every
  # piece in that file and preserve all other files' checkpoints.
  let source = base / info.files[0].path
  let replacement = directory / "changed"
  var data = readFile(source)
  data[0] = '!'
  writeFile(replacement, data)
  moveFile(replacement, source)
  scan("One changed file", count - perFile, damaged = true)

  # Edit the same inode and put its prior modification time back. On exFAT
  # this can restore the status-change timestamp as well.
  let timestamp = getLastModificationTime(source)
  let f = open(source, fmReadWriteExisting)
  try: f.write('A')
  finally: f.close()
  setLastModificationTime(source, timestamp)
  scan("Same inode, restored mtime", count - perFile)

let directory = createTempDir("cps-resume-bench-", "",
  if paramCount() == 0: getTempDir() else: paramStr(1))
try:
  measure(directory)
finally:
  removeDir(directory)
