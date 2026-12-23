## Run with nim c --mm:atomicArc -d:release -r benchmarks/storage_responsiveness.nim
## Optional argument is a directory on the target volume. Uses a new temporary
## directory, no sockets, a single scheduler worker and a 1 ms heartbeat.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[monotimes, tempfiles]

type Heartbeat = ref object
  running: bool
  longest: int64
  samples: int

proc pulse(beat: Heartbeat): CpsVoidFuture {.cps.} =
  var previous = getMonoTime()
  while beat.running:
    await cpsSleep(1)
    let now = getMonoTime()
    beat.longest = max(beat.longest, (now - previous).inMicroseconds)
    inc beat.samples
    previous = now

proc measure(dir: string, fileCount: int): CpsVoidFuture {.cps.} =
  const length = 1024 * 1024
  const trials = 16
  let payload = repeat('x', length)
  var info = TorrentInfo(name: "commit", totalLength: length, pieceLength: length)
  for b in sha1mod.sha1(payload): info.pieces.add(char(b))
  for i in 0 ..< fileCount:
    info.files.add(FileEntry(path: "part" & $i, length: length div fileCount))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.storageMgr = newStorageManager(info, dir)
  tc.storageMgr.openFiles()
  let pm = tc.pieceMgr
  let beat = Heartbeat(running: true)
  let timer = pulse(beat)
  let start = getMonoTime()
  for trial in 0 ..< trials:
    # Replay the same completed piece, from the commit boundary onward.
    tc.state = csDownloading
    pm.failAndResetPiece(0)
    pm.pieces[0].data = payload
    pm.pieces[0].state = psComplete
    pm.pieces[0].receivedBytes = length
    pm.downloaded = length
    await lock(tc.mtx)
    try:
      await tc.commitPiece(0, "")
    finally:
      unlock(tc.mtx)
    doAssert pm.verifiedCount == 1 and tc.state == csSeeding
  let elapsed = (getMonoTime() - start).inMicroseconds
  beat.running = false
  await timer
  doAssert tc.storageMgr.readPiece(0, length) == payload
  tc.storageMgr.closeFiles()
  echo fileCount, " files, ", trials, " MiB committed in ", elapsed, " us, ",
    beat.samples, " timer samples, longest gap ", beat.longest, " us"

let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 2)
let parent = if paramCount() > 0: paramStr(1) else: getTempDir()
let root = createTempDir("cps-storage-", "", parent)
try:
  for count in [1, 256]:
    let test = measure(root / $count, count)
    runCps(test)
    test.read()
finally:
  loop.shutdownMtRuntime()
  removeDir(root)
