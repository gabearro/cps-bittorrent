## Compare one and two shared disk writers across four transfers.
## Run with nim c --mm:atomicArc -d:release -r benchmarks/shared_writes.nim
## An optional argument selects the parent of the temporary directory.
## No sockets are opened. Readback and setup are outside the timed region.
include cps/bittorrent/client
import cps/bittorrent/sha1 as digests
import std/tempfiles

const
  MiB = 1024 * 1024
  Transfers = 4
  Samples = 10

type
  Workload = enum ordinary, fragmented
  Completion = ref object
    done: bool
    at: MonoTime
  Durations = object
    all, others: int64

proc watch(future: CpsVoidFuture): Completion =
  let mark = Completion()
  future.addCallback(proc() =
    mark.at = getMonoTime()
    mark.done = true)
  mark

func payload(owner, piece, length: int): string =
  repeat(char(ord('A') + owner * 4 + piece), length)

proc prepare(dir: string, owner, pieces, length, files: int, disk: DiskResources): TorrentClient =
  let total = pieces * length
  var info = TorrentInfo(name: "synthetic", totalLength: total, pieceLength: length)
  for i in 0 ..< pieces:
    for b in digests.sha1(payload(owner, i, length)): info.pieces.add(char(b))
  for i in 0 ..< files:
    info.files.add(FileEntry(path: "segment-" & $i, length: total div files))
  let config = ClientConfig(downloadDir: dir, enableDiskPipeline: true, diskHashWorkers: 2,
                            diskQueueBytes: 32 * MiB, sharedDisk: disk)
  result = newTorrentClient(TorrentMetainfo(info: info), config)
  result.storageMgr = newStorageManager(info, dir)
  result.storageMgr.openFiles()
  result.initialCheckComplete = true
  result.trackerCompleted = newCpsVoidFuture()
  result.state = csDownloading

proc trial(dir: string, kind: Workload, writers: int): CpsFuture[Durations] {.cps.} =
  let disk = newDiskResources(cacheBytes = 32 * MiB, verifyWorkers = 2,
                              writeWorkers = writers, pendingBytes = 64 * MiB)
  let pieces = if kind == ordinary: 4 else: 1
  let length = if kind == ordinary: MiB div 2 else: MiB
  var clients: seq[TorrentClient] = @[]
  var done: seq[Completion] = @[]
  var drains: seq[CpsVoidFuture] = @[]
  for n in 0 ..< Transfers:
    let files = if kind == fragmented and n == 0: 128 else: 1
    let tc = prepare(dir / $n, n, pieces, length, files, disk)
    clients.add(tc)
    await lock(tc.mtx)
    for i in 0 ..< pieces:
      doAssert tc.pieceMgr.receiveWholePiece(i, payload(n, i, length))
      discard tc.queueDiskPiece(i, "synthetic")
    let drain = tc.drainDisk()
    drains.add(drain)
    done.add(watch(drain))
  doAssert disk.diskResourceStats().pendingBytes == Transfers * pieces * length

  let start = getMonoTime()
  unlock(clients[0].mtx)
  if kind == fragmented:
    # Launch the remaining three clients behind an existing large batch.
    while clients[0].disk.writing == nil and not done[0].done:
      await cpsYield()
  let remainingStart = getMonoTime()
  for i in 1 ..< Transfers: unlock(clients[i].mtx)
  await waitAll(drains)

  var elapsed: Durations
  for n in 0 ..< Transfers:
    doAssert done[n].done and done[n].at >= start
    elapsed.all = max(elapsed.all, (done[n].at - start).inMicroseconds)
    if n > 0: elapsed.others = max(elapsed.others, (done[n].at - remainingStart).inMicroseconds)
    let tc = clients[n]
    doAssert tc.state == csSeeding and tc.pieceMgr.verifiedCount == pieces
    doAssert tc.diskStats.queueBytes == 0 and tc.diskStats.writeBatches > 0
    for i in 0 ..< pieces:
      doAssert tc.storageMgr.readPiece(i, length) == payload(n, i, length)
    tc.stop()
    tc.releaseTransfers()
  let stats = disk.diskResourceStats()
  doAssert stats.verifying == 0 and stats.writing == 0 and stats.pendingBytes == 0
  return elapsed

proc median(values: var seq[int64]): float =
  values.sort()
  (values[Samples div 2 - 1] + values[Samples div 2]).float / 2

let parent = if paramCount() > 0: paramStr(1) else: getTempDir()
let root = createTempDir("cps-shared-writes-", "", parent)
let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 4)
try:
  for kind in Workload:
    var all, others: array[1..2, seq[int64]]
    for run in 0 .. Samples:
      for step in 0..1:
        # Alternate ordering across pairs. Discard the first pair to warm up.
        let writers = 1 + ((run + step) mod 2)
        let dir = root / ($kind & "-" & $writers & "-" & $run)
        let elapsed = runCps(withTimeout(trial(dir, kind, writers), 30_000))
        if run > 0:
          all[writers].add(elapsed.all)
          others[writers].add(elapsed.others)
        removeDir(dir)
    for writers in 1..2:
      echo kind, ", writers ", writers, ", median of ", Samples, " trials, all ",
        median(all[writers]), " us, last three ", median(others[writers]), " us"
finally:
  loop.shutdownMtRuntime()
  removeDir(root)
