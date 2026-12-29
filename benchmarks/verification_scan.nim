## Full verification through the client's shared disk scheduler. No peers,
## resume hints, existing downloads or system-wide cache changes.
## Run with --mm:atomicArc -d:release. Optional arguments in order:
## parent directory, number of transfers, verification workers, piece KiB.
include cps/bittorrent/client
import cps/bittorrent/sha1 as digests
import std/tempfiles
import transfer_metrics

const MiB = 1024 * 1024
const PayloadBytes = 256 * MiB
when defined(macosx):
  var noCache {.importc: "F_NOCACHE", header: "<fcntl.h>".}: cint

proc prepare(root: string, id, pieceBytes: int, disk: DiskResources): TorrentClient =
  let name = "fixture-" & $id
  let dir = root / name
  createDir(dir)
  var info = TorrentInfo(name: name, pieceLength: pieceBytes, totalLength: PayloadBytes,
    files: @[FileEntry(path: "data", length: PayloadBytes)])
  let f = open(dir / "data", fmWrite)
  defer: f.close()
  when defined(macosx):
    # Avoid warming the cache while creating this disposable file. The
    # timed verification opens its own handles with normal cache policy.
    discard posix.fcntl(f.getFileHandle.cint, noCache, 1.cint)
  var piece = repeat(char(65 + id), pieceBytes)
  for i in 0 ..< PayloadBytes div pieceBytes:
    piece[0] = char(i and 255)
    piece[1] = char(i shr 8)
    for b in digests.sha1(piece): info.pieces.add(char(b))
    f.write(piece)
  info.infoHash = digests.sha1(info.pieces)
  let config = ClientConfig(downloadDir: root, sharedDisk: disk,
                            diskHashWorkers: disk.diskResourceStats().verifyLimit)
  newTorrentClient(TorrentMetainfo(info: info), config)

proc checkAll(clients: seq[TorrentClient], opening: bool): CpsVoidFuture {.cps.} =
  var pending: seq[CpsFuture[seq[bool]]]
  for tc in clients: pending.add(tc.scanStorage(opening))
  await waitAll(pending)
  for i, future in pending:
    let sm = clients[i].storageMgr
    let bits = future.read()
    doAssert bits.len == sm.info.pieceCount
    for present in bits: doAssert present
    let stats = sm.resumeStats()
    doAssert stats.hits == 0 and stats.bytesSkipped == 0
    doAssert stats.misses == bits.len and stats.bytesHashed == PayloadBytes

proc measure(parent: string, transfers, workers, pieceKiB: int) =
  doAssert transfers in 1 .. 8 and workers in 1 .. 8
  doAssert pieceKiB in 16 .. 4096 and (pieceKiB and (pieceKiB - 1)) == 0
  let root = createTempDir("cps-verify-", "", parent)
  defer: removeDir(root)
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = workers + 2)
  defer: loop.shutdownMtRuntime()
  let disk = newDiskResources(verifyWorkers = workers)
  var clients: seq[TorrentClient]
  defer:
    for tc in clients:
      if tc.storageMgr != nil: tc.storageMgr.closeFiles()
      tc.releaseDestination()
  for i in 0 ..< transfers: clients.add(prepare(root, i, pieceKiB * 1024, disk))
  for initial in [true, false]:
    let started = getMonoTime()
    let cpu = cpuTime()
    let checks = checkAll(clients, initial)
    runCps(checks)
    checks.read()
    let elapsed = (getMonoTime() - started).inMicroseconds
    let cpuMs = int((cpuTime() - cpu) * 1000)
    let stats = disk.diskResourceStats()
    doAssert stats.verifying == 0 and stats.scanning == 0
    echo (if initial: "open" else: "recheck"), " transfers=", transfers,
      " workers=", workers, " piece_KiB=", pieceKiB,
      " verified_MiB=", transfers * PayloadBytes div MiB,
      " MiB/s=", (transfers * PayloadBytes div MiB) * 1_000_000 div max(elapsed, 1),
      " elapsed_us=", elapsed, " cpu_ms=", cpuMs, transferMetrics()

measure(if paramCount() >= 1: paramStr(1) else: getTempDir(),
        if paramCount() >= 2: parseInt(paramStr(2)) else: 1,
        if paramCount() >= 3: parseInt(paramStr(3)) else: 4,
        if paramCount() >= 4: parseInt(paramStr(4)) else: 256)
