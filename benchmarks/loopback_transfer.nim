## End-to-end local TCP transfer, including piece requests, disk I/O, hash
## checks and peer messages on the same single CPS worker as the app.
## Both listeners bind to loopback. No trackers, discovery or port mapping.
## Pass the payload size in MiB (1 to 1024, default 64). Add --pipeline
## to use the app's two hash workers and write queue on both ends. The scratch
## directory must have room for both the original and the downloaded file.
##
##   nim c -d:release --threads:on --mm:atomicArc benchmarks/loopback_transfer.nim
##   benchmarks/loopback_transfer --sustained
##   benchmarks/loopback_transfer 512 --sustained --rate-mib=0 --cache-mib=0
##
## --sustained enables the pipeline and the app's shared disk resources.
## Default to 512 MiB at 8 MiB/s for about a minute. --rate-mib=0 removes
## the download cap. --cache-mib=0 disables retention and speculative reads.
## Sample about every second (100 ms uncapped). Rates use actual elapsed
## time. Exclude the initial burst and last partial interval when comparing
## steady rates. The limiter also charges framing. A request count of -1
## means the client's mutex was busy, so the sampler skipped that reading.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[monotimes, tempfiles]

const pieceSize = 256 * 1024
const mib = 1024 * 1024
const fileName = "payload.bin"

type
  Settings = object
    size, rate, cache, timeoutSec: int
    pipeline, sustained: bool
  Meter = ref object
    start, previous, lastTick: MonoTime
    previousBytes, longestGapUs: int64
    ticks, intervalMs: int
    stopped: bool

proc settingsFromArgs(): Settings =
  const usage = "Usage: loopback_transfer [MiB] [--pipeline | --sustained [--rate-mib=N] [--cache-mib=N]]"
  result.rate = 8
  result.cache = 32
  var sizeSet, tuning: bool
  try:
    for arg in commandLineParams():
      if arg == "--pipeline":
        result.pipeline = true
      elif arg == "--sustained":
        result.sustained = true
        result.pipeline = true
      elif arg.startsWith("--rate-mib="):
        result.rate = parseInt(arg.split('=', 1)[1])
        tuning = true
      elif arg.startsWith("--cache-mib="):
        result.cache = parseInt(arg.split('=', 1)[1])
        tuning = true
      elif not sizeSet:
        result.size = parseInt(arg)
        sizeSet = true
      else:
        quit(usage, 1)
  except ValueError:
    quit(usage, 1)
  if not sizeSet: result.size = if result.sustained: 512 else: 64
  if (tuning and not result.sustained) or result.size notin 1 .. 1024 or
      result.rate notin 0 .. 1024 or result.cache notin 0 .. 1024:
    quit(usage, 1)
  result.timeoutSec = 60
  if result.sustained and result.rate > 0:
    result.timeoutSec += 2 * result.size div result.rate

proc sample(m: Meter, peer: TorrentClient, now: MonoTime, final: bool) =
  let us = (now - m.previous).inMicroseconds
  if us <= 0 or (not final and us < m.intervalMs * 1000): return
  # Never queue for the client mutex solely to collect telemetry.
  var pending, target = -1
  if peer.mtx.tryLock():
    try:
      let requests = peer.requestStats()
      pending = requests.pendingRequests
      target = requests.targetRequests
    finally:
      unlock(peer.mtx)
  let bytes = peer.payloadBytesReceived
  let delta = bytes - m.previousBytes
  let resources = peer.config.sharedDisk.diskResourceStats()
  doAssert resources.cacheBytes in 0 .. resources.cacheLimit
  doAssert resources.pendingBytes in 0 .. resources.pendingLimit
  let committed = peer.pieceMgr.verifiedCount * pieceSize
  echo "elapsed_us=", (now - m.start).inMicroseconds, " interval_us=", us,
    " bytes=", delta, " MiB/s=", (delta.float * 1e6 / (us.float * mib)).formatFloat(ffDecimal, 2),
    " committed_bytes=", committed, " requests=", pending, " target=", target,
    " pending_disk_bytes=", resources.pendingBytes,
    " cache_bytes=", resources.cacheBytes, " cache_evictions=", resources.cacheEvictions,
    " final=", final
  m.previousBytes = bytes
  m.previous = now

proc observe(m: Meter, peer: TorrentClient): CpsVoidFuture {.cps.} =
  while not m.stopped:
    await cpsSleep(10)
    if m.stopped: break
    let now = getMonoTime()
    m.longestGapUs = max(m.longestGapUs, (now - m.lastTick).inMicroseconds)
    inc m.ticks
    m.lastTick = now
    m.sample(peer, now, false)

proc payload(i: int): string =
  result = newString(pieceSize)
  for j in 0 ..< pieceSize:
    result[j] = char(((j * 17) xor (i * 197 + (j shr 8) * (1 + i div 256))) and 255)

proc prepare(dir: string, count: int): TorrentMetainfo =
  var hashes = newStringOfCap(count * 20)
  createDir(dir / fileName)
  let f = open(dir / fileName / fileName, fmWrite)
  defer: f.close()
  for i in 0 ..< count:
    let data = payload(i)
    for b in sha1mod.sha1(data): hashes.add(char(b))
    f.write(data)
  let info = bDict()
  info["length"] = bInt(int64(count) * pieceSize)
  info["name"] = bStr(fileName)
  info["piece length"] = bInt(pieceSize)
  info["pieces"] = bStr(hashes)
  let root = bDict()
  root["info"] = info
  parseTorrent(encode(root))

proc checkFiles(dir: string, count: int) =
  let f = open(dir / fileName / fileName, fmRead)
  defer: f.close()
  var chunk = newString(pieceSize)
  for i in 0 ..< count:
    doAssert f.readBuffer(addr chunk[0], pieceSize) == pieceSize
    doAssert chunk == payload(i)
  doAssert f.endOfFile()

proc makeClient(folder: string, meta: TorrentMetainfo, socket: TcpListener,
                pipeline: bool, resources: DiskResources, rate = 0): TorrentClient =
  let cfg = ClientConfig(downloadDir: folder, maxPeers: 2, sharedListener: socket,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: pipeline, diskHashWorkers: 2, diskQueueBytes: 32 * mib,
    sharedDisk: resources, downloadBandwidth: rate * mib, bandwidthPercent: 100)
  newTorrentClient(meta, cfg)

proc measure(root: string, meta: TorrentMetainfo, settings: Settings): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let other = tcpListen("127.0.0.1", 0)
  var resources: DiskResources
  var rate = 0
  var meter: Meter
  var timer: CpsVoidFuture
  if settings.sustained:
    resources = newDiskResources(cacheBytes = settings.cache * mib)
    rate = settings.rate
    echo "payload_mib=", settings.size, " limit_mib_per_s=", rate, " cache_mib=", settings.cache
  let seed = makeClient(root / "seed", meta, server, settings.pipeline, resources)
  let peer = makeClient(root / "download", meta, other, settings.pipeline, resources, rate)
  let seeding = seed.start()
  let downloading = peer.start()
  try:
    let s = await withTimeout(seed.events.recv(), 15000)
    let p = await withTimeout(peer.events.recv(), 5000)
    doAssert s.kind == cekStarted and p.kind == cekStarted
    doAssert seed.state == csSeeding and peer.state == csDownloading
    let cpu = cpuTime()
    let start = getMonoTime()
    if settings.sustained:
      meter = Meter(start: start, previous: start, lastTick: start,
                    intervalMs: (if rate == 0: 100 else: 1000))
      timer = observe(meter, peer)
    let accepted = server.accept()
    let connected = await peer.addPeer("127.0.0.1", server.localPort().uint16)
    doAssert connected
    let incoming = await withTimeout(accepted, 3000)
    let ep = incoming.peerEndpoint()
    seed.handleIncomingPeer(incoming.AsyncStream, ep.ip, ep.port)
    while peer.state == csDownloading:
      let evt = await withTimeout(peer.events.recv(), 5000)
      if evt.kind == cekError: raise newException(system.IOError, evt.errMsg)
      if evt.kind == cekPeerDisconnected or (getMonoTime() - start).inSeconds >= settings.timeoutSec:
        raise newException(system.IOError, "transfer stopped at " & $peer.pieceMgr.verifiedCount & " pieces")
    let finish = getMonoTime()
    let us = (finish - start).inMicroseconds
    if meter != nil:
      meter.stopped = true
      let cpuMs = int((cpuTime() - cpu) * 1000)
      meter.longestGapUs = max(meter.longestGapUs, (finish - meter.lastTick).inMicroseconds)
      meter.sample(peer, finish, true)
      echo "heartbeat_ms=10 ticks=", meter.ticks, " longest_gap_us=", meter.longestGapUs,
        " cpu_ms=", cpuMs
    let info = meta.info
    doAssert peer.state == csSeeding and peer.pieceMgr.verifiedCount == info.pieceCount
    doAssert peer.payloadBytesReceived == info.totalLength
    echo info.totalLength div mib, " MiB, ", info.pieceCount, " pieces, ", us,
      " us, ", (info.totalLength.float * 1e6 / (us.float * mib)).formatFloat(ffDecimal, 2), " MiB/s"
    if settings.pipeline:
      let disk = peer.diskStats()
      let source = seed.diskStats()
      echo disk.writeBatches, " write batches, ", source.cacheHits, " upload cache hits, ",
        source.cacheMisses, " misses, ", disk.waitMs.formatFloat(ffDecimal, 2), " ms hash queue wait (smoothed)"
  finally:
    if meter != nil: meter.stopped = true
    seed.stop()
    peer.stop()
    await waitAllOrTimeout([seeding, downloading], 5000)
    server.close()
    other.close()
    if timer != nil: await timer
    doAssert seeding.finished and downloading.finished
    seeding.read()
    downloading.read()
    if resources != nil:
      let after = resources.diskResourceStats()
      doAssert after.pendingBytes == 0 and after.pendingWaiters == 0
      doAssert after.cacheEntries == 0 and after.cacheBytes == 0
      doAssert after.verifying == 0 and after.writing == 0 and after.scanning == 0

let settings = settingsFromArgs()
let root = createTempDir("cps-tcp-", "")
let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 2)
try:
  let meta = prepare(root / "seed", settings.size * (mib div pieceSize))
  let transfer = withTimeout(measure(root, meta, settings), (settings.timeoutSec + 30) * 1000)
  runCps(transfer)
  transfer.read()
  checkFiles(root / "download", meta.info.pieceCount)
  echo "Payload verified byte for byte"
finally:
  loop.shutdownMtRuntime()
  removeDir(root)
