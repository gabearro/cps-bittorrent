## Downloader for swarm_transfer.py. Run with the driver, which only serves
## synthetic files from loopback. Use GUI-equivalent disk and racing settings.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/tempfiles
import ./transfer_metrics

const
  mib = 1024 * 1024
  fileName = "swarm.bin"

proc payload(index, pieceSize: int): string =
  result = newString(pieceSize)
  for offset in countup(0, pieceSize - 1, BlockSize):
    let id = (index * pieceSize + offset) div BlockSize
    for i in 0..3: result[offset + i] = char((id shr (i * 8)) and 255)

proc prepare(size, pieceSize: int): TorrentMetainfo =
  var hashes = newStringOfCap((size div pieceSize) * 20)
  for i in 0 ..< size div pieceSize:
    for b in sha1mod.sha1(payload(i, pieceSize)): hashes.add(char(b))
  let info = bDict()
  info["length"] = bInt(size)
  info["name"] = bStr(fileName)
  info["piece length"] = bInt(pieceSize)
  info["pieces"] = bStr(hashes)
  let root = bDict()
  root["info"] = info
  parseTorrent(encode(root))

proc measure(dir: string, meta: TorrentMetainfo, ports: seq[uint16],
             trace: bool): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let resources = newDiskResources(cacheBytes = 32 * mib)
  let client = newTorrentClient(meta, ClientConfig(
    downloadDir: dir, maxPeers: ports.len + 1, sharedListener: listener,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: true, diskHashWorkers: 2, diskQueueBytes: 32 * mib,
    sharedDisk: resources, bandwidthPercent: 100,
    enableRacing: true, maxRacersPerBlock: 3, raceSlowPeerSec: 5.0,
    enableOptimisticVerification: true, optimisticMinAgreePeers: 2, optimisticMinAgreeBlocks: 3))
  let running = client.start()
  try:
    let ready = await withTimeout(client.events.recv(), 5000)
    doAssert ready.kind == cekStarted and client.state == csDownloading
    let cpu = cpuTime()
    let started = getMonoTime()
    for port in ports:
      # Larger swarms enter in waves under the normal handshake limit.
      while client.halfOpenCount >= MaxHalfOpen:
        await cpsSleep(1)
      # The synthetic peers share one IP. Use the normal peer and wire
      # handling after admission, including BEP 10 request ceilings.
      let connected = await client.addPeer("127.0.0.1", port, bypassBackoff = true)
      doAssert connected
    var next = 0'i64
    var at25, at75, at90: int64
    var count25, count75: int
    while client.state == csDownloading:
      let evt = await client.events.recv()
      if evt.kind == cekError: raise newException(system.IOError, evt.errMsg)
      if evt.kind == cekPeerDisconnected and client.state == csDownloading:
        raise newException(system.IOError, "synthetic peer disconnected")
      if evt.kind != cekPieceVerified: continue
      let elapsed = (getMonoTime() - started).inMicroseconds
      let ms = elapsed div 1000
      let verified = client.pieceMgr.verifiedCount
      if at25 == 0 and verified * 4 >= meta.info.pieceCount:
        at25 = elapsed
        count25 = verified
      if at75 == 0 and verified * 4 >= meta.info.pieceCount * 3:
        at75 = elapsed
        count75 = verified
      if at90 == 0 and verified * 10 >= meta.info.pieceCount * 9: at90 = ms
      if trace and ms >= next:
        next = ms + 100
        for p in client.activePeers:
          let s = client.peerScheduling(p)
          echo "ms=", ms, " pieces=", verified, " port=", p.port,
            " pending=", s.pending, " target=", s.target, " response_ms=", s.responseMs,
            " Bps=", s.bytesPerSecond, " completed=", s.completed
    let us = (getMonoTime() - started).inMicroseconds
    let cpuMs = int((cpuTime() - cpu) * 1000)
    doAssert client.state == csSeeding and client.pieceMgr.verifiedCount == meta.info.pieceCount
    echo "verified=", meta.info.totalLength, " us=", us, " p90_ms=", at90,
      " cpu_ms=", cpuMs, " middle_us=", at75 - at25,
      " middle_bytes=", (count75 - count25) * meta.info.pieceLength, transferMetrics()
  finally:
    client.stop()
    await waitAllOrTimeout([running], 5000)
    listener.close()
    doAssert running.finished
    running.read()
    doAssert resources.diskResourceStats().pendingBytes == 0

if paramCount() < 3: quit("Run via benchmarks/swarm_transfer.py", 1)
let size = parseInt(paramStr(1)) * mib
let pieceSize = parseInt(paramStr(2)) * 1024
doAssert size in mib .. 1024 * mib and pieceSize in BlockSize .. 16 * mib
doAssert pieceSize mod BlockSize == 0 and size mod pieceSize == 0
var ports: seq[uint16]
for i in 3 .. paramCount():
  let port = parseInt(paramStr(i))
  doAssert port in 1 .. 65535
  ports.add(port.uint16)
let root = createTempDir("cps-swarm-", "")
let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 2)
try:
  let meta = prepare(size, pieceSize)
  let transfer = withTimeout(measure(root, meta, ports, existsEnv("CPS_SWARM_TRACE")), 120000)
  runCps(transfer)
  transfer.read()
  let f = open(root / fileName / fileName, fmRead)
  try:
    var data = newString(pieceSize)
    for i in 0 ..< size div pieceSize:
      doAssert f.readBuffer(addr data[0], pieceSize) == pieceSize and data == payload(i, pieceSize)
    doAssert f.endOfFile()
  finally: f.close()
finally:
  loop.shutdownMtRuntime()
  removeDir(root)
