## End-to-end local TCP transfer, including piece requests, disk I/O, hash
## checks and peer messages on the same single CPS worker as the app.
## Both listeners bind to loopback. No trackers, discovery or port mapping.
## Pass the payload size in MiB (1 to 1024, default 64). Add --pipeline
## to use the app's two hash workers and write queue on both ends. The scratch
## directory must have room for both the original and the downloaded file.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[monotimes, tempfiles]

const pieceSize = 256 * 1024
const mib = 1024 * 1024
const fileName = "payload.bin"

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

proc makeClient(folder: string, meta: TorrentMetainfo, socket: TcpListener, pipeline: bool): TorrentClient =
  let cfg = ClientConfig(downloadDir: folder, maxPeers: 2, sharedListener: socket,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: pipeline, diskHashWorkers: 2, diskQueueBytes: 32 * mib,
    bandwidthPercent: 100)
  newTorrentClient(meta, cfg)

proc measure(root: string, meta: TorrentMetainfo, pipeline: bool): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let other = tcpListen("127.0.0.1", 0)
  let seed = makeClient(root / "seed", meta, server, pipeline)
  let peer = makeClient(root / "download", meta, other, pipeline)
  let seeding = seed.start()
  let downloading = peer.start()
  try:
    let s = await withTimeout(seed.events.recv(), 5000)
    let p = await withTimeout(peer.events.recv(), 5000)
    doAssert s.kind == cekStarted and p.kind == cekStarted
    doAssert seed.state == csSeeding and peer.state == csDownloading
    let start = getMonoTime()
    let accepted = server.accept()
    let connected = await peer.addPeer("127.0.0.1", server.localPort().uint16)
    doAssert connected
    let incoming = await withTimeout(accepted, 3000)
    let ep = incoming.peerEndpoint()
    seed.handleIncomingPeer(incoming.AsyncStream, ep.ip, ep.port)
    while peer.state == csDownloading:
      let evt = await withTimeout(peer.events.recv(), 5000)
      if evt.kind == cekError: raise newException(system.IOError, evt.errMsg)
      if evt.kind == cekPeerDisconnected or (getMonoTime() - start).inSeconds >= 60:
        raise newException(system.IOError, "transfer stopped at " & $peer.pieceMgr.verifiedCount & " pieces")
    let us = (getMonoTime() - start).inMicroseconds
    let info = meta.info
    doAssert peer.state == csSeeding and peer.pieceMgr.verifiedCount == info.pieceCount
    doAssert peer.payloadBytesReceived == info.totalLength
    echo info.totalLength div mib, " MiB, ", info.pieceCount, " pieces, ", us,
      " us, ", (info.totalLength.float * 1e6 / (us.float * mib)).formatFloat(ffDecimal, 2), " MiB/s"
    if pipeline:
      let disk = peer.diskStats()
      let source = seed.diskStats()
      echo disk.writeBatches, " write batches, ", source.cacheHits, " upload cache hits, ",
        source.cacheMisses, " misses, ", disk.waitMs.formatFloat(ffDecimal, 2), " ms hash queue wait (smoothed)"
  finally:
    seed.stop()
    peer.stop()
    await waitAllOrTimeout([seeding, downloading], 5000)
    server.close()
    other.close()
    doAssert seeding.finished and downloading.finished
    seeding.read()
    downloading.read()

let pipeline = paramCount() > 0 and paramStr(paramCount()) == "--pipeline"
if paramCount() - ord(pipeline) > 1: quit("Usage: loopback_transfer [MiB] [--pipeline]", 1)
let size = if paramCount() == ord(pipeline): 64 else: parseInt(paramStr(1))
doAssert size in 1 .. 1024
let root = createTempDir("cps-tcp-", "")
let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 2)
try:
  let meta = prepare(root / "seed", size * (mib div pieceSize))
  let transfer = withTimeout(measure(root, meta, pipeline), 75_000)
  runCps(transfer)
  transfer.read()
  checkFiles(root / "download", meta.info.pieceCount)
  echo "Payload verified byte for byte"
finally:
  loop.shutdownMtRuntime()
  removeDir(root)
