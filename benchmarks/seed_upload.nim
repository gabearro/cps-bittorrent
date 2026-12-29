## nim c -d:release --threads:on --mm:atomicArc benchmarks/seed_upload.nim
## python3 benchmarks/seed_upload.py --bin benchmarks/seed_upload
## The listener is loopback-only. Generate a temporary torrent (default 16 MiB) with
## a unique ID in each block so the receivers can validate every reply.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/tempfiles
import ./transfer_metrics

const
  Local = "127.0.0.1"
  FileName = "seed-wire.bin"
  PieceBytes = 256 * 1024
  MiB = 1024 * 1024

doAssert paramCount() in 3 .. 4
let sizeMiB = if paramCount() == 4: parseInt(paramStr(4)) else: 16
doAssert sizeMiB in 2 .. 512 and sizeMiB mod 2 == 0
let count = sizeMiB * MiB div PieceBytes

proc fixture(root: string): TorrentMetainfo =
  createDir(root / FileName)
  let f = open(root / FileName / FileName, fmWrite)
  defer: f.close()
  var hashes = ""
  for part in 0 ..< count:
    var payload = newStringOfCap(PieceBytes)
    for j in 0 ..< (PieceBytes div BlockSize):
      payload.writeUint32BE(uint32(part * (PieceBytes div BlockSize) + j))
      payload.add(newString(BlockSize - 4))
    doAssert payload.len == PieceBytes
    for b in sha1mod.sha1(payload): hashes.add(char(b))
    f.write(payload)
  let info = bDict()
  info["length"] = bInt(int64(PieceBytes * count))
  info["piece length"] = bInt(PieceBytes)
  info["pieces"] = bStr(hashes)
  info["name"] = bStr(FileName)
  let torrent = bDict()
  torrent["info"] = info
  parseTorrent(encode(torrent))

proc decisionTrace(seed: TorrentClient): string =
  # Also build against revisions predating the decision snapshot.
  when declared(uploadScheduling):
    let d = seed.uploadScheduling()
    result = " sending=" & $d.sending & " pending=" & $d.pending &
      " idle=" & $d.idle & " waiting=" & $d.waiting & " untried=" & $d.untried &
      " returning=" & $d.returning & " deferred=" & $d.deferred &
      " target=" & $d.target & " chokes=" & $d.chokes & " unchokes=" & $d.unchokes &
      " limited=" & $d.rateLimited & " pressure=" & $d.queuePressure

proc serve(root: string, meta: TorrentMetainfo, peers, slots, capKiB: int): CpsVoidFuture {.cps.} =
  let listener = tcpListen(Local, 0)
  let resources = newDiskResources(cacheBytes = 8 * MiB)
  let cfg = ClientConfig(downloadDir: root, maxPeers: peers + 2, sharedListener: listener,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: true, diskHashWorkers: 2, diskQueueBytes: 8 * MiB, sharedDisk: resources,
    uploadBandwidth: capKiB * 1024, bandwidthPercent: 100, uploadSlots: slots)
  let seed = newTorrentClient(meta, cfg)
  let session = seed.start()
  try:
    let ready = await withTimeout(seed.events.recv(), 8000)
    doAssert ready.kind == cekStarted and seed.state == csSeeding
    doAssert seed.pieceMgr.verifiedCount == count
    let started = getMonoTime()
    let cpu = cpuTime()
    echo "READY ", listener.localPort, " ", meta.info.infoHashHex
    stdout.flushFile()
    for i in 0 ..< peers:
      let stream = await withTimeout(listener.accept(), 5000)
      let ep = stream.peerEndpoint()
      doAssert ep.ip == Local
      await lock(seed.mtx)
      try:
        seed.handleIncomingPeer(stream.AsyncStream, ep.ip, ep.port)
      finally:
        unlock(seed.mtx)
    var everFull = false
    var prev = ""
    var peak = 0
    var peakSlots = 0
    var lastRound = 0'u64
    while true:
      await cpsSleep(50)
      let ms = (getMonoTime() - started).inMilliseconds
      doAssert ms < 75_000
      var connected, interested, grants, slotsNow: int
      var ids, decision: string
      await lock(seed.mtx)
      try:
        connected = seed.connectedPeerCount
        grants = seed.unchokedPeerCount()
        slotsNow = seed.uploadSlotLimit()
        if seed.uploadRound != lastRound:
          lastRound = seed.uploadRound
          decision = seed.decisionTrace()
        for p in seed.activePeers:
          if p.peerInterested: inc interested
          if not p.amChoking: ids.add(char(p.remotePeerId[19]))
      finally:
        unlock(seed.mtx)
      doAssert grants <= slotsNow
      if decision.len > 0: echo "DECISION ", ms, decision
      peak = max(grants, peak)
      peakSlots = max(slotsNow, peakSlots)
      let state = $connected & "/" & $interested & "/" & $grants & "/" & $slotsNow & "/" & ids
      if state != prev:
        echo "TRACE ", ms, " ", state
        stdout.flushFile()
        prev = state
      if connected == peers and interested == peers: everFull = true
      if everFull and connected == 0: break
      doAssert seed.state == csSeeding
      doAssert everFull or ms < 3500
    doAssert everFull
    echo "DONE cpu_ms=", int((cpuTime() - cpu) * 1000), " peak_grants=", peak,
      " peak_slots=", peakSlots, " uploaded=", seed.pieceMgr.uploaded, transferMetrics()
    stdout.flushFile()
  finally:
    seed.stop()
    await waitAllOrTimeout([session], 5000)
    listener.close()
    doAssert session.finished
    session.read()
    doAssert resources.diskResourceStats().pendingBytes == 0

let n = parseInt(paramStr(1))
let slots = parseInt(paramStr(2))
let capKiB = parseInt(paramStr(3))
doAssert n in 2 .. 16 and slots in 0 .. 16 and capKiB in 0 .. 65536
let root = createTempDir("cps-seed-bench-", "")
let mt = initMtRuntime(numWorkers = 1, numBlockingThreads = 2)
try:
  let running = withTimeout(serve(root, fixture(root), n, slots, capKiB), 90000)
  runCps(running)
  running.read()
finally:
  shutdownMtRuntime(mt)
  removeDir(root)
