## Exercise client lifecycle and storage with isolated data and loopback sockets.
## All discovery services are disabled. The listener and NAT manager are shared
## fixtures so startup never probes the network or a real gateway.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[tempfiles, options]
import cps/io/buffered

proc checked(future: CpsVoidFuture) =
  let timed = withTimeout(future, 5000)
  runCps(timed)
  timed.read()

proc fixture(root: string, listener: TcpListener): TorrentClient =
  let config = ClientConfig(downloadDir: root, sharedListener: listener,
                            sharedNatMgr: newNatManager(), maxPeers: 4)
  var info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
                         files: @[FileEntry(path: "data", length: 4)])
  for b in sha1mod.sha1("good"): info.pieces.add(char(b))
  newTorrentClient(TorrentMetainfo(info: info), config)

proc checkStopped(tc: TorrentClient) =
  doAssert tc.state == csStopped
  tc.stop()
  doAssert tc.state == csStopped
  var count = 0
  while true:
    let sample = tc.events.tryRecv()
    if sample.isNone: break
    if sample.get.kind == cekStopped: inc count
  doAssert count == 1

proc idleStop(root: string, listener: TcpListener) =
  let tc = fixture(root, listener)
  tc.stop()
  checkStopped(tc)

proc startupFailure(root: string, listener: TcpListener) =
  let tc = fixture(root, listener)
  writeFile(root / "demo", "existing data")
  let future = tc.start()
  var failed = false
  try:
    checked(future)
  except CatchableError as e:
    # The MT runtime forwards a copied worker error with its original message.
    failed = future.hasError and "demo" in e.msg
  doAssert failed
  doAssert not tc.initialCheckComplete
  let err = tc.events.tryRecv()
  doAssert err.isSome and err.get.kind == cekError and err.get.errMsg.len > 0
  checkStopped(tc)
  doAssert readFile(root / "demo") == "existing data"
  removeFile(root / "demo")

proc replacedFile(root: string, listener: TcpListener) =
  let tc = fixture(root, listener)
  let dir = root / "demo"
  let path = dir / "data"
  createDir(dir)
  writeFile(path, "good")
  tc.storageMgr = newStorageManager(tc.metainfo.info, dir)
  tc.storageMgr.openFiles()
  try:
    checked(tc.recheckAllPieces())
    doAssert tc.pieceMgr.verifiedCount == 1
    moveFile(path, path & ".old")
    writeFile(path, "oops")
    checked(tc.recheckAllPieces())
    doAssert tc.pieceMgr.verifiedCount == 0
    tc.storageMgr.writePiece(0, "good")
    doAssert readFile(path) == "good"
    removeFile(path)
    checked(tc.recheckAllPieces())
    doAssert tc.pieceMgr.verifiedCount == 0
    tc.storageMgr.writePiece(0, "good")
    doAssert readFile(path) == "good"
  finally:
    tc.storageMgr.closeFiles()

proc seedOriginal(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let destination = root / "original-source"
  let path = destination / "demo" / "data"
  createDir(path.parentDir)
  writeFile(path, "good")
  let tc = fixture(destination, listener)
  tc.config.seedSource = sskFolder
  tc.config.enableDiskPipeline = true
  tc.config.resumeDir = root / "no-checkpoint"
  let running = tc.start()
  let started = await tc.events.recv()
  if started.kind != cekStarted or tc.state != csSeeding or tc.pieceMgr.verifiedCount != 1:
    raise newException(ValueError, "original did not verify for seeding")
  writeFile(path, "edit")
  let scan = tc.recheckAllPieces()
  await waitAll(scan)
  if not scan.hasError:
    raise newException(ValueError, "changed original was accepted")
  await waitAll(running)
  if not running.hasError or tc.state != csStopped or tc.storageFailure == nil or
      readFile(path) != "edit" or dirExists(tc.config.resumeDir):
    raise newException(ValueError, "failed source recheck did not stop safely")
  echo "PASS: a changed read-only seed stops on recheck without repairs or resume state"

proc cleanResume(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let destination = root / "resume-data"
  let path = destination / "demo" / "data"
  createDir(path.parentDir)
  writeFile(path, "good")
  for attempt in 0 .. 2:
    let tc = fixture(destination, listener)
    tc.config.resumeDir = root / "resume-cache"
    let running = tc.start()
    let started = await tc.events.recv()
    doAssert started.kind == cekStarted
    doAssert tc.initialCheckComplete
    doAssert tc.pieceMgr.verifiedCount == (if attempt < 2: 1 else: 0)
    let stats = tc.storageMgr.resumeStats()
    doAssert stats.hits == (if attempt == 0: 0 else: 1)
    doAssert stats.bytesHashed == (if attempt == 0: 4 else: 0)
    if attempt == 1:
      writeFile(path, "oops")
      await tc.recheckAllPieces()
      doAssert tc.pieceMgr.verifiedCount == 0
      doAssert tc.storageMgr.resumeStats().bytesHashed == 4
    tc.stop()
    await running
    checkStopped(tc)
    doAssert tc.storageMgr.resumeStats().checkpointSaved
  echo "PASS: clean stop saves the actual verified map and recheck overrides it"

# Keep the queued operations and mutex handoff on the same CPS worker.
# An external caller could dispatch each operation to a different worker.
proc stopDuringStartup(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let tc = fixture(root, listener)
  createDir(root / "demo")
  await lock(tc.mtx)
  let future = tc.start()
  tc.stop()
  unlock(tc.mtx)
  await future
  checkStopped(tc)
  doAssert not tc.initialCheckComplete

proc cancelledWaiters(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let tc = fixture(root, listener)
  tc.storageMgr = newStorageManager(tc.metainfo.info, root / "demo")
  tc.storageMgr.openFiles()
  await lock(tc.mtx)
  let check = tc.recheckAllPieces()
  check.cancel()
  let priority = tc.setFilePriority(0, "high")
  priority.cancel()
  unlock(tc.mtx)
  await lock(tc.mtx)
  unlock(tc.mtx)
  tc.storageMgr.closeFiles()

  let active = fixture(root, listener)
  let future = active.start()
  let started = await withTimeout(active.events.recv(), 2000)
  doAssert started.kind == cekStarted
  doAssert active.initialCheckComplete
  future.cancel()
  let stopped = await withTimeout(active.events.recv(), 2000)
  doAssert stopped.kind == cekStopped and active.state == csStopped
  doAssert active.initialCheckComplete

proc interruptedScan(root: string) =
  # A GUI stop can land between file creations or piece checks on a worker.
  let dir = root / "interrupted"
  let info = TorrentInfo(name: "pair", totalLength: 2, pieceLength: 1,
    pieces: newString(40), files: @[FileEntry(path: "a", length: 1),
                                   FileEntry(path: "b", length: 1)])
  var checks = 0
  proc afterFirst(): bool {.gcsafe.} =
    inc checks
    checks > 1

  let sm = newStorageManager(info, dir)
  sm.openFiles(afterFirst)
  doAssert fileExists(dir / "a") and not fileExists(dir / "b")
  var closed = false
  try:
    discard sm.readPiece(0, 1)
  except StorageError:
    closed = true
  doAssert closed
  sm.openFiles()
  try:
    checks = 0
    doAssert sm.verifyExistingFiles(info, afterFirst).len == 0
    doAssert checks == 2 and sm.verifyExistingFiles(info).len == 2
  finally:
    sm.closeFiles()

proc manyFiles(root: string) =
  # Force multiple handle evictions across piece and empty-file boundaries.
  var info = TorrentInfo(name: "many", totalLength: 255, pieceLength: 255,
                         pieces: newString(20))
  for i in 0 ..< 255:
    info.files.add FileEntry(path: $i & ".bin", length: 1)
    info.files.add FileEntry(path: $i & ".empty", length: 0)
  let sm = newStorageManager(info, root / "many")
  sm.openFiles()
  try:
    let data = repeat('a', 255)
    sm.writePiece(0, data)
    doAssert sm.readPiece(0, 255) == data
  finally:
    sm.closeFiles()

proc selectiveStorage(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let config = ClientConfig(downloadDir: root, sharedListener: listener,
                            sharedNatMgr: newNatManager(), maxPeers: 4)
  var info = TorrentInfo(name: "partial", totalLength: 16, pieceLength: 4,
    files: @[FileEntry(path: "wanted", length: 3), FileEntry(path: "boundary", length: 9),
             FileEntry(path: "other", length: 4), FileEntry(path: "empty", length: 0),
             FileEntry(path: "other-empty", length: 0)])
  for chunk in ["abcd", "efgh", "ijkl", "mnop"]:
    for b in sha1mod.sha1(chunk): info.pieces.add(char(b))
  let tc = newTorrentClient(TorrentMetainfo(info: info), config)
  tc.configureFiles(@["normal", "skip", "skip", "skip", "skip"])
  let dir = root / "partial"
  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted and tc.wantedBytes == 4
  doAssert fileExists(dir / "wanted") and not fileExists(dir / "boundary")
  doAssert not fileExists(dir / "other") and not fileExists(dir / "empty")
  tc.storageMgr.writePiece(0, "abcd")
  doAssert readFile(dir / "wanted") == "abc" and not fileExists(dir / "boundary")
  doAssert tc.storageMgr.readBlock(0, 2, 2) == "cd"
  await tc.recheckAllPieces()
  doAssert tc.wantedComplete and tc.pieceMgr.verifiedCount == 1
  doAssert not fileExists(dir / "other")
  await tc.setFilePriority(3, "normal")
  doAssert fileExists(dir / "empty") and not fileExists(dir / "other-empty")
  await tc.setFilePriorities(@["normal", "normal", "normal", "normal", "high"])
  doAssert fileExists(dir / "other-empty")
  doAssert readFile(dir / "boundary") == "d"
  tc.storageMgr.writePiece(1, "efgh")
  tc.storageMgr.writePiece(2, "ijkl")
  tc.storageMgr.writePiece(3, "mnop")
  await tc.recheckAllPieces()
  doAssert tc.wantedComplete and tc.pieceMgr.verifiedCount == 4
  doAssert readFile(dir / "boundary") == "defghijkl" and readFile(dir / "other") == "mnop"
  # A promoted file may have disappeared while skipped. Only its three
  # pieces should be revoked, and the empty file still needs to exist.
  await tc.setFilePriority(1, "skip")
  removeFile(dir / "boundary")
  removeFile(dir / "empty")
  await tc.setFilePriority(1, "normal")
  doAssert tc.state == csDownloading and tc.pieceMgr.verifiedCount == 1
  doAssert not tc.wantedComplete and tc.wantedBytesRemaining == 12
  for i, piece in ["abcd", "efgh", "ijkl"]:
    tc.storageMgr.writePiece(i, piece)
  await tc.recheckAllPieces()
  doAssert fileExists(dir / "empty") and tc.wantedComplete
  doAssert tc.pieceMgr.verifiedCount == 4 and tc.state == csSeeding
  tc.stop()
  await running
  # Restore an empty selection and still discover existing, verified data.
  let resumed = newTorrentClient(TorrentMetainfo(info: info), config)
  resumed.configureFiles(@["skip", "skip", "skip", "skip", "skip"])
  let second = resumed.start()
  let restored = await resumed.events.recv()
  doAssert restored.kind == cekStarted and resumed.pieceMgr.verifiedCount == 4
  resumed.stop()
  await second
  echo "PASS: shared bytes survive selection changes, missing promoted files invalidate only affected pieces"

proc peerShutdown(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let tc = fixture(root, listener)
  let future = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted
  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  tc.handleIncomingPeer(incoming.AsyncStream, "127.0.0.1", 5500)
  doAssert tc.halfOpenCount == 1
  tc.stop()
  await future
  doAssert incoming.closed
  doAssert tc.halfOpenCount == 0 and tc.peers.len == 0
  doAssert listener.localPort > 0
  outgoing.close()
  checkStopped(tc)

proc peerInboxShutdown(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let tc = fixture(root, listener)
  let magnet = newMagnetClient(tc.metainfo.info.infoHash, @[], config = tc.config)
  let capacity = tc.peerEvents.capacity
  doAssert capacity > 0 and magnet.peerEvents.capacity == capacity
  for i in 0 ..< capacity:
    doAssert magnet.peerEvents.trySend(PeerEvent(kind: pekHave, haveIndex: i.uint32))
  doAssert magnet.peerEvents.isFull
  magnet.stop()
  doAssert magnet.peerEvents.isClosed and magnet.peerEvents.isEmpty
  checkStopped(magnet)

  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted
  await lock(tc.mtx)
  try:
    # Simulate a commit which owns the mutex. Let the consumer dequeue
    # one event and block at the mutex before filling the whole inbox.
    await tc.peerEvents.send(PeerEvent(kind: pekInterested))
    while not tc.peerEvents.isEmpty: await cpsYield()
    for i in 0 ..< capacity:
      doAssert tc.peerEvents.trySend(PeerEvent(kind: pekBlock,
        blockIndex: i.uint32, blockData: repeat('b', BlockSize)))
    let parked = tc.peerEvents.send(PeerEvent(kind: pekBlock, blockData: "tail"))
    doAssert tc.peerEvents.isFull and not parked.finished
    tc.stop()
    doAssert parked.hasError and parked.getError() of ChannelClosed
    doAssert tc.peerEvents.isClosed and tc.peerEvents.isEmpty
  finally:
    unlock(tc.mtx)
  await running
  checkStopped(tc)
  echo "PASS: stopped torrent and magnet clients release buffered peer events"

proc uploadAccounting(root: string, listener: TcpListener): CpsVoidFuture {.cps.} =
  let tc = fixture(root / "seed", listener)
  let dir = tc.config.downloadDir / "demo"
  createDir(dir)
  writeFile(dir / "data", "good")
  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted and tc.state == csSeeding

  # A block still in an outgoing command queue is not an upload.
  let queued = newPeerConn("127.0.0.1", 5502, tc.metainfo.info.infoHash, tc.peerId,
                           tc.peerEvents)
  queued.state = psActive
  queued.amChoking = false
  let key = peerKey(queued.ip, queued.port)
  await lock(tc.mtx)
  tc.setPeer(key, queued)
  await tc.handlePeerEvent(PeerEvent(kind: pekRequest, peerAddr: key, reqLength: 4))
  doAssert queued.commands.tryRecv().get().id == msgPiece
  doAssert tc.pieceMgr.uploaded == 0
  tc.delPeer(key)
  queued.retirePeer()
  unlock(tc.mtx)

  # A real peer negotiates BEP 6 for a one-piece torrent, then requests data.
  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  tc.handleIncomingPeer(incoming.AsyncStream, "127.0.0.1", 5501)
  let stream = outgoing.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await stream.write(encodeHandshake(tc.metainfo.info.infoHash,
    default(array[20, byte]), supportExtensions = false))
  let handshake = await reader.readExact(HandshakeLength)
  doAssert decodeHandshake(handshake).peerId == tc.peerId
  var allowed = false
  while true:
    let length = await reader.readExact(4)
    let payload = await reader.readExact(readUint32BE(length, 0).int)
    let msg = decodeMessage(payload)
    if msg.id == msgAllowedFast: allowed = msg.fastPieceIndex == 0
    if msg.id == msgUnchoke: break
  doAssert allowed
  while true:
    let evt = await tc.events.recv()
    if evt.kind == cekProgress and evt.uploadRate > 0:
      doAssert evt.payloadUploadRate == 0 and evt.payloadDownloadRate == 0
      break
  await stream.write(encodeMessage(requestMsg(0, 0, 4)))
  let length = await reader.readExact(4)
  let payload = await reader.readExact(readUint32BE(length, 0).int)
  let msg = decodeMessage(payload)
  doAssert msg.id == msgPiece and msg.blockData == "good"
  while true:
    let evt = await tc.events.recv()
    if evt.kind == cekProgress and evt.payloadUploadRate > 0:
      doAssert evt.uploadRate > evt.payloadUploadRate
      doAssert tc.pieceMgr.uploaded == 4
      break
  tc.stop()
  await running
  stream.close()
  checkStopped(tc)

proc webSeedTransfer(root: string, listener: TcpListener, serve: bool): CpsVoidFuture {.cps.} =
  let tc = fixture(root, listener)
  tc.config.enableWebSeed = true
  tc.webSeeds.add(newWebSeed("http://127.0.0.1:" & $listener.localPort & "/demo"))
  let running = tc.start()
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  try:
    let reader = newBufferedReader(stream, 4096)
    let request = await reader.readLine("\r\n")
    doAssert request.startsWith("GET ")
    while true:
      let header = await reader.readLine("\r\n")
      if header.len == 0: break
    if serve:
      await stream.write("HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\n\r\ngood")
      while true:
        let evt = await tc.events.recv()
        if evt.kind == cekProgress and evt.payloadDownloadRate > 0:
          doAssert evt.payloadUploadRate == 0 and tc.webSeedBytes == 4
          break
    # With the response held open, stopping must still close the client
    # socket immediately while the HTTP worker is waiting for its first byte.
    tc.stop()
    await running
    let eof = await withTimeout(stream.read(1), 1000)
    doAssert eof.len == 0 and tc.webSeedFailures == 0
    checkStopped(tc)
  finally:
    stream.close()

when defined(testLifecycleMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
let root = createTempDir("bt-lifecycle-", "")
let listener = tcpListen("127.0.0.1", 0)
try:
  idleStop(root, listener)
  startupFailure(root, listener)
  checked(seedOriginal(root, listener))
  replacedFile(root, listener)
  checked(cleanResume(root, listener))
  checked(stopDuringStartup(root, listener))
  checked(cancelledWaiters(root, listener))
  interruptedScan(root)
  manyFiles(root)
  checked(selectiveStorage(root, listener))
  checked(peerShutdown(root, listener))
  checked(peerInboxShutdown(root / "inbox", listener))
  checked(webSeedTransfer(root / "http-stop", listener, false))
  checked(webSeedTransfer(root / "http-data", listener, true))
  doAssert generateAllowedFastSet(default(array[20, byte]), "127.0.0.1", 0).len == 0
  checked(uploadAccounting(root, listener))
  echo "PASS: lifecycle, disk scans, peer and HTTP shutdown, BEP 6 and payload accounting"
finally:
  listener.close()
  when defined(testLifecycleMt): shutdownMtRuntime(loop)
  removeDir(root)
