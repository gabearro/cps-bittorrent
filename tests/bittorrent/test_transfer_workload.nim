## Two downloads share one TCP listener and one bandwidth budget. The two
## scripted seeds accept only requests made on their own loopback connection.
## No tracker, discovery, router, external files or public network required.
import std/[os, tempfiles]
import cps/[runtime, eventloop, transform]
import cps/io/[tcp, streams, buffered, nat, timeouts]
import cps/concurrency/[channels, sync]
import cps/bittorrent/[client, ratelimit, peer, peer_protocol, pieces, metainfo,
                       extensions, mse, sha1, storage, utils]
when defined(testWorkloadMt):
  import cps/mt/mtruntime

const
  PieceLen = 2 * BlockSize
  Count = 48
  Movie = 32 * PieceLen
  Size = Count * PieceLen - 137  # Exercise a short final block and piece.
  Slots = 8
  Start = 4 * PieceLen + 123
  Seek = 24 * PieceLen + 213
  KiB = 1024

type
  Transfer = ref object
    client: TorrentClient
    data: string
    socket: AsyncStream
    reader: BufferedReader
    requests: seq[PeerMessage]
    sent: array[Count * 2, bool]
    sentBytes: int

proc fixture(root, name: string, id: int, listener: TcpListener,
             budget: BandwidthLimiter, disk: DiskResources): Transfer =
  result = Transfer(data: newString(Size))
  for i in 0 ..< Size:
    result.data[i] = char((id * 17 + i * 31 + (i shr 6) + (i div PieceLen) * 11) and 255)
  var info = TorrentInfo(name: name, pieceLength: PieceLen, totalLength: Size,
    files: @[FileEntry(path: "video", length: Movie),
             FileEntry(path: "other", length: Size - Movie)])
  for i in countup(0, Size - 1, PieceLen):
    for b in sha1(result.data[i ..< min(i + PieceLen, Size)]):
      info.pieces.add(char(b))
  info.infoHash = sha1(name & info.pieces)
  # A zero-initialized config leaves every discovery transport disabled.
  let cfg = ClientConfig(downloadDir: root, maxPeers: 2, sharedListener: listener,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: true, diskQueueBytes: PieceLen, diskHashWorkers: 2,
    sharedDisk: disk)
  result.client = newTorrentClient(TorrentMetainfo(info: info), cfg)
  result.client.configureFiles(@["sequential", "normal"])
  result.client.bandwidthLimiter = newTransferLimiter(budget, downloadBps = 1, weight = id)

proc nextCommand(t: Transfer): CpsFuture[PeerMessage] {.cps.} =
  while true:
    let header = await t.reader.readExact(4)
    let size = readUint32BE(header, 0).int
    if size == 0: continue
    doAssert size <= 4096
    let body = await t.reader.readExact(size)
    let msg = decodeMessage(body)
    if msg.id in {msgRequest, msgCancel}: return msg

proc openSource(t: Transfer, listener: TcpListener, id: byte): CpsVoidFuture {.cps.} =
  let started = await t.client.events.recv()
  doAssert started.kind == cekStarted and t.client.state == csDownloading
  await t.client.setPlaybackWindow(0, Start, 8 * PieceLen)
  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  let ep = incoming.peerEndpoint()
  t.client.handleIncomingPeer(incoming.AsyncStream, ep.ip, ep.port)
  t.socket = outgoing.AsyncStream
  t.reader = newBufferedReader(t.socket, 4096)
  var remote: array[20, byte]
  remote[0] = id
  await t.socket.write(encodeHandshake(t.client.metainfo.info.infoHash, remote))
  let reply = await t.reader.readExact(HandshakeLength)
  doAssert decodeHandshake(reply).peerId == t.client.peerId
  let ext = encodeExtHandshake(newExtensionRegistry(), reqq = Slots)
  await t.socket.write(encodeMessage(extendedMsg(ExtHandshakeId, ext)) &
    encodeMessage(haveAllMsg()) & encodeMessage(unchokeMsg()))
  while t.requests.len < Slots:
    let req = await t.nextCommand()
    doAssert req.id == msgRequest
    let n = t.requests.len
    if n < 6: doAssert req.reqIndex.int == Start div PieceLen + n div 2
    else: doAssert req.reqIndex.int >= Movie div PieceLen
    t.requests.add(req)

proc seekSource(t: Transfer): CpsVoidFuture {.cps.} =
  # A full pipeline must yield two slots on a discontinuous seek. Process
  # the real wire cancellations before sending anything from the old window.
  await t.client.setPlaybackWindow(0, Seek, 6 * PieceLen)
  for i in 0..1:
    let cancel = await t.nextCommand()
    doAssert cancel.id == msgCancel
    let previous = t.requests.pop()
    doAssert previous.reqIndex == cancel.reqIndex and previous.reqBegin == cancel.reqBegin
  for i in 0..1:
    let req = await t.nextCommand()
    doAssert req.id == msgRequest and req.reqIndex.int == Seek div PieceLen
    doAssert req.reqBegin.int == i * BlockSize
    t.requests.insert(req, i)
  doAssert t.requests.len == Slots

proc serve(t: Transfer, count: int): CpsVoidFuture {.cps.} =
  var left = count
  while left > 0:
    if t.requests.len == 0:
      let req = await t.nextCommand()
      doAssert req.id == msgRequest
      t.requests.add(req)
    let request = t.requests[0]
    t.requests.delete(0)
    let first = request.reqIndex.int * PieceLen + request.reqBegin.int
    let number = first div BlockSize
    doAssert first < Size and first mod BlockSize == 0 and not t.sent[number]
    let length = min(BlockSize, Size - first)
    doAssert request.reqLength.int == length
    let data = t.data[first ..< first + length]
    await t.socket.write(encodeMessage(pieceMsg(request.reqIndex, request.reqBegin, data)))
    t.sent[number] = true
    t.sentBytes += length
    dec left

proc deliverSecondBlock(t: Transfer): CpsVoidFuture {.cps.} =
  # A local bandwidth wait no longer supplies a network throughput
  # sample. Pace the scripted seed between the first two blocks so this
  # exercises the measured-depth branch on both event loop backends.
  while true:
    await lock(t.client.mtx)
    let received = t.client.payloadBytesReceived
    unlock(t.client.mtx)
    if received > 0: break
    await cpsSleep(3)
  await cpsSleep(325)
  await t.serve(1)

proc progress(t: Transfer, minimum: int): CpsVoidFuture {.cps.} =
  let tc = t.client
  while true:
    await lock(tc.mtx)
    let stats = tc.diskStats()
    let pending = tc.requestStats().pendingRequests
    let done = tc.pieceMgr.verifiedCount
    let phase = tc.state
    unlock(tc.mtx)
    doAssert phase in {csDownloading, csSeeding}
    doAssert stats.queueLimit == PieceLen and stats.queueBytes in 0..PieceLen
    doAssert stats.queueDepth in 0..1 and pending in 0..Slots
    if tc.config.sharedDisk != nil:
      doAssert tc.config.sharedDisk.diskResourceStats().pendingBytes in 0..PieceLen
    if done >= minimum and (minimum < Count or phase == csSeeding): break
    await cpsSleep(3)

proc checkPlayback(t: Transfer, offset, length: int): CpsVoidFuture {.cps.} =
  await lock(t.client.mtx)
  let window = t.client.playbackWindow()
  var measured = false
  for p in t.client.activePeers:
    if p.requestDepth > 0: measured = true
    doAssert t.client.requestTarget(p) <= Slots
  unlock(t.client.mtx)
  doAssert window.active and window.offset == offset and window.readyBytes >= length
  doAssert measured
  let bytes = await t.client.readPlayback(0, offset, length)
  doAssert bytes == t.data[offset ..< offset + length]

proc complete(t: Transfer): CpsVoidFuture {.cps.} =
  await t.progress(Count)
  let tc = t.client
  await lock(tc.mtx)
  let stats = tc.diskStats()
  let checks = tc.recentVerifications(Count)
  let received = tc.payloadBytesReceived
  let waiting = tc.requestStats().pendingRequests
  let complete = tc.wantedComplete and tc.pieceMgr.isComplete
  unlock(tc.mtx)
  doAssert complete and t.sentBytes == Size and received == Size and waiting == 0
  doAssert stats.writeBatches > 0 and stats.queueBytes == 0 and stats.queueDepth == 0
  doAssert checks.len == Count
  var seen: array[Count, bool]
  for check in checks:
    doAssert check.valid and not seen[check.pieceIndex]
    seen[check.pieceIndex] = true

proc checkFiles(t: Transfer, root: string) =
  let folder = root / t.client.metainfo.info.name
  let files = readFile(folder / "video") & readFile(folder / "other")
  doAssert files == t.data
  for i in 0..<Count:
    let hash = sha1(files[i * PieceLen ..< min(Size, (i + 1) * PieceLen)])
    for k in 0..<20:
      doAssert hash[k] == byte(t.client.metainfo.info.pieces[i * 20 + k])

proc workload(root: string): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let shared = newBandwidthLimiter(downloadBps = 1, percent = 100)
  # Retain coverage of the unshared pipeline on the single-threaded loop.
  var disk: DiskResources
  when defined(testWorkloadMt):
    disk = newDiskResources(pendingBytes = PieceLen)
  let a = fixture(root, "first", 1, listener, shared, disk)
  let b = fixture(root, "second", 2, listener, shared, disk)
  let runningA = a.client.start()
  let runningB = b.client.start()
  try:
    await a.openSource(listener, 1)
    await b.openSource(listener, 2)
    await a.seekSource()
    let localA = a.client.bandwidthLimiter
    let localB = b.client.bandwidthLimiter
    # One byte/s permits the handshake burst but cannot admit a complete
    # block. Wake A locally, then globally. B remains independently limited.
    await a.serve(1)
    await b.serve(1)
    localA.updateLimits(downloadBps = 64 * KiB)
    await cpsSleep(20)
    doAssert a.client.payloadBytesReceived == 0 and b.client.payloadBytesReceived == 0
    shared.updateLimits(downloadBps = 128 * KiB)
    await a.deliverSecondBlock()
    await a.progress(1)
    doAssert b.client.payloadBytesReceived == 0
    await a.checkPlayback(Seek, 4096)
    localB.updateLimits(downloadBps = 96 * KiB)
    shared.updateLimits(downloadBps = 256 * KiB)
    await b.deliverSecondBlock()
    await a.serve(Slots - 2)
    await b.serve(Slots - 2)
    await a.progress(4)
    await b.progress(4)
    await b.checkPlayback(Start, PieceLen + 1024)
    # B's fourth committed piece must belong to the background file,
    # despite the movie's explicit sequential priority.
    var other = false
    for pi in Movie div PieceLen ..< Count:
      if b.client.pieceMgr.pieces[pi].state == psVerified: other = true
    doAssert other
    await a.client.clearPlaybackWindow()
    shared.updateLimits(downloadBps = 1)
    localA.updateLimits(downloadBps = -1)
    localB.updateLimits(downloadBps = -1)
    let servingA = a.serve(Count * 2 - Slots)
    let servingB = b.serve(Count * 2 - Slots)
    await cpsSleep(20)
    doAssert a.client.state == csDownloading and b.client.state == csDownloading
    localA.setTransferWeight(3)
    localB.setTransferWeight(1)
    shared.updateLimits(downloadBps = 2 * 1024 * KiB)
    await a.progress(8)
    await b.progress(8)
    shared.updateLimits(downloadBps = -1)
    await servingA
    await servingB
    await a.complete()
    await b.complete()
  finally:
    a.client.stop()
    b.client.stop()
    if a.socket != nil: a.socket.close()
    if b.socket != nil: b.socket.close()
    await waitAllOrTimeout([runningA, runningB], 5000)
    listener.close()
    doAssert runningA.finished and runningB.finished
    runningA.read()
    runningB.read()
  a.checkFiles(root)
  b.checkFiles(root)
  if disk != nil:
    let stats = disk.diskResourceStats()
    doAssert stats.pendingLimit == PieceLen
    doAssert stats.pendingBytes == 0 and stats.pendingWaiters == 0

when defined(testWorkloadMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
else:
  discard getEventLoop()
let root = createTempDir("cps-workload-", "")
try:
  let operation = withTimeout(workload(root), 15000)
  runCps(operation)
  operation.read()
  echo "PASS: two loopback transfers, live budgets, playback seek, background progress and verified files"
finally:
  when defined(testWorkloadMt): shutdownMtRuntime(loop)
  removeDir(root)
