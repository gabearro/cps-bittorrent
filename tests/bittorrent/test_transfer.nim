## Exercise the same private scheduling and commit paths as the client loops.
## All sockets are loopback-only. No swarm, tracker, NAT or user files.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/[tempfiles, options]

proc fixture(payload: string, length: int, dir: string): TorrentClient =
  var info = TorrentInfo(name: "demo", totalLength: payload.len, pieceLength: length,
    files: @[FileEntry(path: "a", length: length), FileEntry(path: "b", length: payload.len - length)])
  for i in countup(0, payload.high, length):
    for b in sha1mod.sha1(payload[i ..< min(payload.len, i+length)]):
      info.pieces.add(char(b))
  result = newTorrentClient(TorrentMetainfo(info: info))
  result.storageMgr = newStorageManager(info, dir)
  result.storageMgr.openFiles()
  result.state = csDownloading

proc testPeer(tc: TorrentClient): PeerConn =
  result = newPeerConn("127.0.0.1", 5001, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  result.state = psActive
  result.peerChoking = false
  result.peerBitfield = @[0xff'u8]
  result.extensions.reqq = 2
  tc.setPeer(peerKey(result.ip, result.port), result)

proc deliver(tc: TorrentClient, p: PeerConn, pi, offset: int, data: string): CpsVoidFuture {.cps.} =
  await lock(tc.mtx)
  await tc.handlePeerEvent(PeerEvent(kind: pekBlock, peerAddr: peerKey(p.ip, p.port),
    blockIndex: uint32(pi), blockBegin: uint32(offset), blockData: data))
  unlock(tc.mtx)

proc expectRequest(reader: BufferedReader, path: string, size: int,
                   start: int = 0, host: string = ""): CpsVoidFuture {.cps.} =
  let request = await reader.readLine("\r\n")
  doAssert request == "GET /" & path & " HTTP/1.1"
  var rangeSeen = false
  var hostSeen = false
  while true:
    let header = await reader.readLine("\r\n")
    if header == "": break
    if header == "Range: bytes=" & $start & "-" & $(start + size - 1): rangeSeen = true
    if header == "Host: " & host: hostSeen = true
  doAssert rangeSeen and (host.len == 0 or hostSeen)

proc replyRange(stream: AsyncStream, reader: BufferedReader, path, data: string,
                last: bool, start: int = 0): CpsVoidFuture {.cps.} =
  await expectRequest(reader, path, data.len, start)
  let connection = if last: "close" else: "keep-alive"
  await stream.write("HTTP/1.1 206 Partial Content\r\nConnection: " & connection &
    "\r\nContent-Length: " & $data.len & "\r\n\r\n" & data)

proc serveRange(listener: TcpListener, data: string, tail: string = ""): CpsVoidFuture {.cps.} =
  let conn = await listener.accept()
  let stream = conn.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await replyRange(stream, reader, "a", data, tail.len == 0)
  if tail.len > 0:
    await replyRange(stream, reader, "b", tail, true)
  stream.close()

proc testSharedPiece(dir: string): CpsFuture[bool] {.cps.} =
  # Two files in one piece must use two ranges over one persistent connection.
  var info = TorrentInfo(name: "split", totalLength: 7, pieceLength: 8,
    files: @[FileEntry(path: "a", length: 3), FileEntry(path: "b", length: 4)])
  for b in sha1mod.sha1("abcdefg"): info.pieces.add(char(b))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.storageMgr = newStorageManager(info, dir)
  tc.storageMgr.openFiles()
  tc.configureFiles(@["skip", "high"])
  tc.state = csDownloading
  doAssert tc.selectedPiecesMask == @[true] and tc.highPriorityPiecesMask == @[true]
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  let badServer = serveRange(listener, "abc", "xxxx")
  let bad = await tc.downloadWebPiece(ws)
  await badServer
  doAssert not bad and ws.failCount == 1 and tc.pieceMgr.downloaded == 0
  doAssert tc.pieceMgr.getNeededBlocks(0).len == 1
  let server = serveRange(listener, "abc", "defg")
  let ok = await tc.downloadWebPiece(ws)
  await server
  listener.close()
  doAssert ok and ws.failCount == 0 and tc.state == csSeeding
  doAssert readFile(dir / "a") == "abc" and readFile(dir / "b") == "defg"
  tc.storageMgr.closeFiles()
  return true

proc testTransfer(dir: string): CpsFuture[bool] {.cps.} =
  let chunk = repeat('a', BlockSize * 2)
  let tc = fixture(chunk & "tail", chunk.len, dir)
  let pm = tc.pieceMgr
  tc.state = csIdle
  tc.configureFiles(@["skip", "sequential"])
  doAssert tc.selectedPiecesMask == @[false, true]
  doAssert tc.sequentialPiecesMask == @[false, true]
  tc.configureFiles(@["normal", "normal"])
  tc.state = csDownloading
  let p = tc.testPeer()
  await tc.setFilePriority(0, "sequential")
  doAssert p.activeRequests == @[(0, 0), (0, BlockSize)]
  doAssert p.pendingRequests == 2
  await tc.setFilePriority(0, "skip")
  doAssert p.activeRequests == @[(1, 0)]
  doAssert pm.getNeededBlocks(0).len == 2
  doAssert pm.raceTracker.raced.len == 1
  await tc.deliver(p, 1, 0, "bad!")
  doAssert pm.verifiedCount == 0 and pm.downloaded == 0
  doAssert p.activeRequests == @[(1, 0)]
  await tc.deliver(p, 1, 0, "tail")
  doAssert readFile(dir / "b") == "tail"
  doAssert pm.verifiedCount == 1 and pm.downloaded == 4
  doAssert pm.bytesRemaining == chunk.len and pm.progress == 4.0 / (chunk.len + 4).float
  p.peerChoking = true
  p.suggestedPieces = @[0]
  p.allowedFastSet = @[1'u32]
  await tc.setFilePriority(0, "normal")
  doAssert p.pendingRequests == 0
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  let server = serveRange(listener, chunk)
  let ok = await tc.downloadWebPiece(ws)
  doAssert ok, ws.lastError
  await server
  listener.close()
  doAssert tc.state == csSeeding and pm.verifiedCount == 2
  doAssert readFile(dir / "a") == chunk
  doAssert pm.pieces[0].data.len == 0 and tc.webSeedBytes == chunk.len
  doAssert tc.payloadBytesReceived == chunk.len + 8 # includes the rejected hash
  tc.storageMgr.writePiece(1, "oops")
  await tc.recheckAllPieces()
  doAssert tc.state == csDownloading
  doAssert pm.verifiedCount == 1 and pm.downloaded == chunk.len
  doAssert pm.pieces[0].state == psVerified and pm.pieces[1].state == psEmpty
  doAssert p.activeRequests == @[(1, 0)]
  tc.storageMgr.writePiece(1, "tail")
  await tc.recheckAllPieces()
  doAssert tc.state == csSeeding and pm.downloaded == chunk.len + 4
  doAssert tc.payloadBytesReceived == chunk.len + 8
  doAssert p.pendingRequests == 0 and pm.raceTracker.raced.len == 0
  tc.storageMgr.closeFiles()
  return true

proc testStorageFailure(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("dataabcd", 4, dir)
  let peer = tc.testPeer()
  tc.requestBlocks(peer)
  tc.storageMgr.closeFiles()
  await tc.deliver(peer, 0, 0, "data")
  doAssert tc.state == csStopping and tc.stopSignal.finished
  doAssert tc.pieceMgr.pieces[0].state == psEmpty and tc.pieceMgr.downloaded == 0
  doAssert tc.pieceMgr.verifiedCount == 0
  doAssert tc.storageFailure != nil and "Could not store piece 0" in tc.storageFailure.msg
  doAssert (0, 0) notin peer.activeRequests
  return true

proc testReadFailure(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("dataabcd", 4, dir)
  tc.storageMgr.writePiece(0, "data")
  tc.storageMgr.writePiece(1, "abcd")
  await tc.recheckAllPieces()
  doAssert tc.state == csSeeding
  let peer = tc.testPeer()
  peer.amChoking = false
  peer.peerSupportsFastExt = true
  # A verified file becomes shorter while seeding.
  tc.storageMgr.closeFiles()
  writeFile(dir / "a", "da")
  tc.storageMgr.openFiles()
  await lock(tc.mtx)
  try:
    await tc.handlePeerEvent(PeerEvent(kind: pekRequest,
      peerAddr: peerKey(peer.ip, peer.port), reqIndex: 0, reqLength: 4))
  finally:
    unlock(tc.mtx)
  doAssert tc.state == csStopping and tc.stopSignal.finished
  doAssert tc.storageFailure != nil and "read verified piece 0" in tc.storageFailure.msg
  doAssert tc.events.tryRecv().get().kind == cekError
  doAssert peer.commands.tryRecv().get().id == msgRejectRequest
  doAssert peer.commands.len == 0
  tc.releaseTransfers()

  # Resume from disk. Preserve the good file and request only the lost piece.
  let resumed = fixture("dataabcd", 4, dir)
  await resumed.recheckAllPieces()
  doAssert resumed.state == csDownloading
  doAssert resumed.pieceMgr.pieces[0].state == psEmpty
  doAssert resumed.pieceMgr.pieces[1].state == psVerified
  let sender = resumed.testPeer()
  resumed.requestBlocks(sender)
  doAssert sender.activeRequests == @[(0, 0)]
  await resumed.deliver(sender, 0, 0, "data")
  doAssert resumed.state == csSeeding and readFile(dir / "a") == "data"

  # A hard recheck failure cannot leave stale data advertised to the swarm.
  resumed.storageMgr.closeFiles()
  var failed = false
  try:
    await resumed.recheckAllPieces()
  except CatchableError:
    failed = true
  doAssert failed and resumed.state == csStopping and resumed.storageFailure != nil
  resumed.releaseTransfers()
  return true

proc readFrame(reader: BufferedReader): CpsFuture[PeerMessage] {.cps.} =
  let header = await reader.readExact(4)
  let body = await reader.readExact(readUint32BE(header, 0).int)
  return decodeMessage(body)

proc uploadTokens(tc: TorrentClient): float =
  withSpinLock(tc.bandwidthLimiter.lock):
    result = tc.bandwidthLimiter.buckets[Upload].tokens

type UploadAction = enum cancelFast, cancelLegacy, recheck, disconnect, overloadLegacy

proc overflowWriter(tc: TorrentClient, peer: PeerConn, stream: AsyncStream,
                    reader: BufferedReader, partial: string): CpsVoidFuture {.cps.} =
  # Fill this rate-limited transfer and add one waiter. An overload must give the
  # waiter one grant without returning it to the full peer in the same round.
  let slots = tc.uploadSlotLimit
  doAssert slots == 2  # 1 KiB/s shared by one regular and one optimistic grant.
  await lock(tc.mtx)
  try:
    for i in 0 ..< slots:
      let p = newPeerConn("127.0.0.1", uint16(5600+i), tc.metainfo.info.infoHash,
                          tc.peerId, tc.peerEvents)
      p.state = psActive
      p.peerInterested = true
      p.amChoking = i == slots - 1
      tc.setPeer(p.cachedAddr, p)
    tc.optimisticPeerKey = peer.cachedAddr
    doAssert tc.unchokedPeerCount == slots
  finally:
    unlock(tc.mtx)
  # Two more requests than slots. Cancel the accepted requests to drain
  # the writer without waiting for a full block's worth of bandwidth.
  await stream.write(partial.repeat(MaxQueuedUploads))
  # Wait for the overload decision, including the two excess requests.
  # A writer can already have moved some of the replies out of commands.
  while true:
    await lock(tc.mtx)
    let choked = peer.amChoking
    unlock(tc.mtx)
    if choked: break
    await cpsSleep(1)
  doAssert peer.queuedUploadBlocks.len == MaxQueuedUploads
  await stream.write(encodeMessage(cancelMsg(0, 0, BlockSize)) &
                     encodeMessage(cancelMsg(0, 7, 32)).repeat(MaxQueuedUploads - 1))
  let choke = await reader.readFrame()
  doAssert choke.id == msgChoke
  await lock(tc.mtx)
  try:
    doAssert peer.amChoking and tc.optimisticPeerKey.len == 0
    doAssert tc.unchokedPeerCount == slots
    tc.refreshUnchokes(epochTime())
    doAssert not peer.amChoking and tc.unchokedPeerCount == slots
  finally:
    unlock(tc.mtx)
  let resumed = await reader.readFrame()
  doAssert resumed.id == msgUnchoke
  await stream.write(partial)
  let retry = await reader.readFrame()
  doAssert retry.id == msgPiece and retry.blockBegin == 7 and retry.blockData == repeat('a', 32)

proc testPacedUpload(root: string, action: UploadAction): CpsFuture[bool] {.cps.} =
  let dir = root / "demo"
  createDir(dir)
  let data = repeat('a', BlockSize)
  writeFile(dir / "data", data)
  var info = TorrentInfo(name: "demo", pieceLength: BlockSize, totalLength: BlockSize,
                         files: @[FileEntry(path: "data", length: BlockSize)])
  for b in sha1mod.sha1(data): info.pieces.add(char(b))
  let listener = tcpListen("127.0.0.1", 0)
  let tc = newTorrentClient(TorrentMetainfo(info: info),
    config = ClientConfig(downloadDir: root, sharedListener: listener,
                          sharedNatMgr: newNatManager(), maxPeers: 2))
  let running = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted and tc.state == csSeeding

  let outgoing = await tcpConnect("127.0.0.1", listener.localPort)
  let incoming = await listener.accept()
  tc.handleIncomingPeer(incoming.AsyncStream, "127.0.0.1", 5501)
  let stream = outgoing.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  var handshake = encodeHandshake(info.infoHash, default(array[20, byte]), supportExtensions = false)
  if action in {cancelLegacy, overloadLegacy}: handshake[27] = '\0'
  await stream.write(handshake)
  let response = await reader.readExact(HandshakeLength)
  doAssert decodeHandshake(response).peerId == tc.peerId
  while true:
    let msg = await reader.readFrame()
    if msg.id == msgUnchoke: break

  if action == recheck:
    tc.storageMgr.writePiece(0, repeat('b', BlockSize))
  # With an empty burst allowance this block cannot be written for 16s.
  # Wait for the actual debit so the test exercises the suspended writer.
  tc.bandwidthLimiter.updateLimits(uploadBps = 1024, percent = 100)
  discard tc.bandwidthLimiter.buckets[Upload].consumeWithDebt(BlockSize)
  let request = encodeMessage(requestMsg(0, 0, BlockSize))
  let partial = encodeMessage(requestMsg(0, 7, 32))
  let peer = tc.peers[peerKey("127.0.0.1", 5501)]
  if action == cancelFast:
    await stream.write(encodeMessage(haveNoneMsg()))
  await stream.write(encodeMessage(interestedMsg()) & request & partial)
  if action == cancelFast:
    let suggestion = await reader.readFrame()
    doAssert suggestion.id == msgSuggestPiece and suggestion.fastPieceIndex == 0
  # The writer can prefetch the second response before it suspends on the
  # first debit. Both reservations survive that move out of the channel.
  while tc.uploadTokens() > -BlockSize.float / 2 or peer.queuedUploadBlocks.len < 2:
    await cpsSleep(1)
  doAssert peer.queuedUploadBlocks == @[(0, 0, BlockSize), (0, 7, 32)]
  doAssert tc.pieceMgr.uploaded == 0
  await lock(tc.mtx)
  let blocked = tc.seedStats()
  unlock(tc.mtx)
  doAssert blocked.interested == 1 and blocked.waiting == 0
  doAssert blocked.pending == 1 and blocked.paced == 1 and blocked.uploadLimit == 1024
  doAssert blocked.recent == 0 and blocked.contribution == 0
  if action == overloadLegacy:
    await tc.overflowWriter(peer, stream, reader, partial)
    tc.stop()
    await running
  elif action == disconnect:
    tc.stop()
    await running
    doAssert tc.uploadTokens() >= 0
  else:
    if action == recheck:
      await tc.recheckAllPieces()
      doAssert tc.pieceMgr.verifiedCount == 0 and tc.state == csDownloading
    else:
      let cancel = encodeMessage(cancelMsg(0, 0, BlockSize))
      # Duplicate CANCEL has no second response. For the fast peer the
      # second CANCEL uses the wrong length, leaving the short request live.
      let n = if action == cancelFast: 31'u32 else: 32'u32
      await stream.write(cancel & cancel & encodeMessage(cancelMsg(0, 7, n)))
    # CHOKE is an ordered barrier for the responses to earlier commands.
    await stream.write(encodeMessage(notInterestedMsg()))
    if action != cancelLegacy:
      let rejection = await reader.readFrame()
      doAssert rejection.id == msgRejectRequest and rejection.reqIndex == 0 and
               rejection.reqBegin == 0 and rejection.reqLength == BlockSize
      let next = await reader.readFrame()
      if action == recheck:
        doAssert next.id == msgRejectRequest and next.reqIndex == 0 and
                 next.reqBegin == 7 and next.reqLength == 32
      else:
        doAssert next.id == msgPiece and next.blockIndex == 0 and next.blockBegin == 7 and
                 next.blockData == data[7 ..< 39]
    let barrier = await reader.readFrame()
    doAssert barrier.id == msgChoke
    doAssert tc.pieceMgr.uploaded == (if action == cancelFast: 32 else: 0)
    await lock(tc.mtx)
    let recent = tc.seedStats()
    let expired = tc.seedStats(epochTime() + SeedReceiptSeconds + 1)
    unlock(tc.mtx)
    doAssert recent.pending == 0 and recent.paced == 0
    doAssert recent.contribution == (if action == cancelFast: 100 else: 0)
    doAssert recent.scarce == (if action == cancelFast: 1 else: 0)
    doAssert expired.recent == 0 and expired.contribution == 0
    # The limiter deliberately ignores sub-millisecond debt, at most
    # 1.024 bytes here. A missing refund would leave 16 KiB outstanding.
    doAssert tc.uploadTokens() > -1.024
    if action == cancelFast:
      # An identical later request is independent of the cancelled request.
      tc.bandwidthLimiter.updateLimits(uploadBps = -1)
      await stream.write(encodeMessage(interestedMsg()))
      let ready = await reader.readFrame()
      doAssert ready.id == msgUnchoke
      await stream.write(request)
      let payload = await reader.readFrame()
      doAssert payload.id == msgPiece and payload.blockData == data
    tc.stop()
    await running
  stream.close()
  listener.close()
  return true

proc testUploadBounds(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("dataabcd", 4, dir)
  tc.storageMgr.writePiece(0, "data")
  await tc.recheckAllPieces()
  let first = tc.testPeer()
  first.amChoking = false
  first.peerSupportsFastExt = true
  let data = repeat('x', MaxBlockSize)
  for i in 0 ..< MaxQueuedUploads:
    await first.sendPieceBlock(i.uint32, 0, data)
  doAssert first.commands.len == MaxQueuedUploads and not first.canQueueUpload(4)
  # A full peer must not attempt a disk read or block other commands.
  tc.storageMgr.closeFiles()
  await tc.handlePeerEvent(PeerEvent(kind: pekRequest,
    peerAddr: peerKey(first.ip, first.port), reqIndex: 0, reqLength: 4))
  doAssert tc.storageFailure == nil and first.commands.len == MaxQueuedUploads + 1
  doAssert first.commands.trySend(chokeMsg())
  let other = newPeerConn("127.0.0.1", 5002, tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
  other.state = psActive
  tc.setPeer(peerKey(other.ip, other.port), other)
  doAssert other.canQueueUpload(4)
  for i in 1 ..< MaxQueuedUploadBytes div (MaxQueuedUploads * MaxBlockSize):
    let p = newPeerConn("127.0.0.1", uint16(6000+i), tc.metainfo.info.infoHash, tc.peerId, tc.peerEvents)
    p.state = psActive
    tc.setPeer(peerKey(p.ip, p.port), p)
    for j in 0 ..< MaxQueuedUploads:
      await p.sendPieceBlock(j.uint32, 0, data)
  doAssert not other.canQueueUpload(4)
  first.retirePeer()
  doAssert first.commands.len == 0 and other.canQueueUpload(4)
  tc.releaseTransfers()
  return true

proc acceptWebSeed(listener: TcpListener): CpsFuture[AsyncStream] {.cps.} =
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  # Hold the server response until the client aborts the pending TLS setup.
  let hello = await stream.read(16384)
  doAssert hello.len > 0
  return stream

proc expectEof(stream: AsyncStream): CpsVoidFuture {.cps.} =
  while true:
    let response = await withTimeout(stream.read(4096), 1000)
    if response.len == 0: break
  stream.close()

proc downloadTokens(tc: TorrentClient): float =
  withSpinLock(tc.bandwidthLimiter.lock):
    result = tc.bandwidthLimiter.buckets[Download].tokens

type WebCase = enum webHealthy, webStale, webError, webSkip, webCheck, webIdle

proc testWebSeedReuse(dir: string, action: WebCase): CpsFuture[bool] {.cps.} =
  let first = repeat('a', 4 * BlockSize)
  let second = repeat('b', first.len)
  let tc = fixture(first & second, first.len, dir)
  doAssert tc.webRangeQuantum() == MaxWebRange
  tc.bandwidthLimiter.updateLimits(downloadBps = 4 * 1024 * 1024, percent = 50)
  doAssert tc.webRangeQuantum() == 6 * BlockSize
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  tc.webSeeds.add(ws)
  let initial = tc.downloadWebPiece(ws, true)
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await replyRange(stream, reader, "a", first, false)
  let done = await initial
  doAssert done and tc.webSeedConn.canReuse() and tc.webSeedBytes == first.len
  let old = tc.webSeedConn
  if action == webIdle:
    # The only remaining piece belongs to a peer. Do not retain an idle socket.
    for offset in countup(0, second.high, BlockSize):
      tc.pieceMgr.markBlockRequested(1, offset)
    let idle = await tc.downloadWebPiece(ws, true)
    doAssert not idle
    await stream.expectEof()
  else:
    let next = tc.downloadWebPiece(ws, true)
    if action == webHealthy:
      await replyRange(stream, reader, "b", second, false)
    else:
      await expectRequest(reader, "b", second.len)
      case action
      of webStale:
        # Simulate a server expiring the persistent socket with the next
        # request already in flight. One fresh GET should happen immediately.
        stream.close()
        let replacement = await listener.accept()
        let fresh = replacement.AsyncStream
        await replyRange(fresh, newBufferedReader(fresh), "b", second, false)
        await fresh.expectEof()
      of webError:
        # A real HTTP error is not a stale transport. Back off without replay.
        await stream.write("HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n")
      of webSkip:
        await tc.setFilePriority(1, "skip")
      of webCheck:
        await tc.recheckAllPieces()
      else: discard
    let completed = await next
    if action in {webHealthy, webStale}:
      doAssert completed and tc.state == csSeeding
      doAssert readFile(dir / "a") == first and readFile(dir / "b") == second
      doAssert tc.webSeedBytes == first.len + second.len
    else:
      doAssert not completed and tc.webSeedBytes == first.len
    if action != webStale: await stream.expectEof()
  doAssert old.closed and tc.webSeedConn == nil and tc.webSeedCharge == nil
  if action == webError:
    doAssert ws.failCount == 1 and tc.webSeedFailures == 1
  else:
    doAssert ws.failCount == 0 and tc.webSeedFailures == 0
  tc.releaseTransfers()
  listener.close()
  return true

proc testWebSeedRecovery(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("datatail", 4, dir)
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  tc.webSeeds.add(ws)
  # A previous cooldown has expired after three failures.
  ws.state = wssFailed
  ws.failCount = 3
  let worker = tc.webSeedLoop()
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await replyRange(stream, reader, "a", "data", false)
  await replyRange(stream, reader, "b", "tail", false)
  await stream.expectEof()
  doAssert tc.state == csSeeding and ws.failCount == 0 and ws.retryDelayMs() == 0
  tc.stop()
  await worker
  tc.releaseTransfers()
  listener.close()
  return true

proc testWebSeedWake(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("datatail", 4, dir)
  let listener = tcpListen("127.0.0.1", 0)
  tc.webSeeds.add(newWebSeed("http://127.0.0.1:" & $listener.localPort & "/"))
  await tc.setFilePriorities(@["skip", "skip"])
  let worker = tc.webSeedLoop()
  await cpsSleep(20)
  doAssert tc.webSeedPiece == 0 and not worker.finished
  # Selection changes and a recheck both wake the idle worker without
  # waiting for the normal five-second retry. Recheck also rewinds cursors.
  await tc.setFilePriority(0, "normal")
  for attempt in 0..1:
    let server = serveRange(listener, "data")
    let verified = await tc.events.recv()
    doAssert verified.kind == cekPieceVerified and tc.wantedComplete
    await server
    doAssert tc.reserveWebPiece() == -1
    if attempt == 0:
      removeFile(dir / "a")
      await tc.recheckAllPieces()
  tc.stop()
  await worker
  tc.releaseTransfers()
  listener.close()
  return true

proc testWebSeedStandby(dir: string): CpsFuture[bool] {.cps.} =
  let tc = fixture("datatail", 4, dir)
  let listener = tcpListen("127.0.0.1", 0)
  tc.webSeeds.add(newWebSeed("http://127.0.0.1:" & $listener.localPort & "/"))
  await tc.setFilePriorities(@["normal", "skip"])
  doAssert tc.setDownloadStandby(true)
  let incoming = listener.accept()
  let worker = tc.webSeedLoop()
  await cpsSleep(20)
  await lock(tc.mtx)
  doAssert not incoming.finished and not worker.finished
  doAssert tc.webSeedPiece == 0 and tc.seedStats.usableWebSeed
  doAssert tc.setDownloadStandby(false)
  unlock(tc.mtx)
  let stream = (await incoming).AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await lock(tc.mtx)
  doAssert tc.webSeedPiece == 1 and not tc.setDownloadStandby(true, 0)
  unlock(tc.mtx)
  await replyRange(stream, reader, "a", "data", true)
  let verified = await tc.events.recv()
  doAssert verified.kind == cekPieceVerified
  await lock(tc.mtx)
  doAssert tc.payloadBytesReceived == 4 and tc.wantedComplete
  doAssert not tc.setDownloadStandby(true, 0) # Stale sample from before the response.
  doAssert tc.setDownloadStandby(true, 4)
  unlock(tc.mtx)
  stream.close()
  await tc.setFilePriority(1, "normal")
  await cpsSleep(20)
  await lock(tc.mtx)
  doAssert not tc.wantedComplete and tc.seedStats.usableWebSeed and tc.webSeedPiece == 0
  unlock(tc.mtx)
  tc.stop()
  await worker
  tc.releaseTransfers()
  listener.close()
  return true

proc standbyConfig(root: string, listener: TcpListener): ClientConfig =
  ClientConfig(downloadDir: root, sharedListener: listener, maxPeers: 2,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    maxRacersPerBlock: 1, allowLocalMagnetPeers: true, enableDiskPipeline: true,
    diskHashWorkers: 2, diskQueueBytes: 1024 * 1024)

proc testMagnetStandby(root: string): CpsFuture[bool] {.cps.} =
  # Two independent clients and real TCP frames. Keep discovery limited
  # to the loopback hint, with no tracker, NAT manager or DHT service.
  const host = "127.0.0.1"
  var payload, hashes: string
  for i in 0 ..< 4:
    let data = repeat(char(ord('a') + i), BlockSize)
    payload.add(data)
    for b in sha1mod.sha1(data): hashes.add(char(b))
  createDir(root / "source" / "demo")
  writeFile(root / "source" / "demo" / "demo", payload)
  let torrent = bDict()
  torrent["info"] = bDict()
  torrent["info"]["length"] = bInt(payload.len.int64)
  torrent["info"]["piece length"] = bInt(BlockSize)
  torrent["info"]["name"] = bStr("demo")
  torrent["info"]["pieces"] = bStr(hashes)
  let meta = parseTorrent(encode(torrent))
  let source = tcpListen(host, 0)
  let target = tcpListen(host, 0)
  let seed = newTorrentClient(meta, standbyConfig(root / "source", source))
  let address = peerKey(host, source.localPort.uint16)
  let link = parseMagnet("magnet:?xt=urn:btih:" & meta.info.infoHashHex & "&x.pe=" & address)
  let tc = newMagnetClient(link, standbyConfig(root / "target", target))
  doAssert tc.setDownloadStandby(true)
  let sender = seed.start()
  let receiver = tc.start()
  try:
    let seedReady = await seed.events.recv()
    let started = await tc.events.recv()
    doAssert seedReady.kind == cekStarted and seed.state == csSeeding
    doAssert started.kind == cekStarted
    let stream = await source.accept()
    let endpoint = stream.peerEndpoint()
    doAssert endpoint.ip == host
    await lock(seed.mtx)
    seed.handleIncomingPeer(stream.AsyncStream, endpoint.ip, endpoint.port)
    unlock(seed.mtx)
    var ready = false
    while not ready:
      await cpsSleep(10)
      await lock(tc.mtx)
      doAssert tc.inDownloadStandby and tc.payloadBytesReceived == 0
      let report = tc.seedStats()
      let p = tc.peers.getOrDefault(address)
      ready = report.observedCopies == 1 and report.readyPeers == 1 and
        p != nil and p.peerSupportsFastExt and p.suggestedPieces.len > 0
      unlock(tc.mtx)
    await lock(seed.mtx)
    let idle = seed.seedStats()
    unlock(seed.mtx)
    doAssert idle.interested == 1 and idle.pending == 0 and idle.recent == 0
    await lock(tc.mtx)
    doAssert tc.metainfo.rawInfoDict == meta.rawInfoDict
    doAssert tc.setDownloadStandby(false)
    unlock(tc.mtx)
    var delivered: SeedStats
    while delivered.observedCopies == 0:
      await cpsSleep(10)
      await lock(seed.mtx)
      delivered = seed.seedStats()
      unlock(seed.mtx)
    doAssert delivered.recent == 1 and delivered.scarce == 1 and delivered.contribution == 100
    await lock(tc.mtx)
    doAssert tc.state == csSeeding and tc.payloadBytesReceived == payload.len.int64
    unlock(tc.mtx)
    doAssert readFile(root / "target" / "demo" / "demo") == payload
  finally:
    tc.stop()
    seed.stop()
    await waitAllOrTimeout([receiver, sender], 3000)
    target.close()
    source.close()
    doAssert receiver.finished and sender.finished
    receiver.read()
    sender.read()
  return true

proc testSingleSource(dir: string): CpsFuture[bool] {.cps.} =
  # A configuration error cannot turn a single source into agreement.
  let tc = fixture("datatail", 4, dir)
  tc.config.enableOptimisticVerification = true
  tc.config.optimisticMinAgreePeers = 1
  tc.config.optimisticMinAgreeBlocks = 1
  tc.pieceMgr.trackAgreement = true
  let p = tc.testPeer()
  let worker = tc.optimisticVerifyLoop()
  tc.requestBlocks(p)
  for i, data in ["data", "tail"]:
    await tc.deliver(p, i, 0, data)
    let event = await tc.events.recv()
    doAssert event.kind == cekPieceVerified
    doAssert tc.pieceMgr.pieces[i].state == psVerified and tc.optimisticVerifyQueue.len == 0
    doAssert tc.pieceMgr.optimisticAccepted == 0
  tc.stop()
  await worker
  tc.releaseTransfers()
  return true

proc testWebSelection() =
  let info = TorrentInfo(name: "order", totalLength: 24, pieceLength: 4, pieces: repeat('x', 120),
    files: @[FileEntry(path: "normal", length: 8), FileEntry(path: "high", length: 8),
             FileEntry(path: "sequential", length: 8)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.configureFiles(@["normal", "high", "sequential"])
  let pm = tc.pieceMgr
  doAssert tc.reserveWebPiece() == 4
  pm.markBlockRequested(4, 0)
  doAssert tc.reserveWebPiece() == 5
  pm.markBlockRequested(5, 0)
  doAssert tc.reserveWebPiece() == 2
  pm.cancelBlockRequest(4, 0)
  doAssert tc.reserveWebPiece() == 4
  for i in [4, 5, 2, 3]:
    pm.pieces[i].state = psVerified
  doAssert tc.reserveWebPiece() == 0
  tc.configureFiles(@["high", "skip", "skip"])
  doAssert tc.reserveWebPiece() == 0
  tc.configureFiles(@["skip", "skip", "skip"])
  doAssert tc.reserveWebPiece() == -1

proc testWebSeedHeaders(ipv6: bool): CpsFuture[bool] {.cps.} =
  var listener: TcpListener
  if ipv6:
    try:
      listener = tcpListen("::1", 0, domain = AF_INET6)
    except CatchableError:
      return true # IPv6 loopback is optional on some builders.
  else:
    listener = tcpListen("127.0.0.1", 0)
  let host = (if ipv6: "[::1]" else: "127.0.0.1") & ":" & $listener.localPort
  let url = "http://" & host & "/a"
  let opening = openWebSeedConn(url)
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  let reader = newBufferedReader(stream)
  let conn = await opening
  let fetch = conn.fetchRange(url, 0, 3)
  await expectRequest(reader, "a", 4, 0, host)
  let head = if ipv6: "HTTP/1.0 206 OK\r\n" else: "HTTP/1.1 206 OK\r\nConnection: Foo, CLOSE\r\n"
  await stream.write(head & "Content-Range: bytes 0-3/4\r\nContent-Length: 4\r\n\r\ndata")
  let body = await fetch
  doAssert body == "data" and conn.closed and not conn.canReuse()
  await stream.expectEof()
  listener.close()
  return true

proc testWebSeedReuseLimit(): CpsFuture[bool] {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let url = "http://127.0.0.1:" & $listener.localPort & "/a"
  let opening = openWebSeedConn(url)
  let incoming = await listener.accept()
  let stream = incoming.AsyncStream
  let reader = newBufferedReader(stream)
  let conn = await opening
  for i in 1 .. 64:
    let response = conn.fetchRange(url, 0, 3)
    await replyRange(stream, reader, "a", "data", false)
    let body = await response
    doAssert body == "data" and conn.canReuse() == (i < 64)
  doAssert conn.closed
  await stream.expectEof()
  listener.close()
  return true

proc testWebSeedLimitChange(dir: string): CpsFuture[bool] {.cps.} =
  let first = repeat('a', BlockSize + 3)
  let second = repeat('b', BlockSize)
  let payload = first & second & "tail"
  var info = TorrentInfo(name: "split", totalLength: payload.len, pieceLength: 4 * BlockSize,
    files: @[FileEntry(path: "a", length: first.len), FileEntry(path: "b", length: second.len + 4)])
  for b in sha1mod.sha1(payload): info.pieces.add(char(b))
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.storageMgr = newStorageManager(info, dir)
  tc.storageMgr.openFiles()
  tc.state = csDownloading
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  let download = tc.downloadWebPiece(ws)
  let conn = await listener.accept()
  let stream = conn.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  # Opening the connection means the unlimited first range is committed.
  # The second file starts mid-block and must now use two paced requests.
  tc.bandwidthLimiter.updateLimits(downloadBps = 65536, percent = 100)
  doAssert tc.webRangeQuantum() == BlockSize
  await replyRange(stream, reader, "a", first, false)
  await replyRange(stream, reader, "b", second, false)
  await replyRange(stream, reader, "b", "tail", true, BlockSize)
  stream.close()
  let downloaded = await download
  doAssert downloaded and tc.state == csSeeding and tc.webSeedBytes == payload.len
  doAssert readFile(dir / "a") == first and readFile(dir / "b") == second & "tail"
  tc.releaseTransfers()
  listener.close()
  return true

proc testWebSeedPacing(dir: string): CpsFuture[bool] {.cps.} =
  let chunk = repeat('w', BlockSize)
  let tc = fixture(chunk & "tail", chunk.len, dir)
  let listener = tcpListen("127.0.0.1", 0)
  let ws = newWebSeed("http://127.0.0.1:" & $listener.localPort & "/")
  tc.webSeeds.add(ws)
  let limiter = tc.bandwidthLimiter
  limiter.updateLimits(downloadBps = 1024, percent = 100)
  discard limiter.buckets[Download].consumeWithDebt(BlockSize)
  # With the burst emptied, the first range would block other torrents for
  # sixteen seconds. Both cancellation paths must release the same queue.
  for skip in [true, false]:
    let download = tc.downloadWebPiece(ws)
    while tc.downloadTokens() > -BlockSize.float / 2:
      await cpsSleep(1)
    let other = limiter.consume(16, Download)
    doAssert not other.finished
    if skip:
      await tc.setFilePriority(0, "skip")
    else:
      await tc.recheckAllPieces()
    await other
    let downloaded = await download
    doAssert not downloaded and tc.webSeedCharge == nil and tc.webSeedPiece == 0
    doAssert tc.webSeedBytes == 0 and tc.webSeedFailures == 0
    doAssert tc.downloadTokens() > -1.024 and tc.downloadTokens() < BlockSize.float / 2
    if skip: await tc.setFilePriority(0, "normal")

  # Failed HTTP requests return their grants. A successful body consumes it.
  limiter.refund(BlockSize, Download)
  let failed = tc.downloadWebPiece(ws)
  let connection = await listener.acceptWebSeed()
  await connection.write("HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n")
  connection.close()
  let bad = await failed
  doAssert not bad and tc.webSeedFailures == 1 and tc.webSeedCharge == nil
  doAssert tc.downloadTokens() == BlockSize.float
  let server = serveRange(listener, chunk)
  let success = await tc.downloadWebPiece(ws)
  await server
  doAssert success and tc.webSeedBytes == BlockSize and tc.webSeedCharge == nil
  doAssert tc.downloadTokens() < BlockSize.float / 2
  tc.releaseTransfers()
  doAssert tc.downloadTokens() < BlockSize.float / 2
  listener.close()
  return true

proc testWebSeedOpening(dir: string): CpsFuture[bool] {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let host = "127.0.0.1:" & $listener.localPort & "/"
  let ws = newWebSeed("https://" & host)
  let tc = fixture("dataabcd", 4, dir / "handoff")
  tc.bandwidthLimiter.updateLimits(downloadBps = 1024)
  tc.webSeeds.add(ws)
  let old = tc.downloadWebPiece(ws)
  let stalled = await listener.acceptWebSeed()
  # Simulate another open completing just before its worker acquires the
  # mutex. The outgoing generation must leave this connection untouched.
  let next = openWebSeedConn("http://" & host)
  let pending = await listener.accept()
  let ready = await next
  await lock(tc.mtx)
  try:
    doAssert tc.webSeedOpening != nil and tc.webSeedConn == nil
    doAssert tc.webSeedCharge != nil
    tc.invalidateTransfers()
    doAssert tc.webSeedCharge == nil and tc.downloadTokens() == BlockSize.float
    tc.webSeedCharge = tc.bandwidthLimiter.reserveBandwidth(BlockSize, Download)
    tc.webSeedOpening = next
    tc.webSeedActiveUrl = ws.url
    tc.webSeedPiece = 1
    ws.state = wssDownloading
  finally:
    unlock(tc.mtx)
  let downloaded = await old
  doAssert not downloaded and tc.webSeedFailures == 0
  doAssert tc.webSeedOpening == next and not ready.closed and ws.state == wssDownloading
  doAssert tc.webSeedPiece == 1 and tc.webSeedActiveUrl == ws.url
  doAssert tc.webSeedCharge != nil and tc.downloadTokens() == 0
  await stalled.expectEof()
  tc.releaseTransfers()
  doAssert ready.closed and tc.webSeedOpening == nil
  doAssert tc.webSeedCharge == nil and tc.downloadTokens() == BlockSize.float
  await pending.AsyncStream.expectEof()

  # Exercise the actual stop path with the handshake in flight.
  let active = newTorrentClient(tc.metainfo, config = ClientConfig(downloadDir: dir / "stop",
    sharedListener: listener, sharedNatMgr: newNatManager(), enableWebSeed: true))
  active.webSeeds.add(newWebSeed(ws.url))
  active.bandwidthLimiter.updateLimits(downloadBps = 1024)
  let running = active.start()
  let server = await listener.acceptWebSeed()
  active.stop()
  await running
  doAssert active.state == csStopped and active.webSeedOpening == nil
  doAssert active.webSeedCharge == nil and active.downloadTokens() == BlockSize.float
  await server.expectEof()
  listener.close()
  return true

when defined(testTransferMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
else:
  let loop = getEventLoop()
let dir = createTempDir("cps-transfer-", "")
try:
  testWebSelection()
  doAssert runCps(withTimeout(testWebSeedWake(dir / "wake"), 3000))
  doAssert runCps(withTimeout(testWebSeedStandby(dir / "standby"), 3000))
  echo "PASS: HTTP standby wakes on resume, rejects stale samples and shuts down without another request"
  doAssert runCps(withTimeout(testMagnetStandby(dir / "magnet"), 12000))
  echo "PASS: TCP magnet standby negotiates metadata and a Fast suggestion before resuming verified payload"
  doAssert runCps(withTimeout(testSingleSource(dir / "single"), 3000))
  echo "PASS: web seed priority, idle resumption and ordinary single-source verification"
  doAssert runCps(withTimeout(testTransfer(dir), 8000))
  doAssert runCps(withTimeout(testSharedPiece(dir / "split"), 8000))
  doAssert runCps(withTimeout(testStorageFailure(dir / "offline"), 8000))
  doAssert runCps(withTimeout(testReadFailure(dir / "seeding"), 8000))
  for action in UploadAction:
    doAssert runCps(withTimeout(testPacedUpload(dir / $action, action), 8000))
  doAssert runCps(withTimeout(testUploadBounds(dir / "limits"), 8000))
  for action in WebCase:
    doAssert runCps(withTimeout(testWebSeedReuse(dir / $action, action), 4000))
  doAssert runCps(withTimeout(testWebSeedRecovery(dir / "recovery"), 4000))
  for ipv6 in [false, true]:
    doAssert runCps(withTimeout(testWebSeedHeaders(ipv6), 4000))
  doAssert runCps(withTimeout(testWebSeedReuseLimit(), 4000))
  echo "PASS: adaptive HTTP ranges, socket reuse, stale retry, cooldown and cleanup"
  doAssert runCps(withTimeout(testWebSeedLimitChange(dir / "limit-change"), 8000))
  doAssert runCps(withTimeout(testWebSeedPacing(dir / "pacing"), 8000))
  echo "PASS: skipped, rechecked and failed web ranges release shared download budget"
  doAssert runCps(withTimeout(testWebSeedOpening(dir / "opens"), 8000))
  echo "PASS: stop and recheck close pending and unclaimed web seed connections"
  echo "PASS: bounded uploads, cancellation and recheck while throttled"
  echo "PASS: failed reads and scans stop seeding and resume repairs only damaged pieces"
  echo "PASS: failed writes stop the transfer without announcing or retrying"
  echo "PASS: peer scheduling, hash retry, web seed disk commit and recheck"
finally:
  when defined(testTransferMt):
    shutdownMtRuntime(loop)
  removeDir(dir)
