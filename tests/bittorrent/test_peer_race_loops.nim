## Exercise the peer session with an in-memory transport. A failed writer
## must retire the peer even when its reader has no new data.
include cps/bittorrent/peer

proc member(): PeerConn =
  newPeerConn("127.0.0.1", 6301, default(array[20, byte]),
              default(array[20, byte]), newAsyncChannel[PeerEvent]())

proc acceptOnlyHandshake(stream: AsyncStream, data: string): CpsVoidFuture =
  if data.len == HandshakeLength: return completedVoidFuture()
  doAssert data == encodeMessage(haveMsg(1))
  failedVoidFuture(newException(AsyncIoError, "write socket error"))

proc incoming(failWrite: bool): CpsVoidFuture {.cps.} =
  let p = member()
  let wire = newBufferStream()
  var remoteId = p.peerId
  remoteId[0] = 1
  await wire.write(encodeHandshake(p.infoHash, remoteId, supportExtensions = false))
  # Never echo the local handshake into the reader.
  wire.writeProc = acceptOnlyHandshake
  let session = p.runIncoming(wire)
  let greeting = await p.events.recv()
  let connected = await p.events.recv()
  doAssert greeting.kind == pekHandshake and connected.kind == pekConnected
  while p.stopHeartbeat == nil and not session.finished: await cpsYield()
  let heartbeat = p.stopHeartbeat
  doAssert heartbeat != nil and not heartbeat.finished and not session.finished
  if failWrite:
    doAssert p.commands.trySend(haveMsg(1))
  else:
    wire.signalEof()
  await session
  if failWrite:
    let failure = p.events.tryRecv().get()
    doAssert failure.kind == pekError and failure.errMsg == "write socket error"
  doAssert p.events.tryRecv().get().kind == pekDisconnected
  doAssert p.events.isEmpty and not p.events.isClosed
  doAssert p.state == psDisconnected and wire.closed and p.commands.isClosed
  doAssert heartbeat.finished and p.stopHeartbeat == nil

proc idleExpiry(): CpsVoidFuture {.cps.} =
  # The real heartbeat retires an idle transport without throwing a
  # synthetic exception. Advance its activity clock instead of waiting 120 s.
  let p = member()
  p.stream = newBufferStream()
  p.reader = newBufferedReader(p.stream, ReadQuantum)
  p.state = psActive
  p.lastActivity = epochTime() - PeerTimeoutMs.float / 1000 - 1
  let reader = p.readLoop()
  let writer = p.writeLoop()
  let heartbeat = p.keepAliveLoop(1)
  await raceCancel(reader, writer, heartbeat)
  await cpsYield()
  doAssert p.closeReason == "Peer timed out while idle"
  doAssert p.state == psDisconnected and p.stream == nil and p.commands.isClosed
  doAssert reader.finished and writer.finished and heartbeat.finished

proc exercise(): CpsVoidFuture {.cps.} =
  let upload = member()
  upload.stream = newBufferStream()
  upload.state = psActive
  let now = epochTime()
  upload.lastActivity = now - PeerTimeoutMs.float / 1000 - 20
  upload.receipts.remember(BlockReceipt(finishedAt: now))
  let beat = upload.keepAliveLoop(2)
  await cpsSleep(15)
  doAssert not beat.finished and not upload.stream.closed and upload.lastSentBlockAt == now
  upload.receipts.remember(BlockReceipt(finishedAt: upload.lastActivity))
  await beat
  doAssert upload.closeReason == "Peer timed out while idle"
  echo "PASS: a recent completed upload protects a quiet reader until both directions are idle"
  await incoming(true)
  await incoming(false)
  await idleExpiry()

let check = withTimeout(exercise(), 3000)
runCps(check)
check.read()
echo "PASS: failed writes, graceful EOF and heartbeat expiry each end the peer session"
