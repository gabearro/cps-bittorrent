## Peer handshake boundaries. Synthetic byte streams and loopback sockets only.
include cps/bittorrent/client
include holepunch_fixture
import cps/io/buffered

type PacketStream = ref object of AsyncStream
  incoming, outgoing: AsyncChannel[string]
  pending, held: string
  writes: int
  batchReply: bool

proc packetRead(stream: AsyncStream, size: int): CpsFuture[string] {.cps, nosinks.} =
  # Return at most one submitted packet. This makes coalescing reproducible
  # regardless of TCP segmentation and the random length of MSE padding.
  let s = PacketStream(stream)
  if s.pending.len == 0:
    let packet = await s.incoming.recv()
    s.pending = packet
  let count = min(size, s.pending.len)
  let part = s.pending[0 ..< count]
  s.pending = s.pending[count .. ^1]
  return part

proc packetWrite(stream: AsyncStream, data: string): CpsVoidFuture =
  let s = PacketStream(stream)
  inc s.writes
  if s.batchReply and s.writes == 2:
    # Batch the responder's final negotiation reply with the beginning
    # of the ordinary BitTorrent handshake, as one socket read can do.
    s.held = data
    return completedVoidFuture()
  let packet = s.held & data
  s.held.setLen(0)
  return s.outgoing.send(packet)

proc reply(stream: AsyncStream, hash: array[20, byte], rc4: bool,
           greeting: string, split: int, following: string): CpsVoidFuture {.cps, nosinks.} =
  let first = await readExactRaw(stream, DhKeyLen)
  let resultStream = await mseRespond(stream, hash, first, rc4)
  doAssert resultStream.isEncrypted == rc4
  await resultStream.stream.write(greeting[0 ..< split])
  await resultStream.stream.write(greeting[split .. ^1] & following)

proc coalesced(rc4: bool, split: int): CpsVoidFuture {.cps, nosinks.} =
  let a = newAsyncChannel[string]()
  let b = newAsyncChannel[string]()
  let initiator = PacketStream(incoming: a, outgoing: b, readProc: packetRead, writeProc: packetWrite)
  let responder = PacketStream(incoming: b, outgoing: a, readProc: packetRead, writeProc: packetWrite,
                               batchReply: true)
  let hash = generatePeerId()
  let id = generatePeerId()
  let greeting = encodeHandshake(hash, id)
  let following = encodeMessage(bitfieldMsg(newSeq[byte](128)))
  let server = reply(responder, hash, rc4, greeting, split, following)
  let client = await mseInitiate(initiator, hash)
  doAssert client.isEncrypted == rc4
  let reader = newBufferedReader(client.stream, 4096)
  let bytes = await reader.readExact(HandshakeLength)
  let decoded = decodeHandshake(bytes)
  doAssert bytes == greeting and decoded.infoHash == hash and decoded.peerId == id
  let rest = await reader.readExact(following.len)
  doAssert rest == following
  await server

proc fixture(utp: bool): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  localClient(TorrentMetainfo(info: info), holepunch = false, utp = utp, pex = false)

proc fragmented(utp, extended: bool): CpsVoidFuture {.cps.} =
  let tc = fixture(utp)
  var stream: AsyncStream
  var remote: UtpManager
  if utp:
    tc.utpMgr = loopbackManager()
    remote = loopbackManager()
    remote.start()
    tc.utpMgr.start()
    let pending = remote.utpAccept()
    let started = await tc.addPeer("127.0.0.1", remote.port.uint16, srcManual)
    doAssert started
    let sock = await pending
    stream = sock
  else:
    let server = tcpListen("127.0.0.1", 0)
    let tcpAccept = server.accept()
    let tcpStarted = await tc.addPeer("127.0.0.1", server.localPort.uint16, srcManual)
    doAssert tcpStarted
    let tcpSocket = await tcpAccept
    stream = tcpSocket
    server.close()
  let local = await readExactRaw(stream, HandshakeLength)
  let hello = decodeHandshake(local)
  doAssert hello.infoHash == tc.metainfo.info.infoHash
  doAssert hello.peerId == tc.peerId and peerIdToString(hello.peerId).startsWith("-NC")
  let id = generatePeerId()
  let response = encodeHandshake(hello.infoHash, id, supportExtensions = extended)
  await stream.write(response[0 ..< 1])
  await cpsSleep(2)
  await stream.write(response[1 ..< 20])
  await cpsSleep(2)
  await stream.write(response[20 .. ^1] & encodeMessage(bitfieldMsg(@[0x80'u8])))
  let seen = await tc.peerEvents.recv()
  doAssert seen.kind == pekHandshake and seen.hsPeerId == id
  if extended:
    let lengthBytes = await readExactRaw(stream, 4)
    let size = int(readUint32BE(lengthBytes, 0))
    doAssert size in 2..65536
    let frame = await readExactRaw(stream, size)
    let message = decodeMessage(frame)
    doAssert message.id == msgExtended and message.extId == ExtHandshakeId
    var remoteExtensions = newExtensionRegistry()
    remoteExtensions.decodeExtHandshake(message.extPayload)
    doAssert remoteExtensions.clientName == ClientIdentification
  let connected = await tc.peerEvents.recv()
  doAssert connected.kind == pekConnected
  let first = await tc.peerEvents.recv()
  doAssert first.kind == pekBitfield and first.bitfield == @[0x80'u8]
  stream.close()
  tc.releaseTransfers()
  tc.releaseNetwork()
  if utp: remote.close()

proc malformed(wrongLength: bool): CpsVoidFuture {.cps.} =
  let tc = fixture(false)
  let server = tcpListen("127.0.0.1", 0)
  let port = server.localPort.uint16
  let key = peerKey("127.0.0.1", port)
  let pending = server.accept()
  let started = await tc.addPeer("127.0.0.1", port, srcManual)
  doAssert started and tc.halfOpenCount == 1
  let remote = await pending
  discard await readExactRaw(remote, HandshakeLength)
  var bad = newString(HandshakeLength)
  if not wrongLength:
    bad[0] = char(ProtocolString.len)
    bad[1 .. 19] = "private-bytes" & repeat('\xff', 6)
  await remote.write(bad)
  let failure = await tc.peerEvents.recv()
  doAssert failure.kind == pekError
  doAssert "private-bytes" notin failure.errMsg and '\xff' notin failure.errMsg
  if wrongLength:
    doAssert "protocol name length 0, expected 19" in failure.errMsg
  else:
    doAssert "unrecognized BitTorrent handshake" in failure.errMsg
  await tc.handlePeerEvent(failure)
  let closed = await tc.peerEvents.recv()
  doAssert closed.kind == pekDisconnected
  await tc.handlePeerEvent(closed)
  let history = tc.recentPeerEvents()
  doAssert history.len == 1 and history[0].endpoint == key and history[0].detail == failure.errMsg
  doAssert history[0].source == "Manual" and history[0].transport == "TCP"
  doAssert history[0].phase == "BitTorrent handshake" and tc.dhtDials.attempts == 0
  doAssert tc.events.len == 0 and tc.state == csDownloading
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 0 and key notin tc.peers
  doAssert key in tc.failedPeers and not tc.queuePeerIfNeeded("127.0.0.1", port, srcManual)
  tc.failedPeers[key] = epochTime() - PeerBackoffSec - 1
  doAssert tc.queuePeerIfNeeded("127.0.0.1", port, srcManual)
  remote.close()
  server.close()
  tc.releaseTransfers()
  tc.releaseNetwork()

type FallbackCase = enum
  closedByClient, encryptedOnly, silentTcp, plainTcp, resetTcp, plainUtp, wrongSwarm,
  rescueTcp, rescuePreferredPlain, negotiatedRc4, negotiatedPlain,
  negotiatedRejected, negotiatedWrongSwarm, negotiatedRetired, negotiatedTimeout

const NegotiatedCases = {negotiatedRc4, negotiatedPlain, negotiatedRejected,
                         negotiatedWrongSwarm, negotiatedRetired, negotiatedTimeout}

proc terminalDial(tc: TorrentClient, server: TcpListener, key: string): CpsVoidFuture {.cps.} =
  # A failed greeting gets one history entry, one cooldown and no further
  # socket after disconnection. Watch the TCP listener for unintended retries.
  let extra = server.accept()
  let failure = await tc.peerEvents.recv()
  doAssert failure.kind == pekError and failure.errMsg.len > 0
  let closed = await tc.peerEvents.recv()
  doAssert closed.kind == pekDisconnected
  await tc.handlePeerEvent(failure)
  await tc.handlePeerEvent(closed)
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 0 and key notin tc.peers
  doAssert tc.recentPeerEvents().len == 1 and tc.events.len == 0
  doAssert tc.dhtDials.attempts == 1 and tc.dhtDials.handshakes == 0
  doAssert tc.recentPeerEvents(1)[0].source == "DHT"
  doAssert not extra.finished
  extra.cancel()

proc dualListener(remote: UtpManager): TcpListener =
  if remote == nil: return tcpListen("127.0.0.1", 0)
  # UDP and TCP assign ephemeral ports independently. Reserve a common
  # endpoint before starting the remote uTP manager.
  for attempt in 0 ..< 8:
    try: return tcpListen("127.0.0.1", remote.port)
    except AsyncIoError:
      remote.udpSock.close()
      remote.udpSock = loopbackSocket()
      remote.port = remote.udpSock.localPort()
  raise newException(system.IOError, "No common TCP and UDP port on loopback")

proc negotiatedAttempt(tc: TorrentClient, peer: PeerConn, first: AsyncStream,
                       server: TcpListener, which: FallbackCase): CpsVoidFuture {.cps.} =
  # The uTP endpoint finishes MSE and receives a full valid handshake before
  # going silent or closing. The same endpoint offers a fresh MSE TCP route.
  let hash = tc.metainfo.info.infoHash
  let firstHeader = await readExactRaw(first, DhKeyLen)
  let wantRc4 = which != negotiatedPlain
  let initial = await mseRespond(first, hash, firstHeader, preferRc4 = wantRc4)
  doAssert initial.isEncrypted == wantRc4
  let hello = await readExactRaw(initial.stream, HandshakeLength)
  doAssert decodeHandshake(hello).infoHash == hash
  doAssert peer.transport == ptUtp and peer.state == psHandshaking
  let key = peer.cachedAddr
  let generation = peer.connGeneration
  if which == negotiatedRetired:
    peer.retirePeer()
    await tc.terminalDial(server, key)
    initial.stream.close()
    return
  if which == negotiatedWrongSwarm:
    var other = hash
    other[0] = other[0] xor 1
    await initial.stream.write(encodeHandshake(other, generatePeerId()))
    await tc.terminalDial(server, key)
    doAssert "info hash mismatch" in tc.recentPeerEvents(1)[0].detail
    initial.stream.close()
    return
  if which != negotiatedTimeout: initial.stream.close()
  let tcp = await server.accept()
  initial.stream.close()
  let retryHeader = await readExactRaw(tcp, DhKeyLen)
  if which == negotiatedRejected:
    tcp.AsyncStream.close()
    await tc.terminalDial(server, key)
    doAssert key in tc.failedPeers
    return
  # Prefer plaintext on TCP. An encrypted uTP session must still require
  # encrypted TCP, even when the local preference is opportunistic.
  let retry = await mseRespond(tcp, hash, retryHeader, preferRc4 = false)
  doAssert retry.isEncrypted == wantRc4
  let second = await readExactRaw(retry.stream, HandshakeLength)
  doAssert second == hello and tc.halfOpenCount == 1
  let id = generatePeerId()
  await retry.stream.write(encodeHandshake(hash, id, supportExtensions = false))
  let hs = await tc.peerEvents.recv()
  doAssert hs.kind == pekHandshake and hs.hsPeerId == id
  await tc.handlePeerEvent(hs)
  let connected = await tc.peerEvents.recv()
  doAssert connected.kind == pekConnected and connected.connGeneration == generation
  await tc.handlePeerEvent(connected)
  doAssert tc.peers[key] == peer and tc.recentPeerEvents().len == 0
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0 and key notin tc.failedPeers
  doAssert tc.dhtDials.attempts == 1 and tc.dhtDials.handshakes == 1
  doAssert peer.mseEncrypted == wantRc4 and peer.transport == ptTcp
  retry.stream.close()

proc exerciseDial(tc: TorrentClient, remote: UtpManager, server: TcpListener,
                  which: FallbackCase): CpsVoidFuture {.cps.} =
  let port = server.localPort.uint16
  let key = peerKey("127.0.0.1", port)
  let started = await tc.addPeer("127.0.0.1", port, srcDht)
  doAssert started
  let peer = tc.peers[key]
  var first: AsyncStream
  if remote != nil:
    let u1 = await remote.utpAccept()
    first = u1
  else:
    let c1 = await server.accept()
    first = c1
  if which in NegotiatedCases:
    await negotiatedAttempt(tc, peer, first, server, which)
    return
  if which != rescuePreferredPlain:
    discard await readExactRaw(first, DhKeyLen)
    if which == closedByClient: peer.closeStream()
    if which != silentTcp: first.close()
  if which in {closedByClient, encryptedOnly}:
    await tc.terminalDial(server, key)
    return
  var plain: AsyncStream
  if which == rescuePreferredPlain:
    plain = first
  elif remote != nil:
    let u2 = await remote.utpAccept()
    plain = u2
  else:
    let c2 = await server.accept()
    if which == resetTcp:
      # Closing with unread bytes produces a reset on TCP stacks that
      # support it. Other systems may report a clean close or write error.
      await c2.waitReadable()
      c2.closeImmediately()
      await tc.terminalDial(server, key)
      doAssert key in tc.failedPeers
      let event = tc.recentPeerEvents(1)[0]
      doAssert event.transport == "TCP" and event.phase == "BitTorrent handshake"
      doAssert event.detail != "Read failed" and not event.detail.endsWith(": Read failed")
      return
    plain = c2
  if which == silentTcp: first.close()
  let hello = await readExactRaw(plain, HandshakeLength)
  doAssert decodeHandshake(hello).infoHash == tc.metainfo.info.infoHash
  doAssert peer.state == psHandshaking and tc.halfOpenCount == 1
  let id = generatePeerId()
  if which == wrongSwarm:
    var different = tc.metainfo.info.infoHash
    different[0] = different[0] xor 1
    await plain.write(encodeHandshake(different, id))
    await tc.terminalDial(server, key)
    doAssert "info hash mismatch" in tc.recentPeerEvents()[0].detail
    plain.close()
    return
  if which in {rescueTcp, rescuePreferredPlain}:
    # An accepted SYN alone does not establish a working BitTorrent path.
    plain.close()
    let c3 = await server.accept()
    plain = c3
    let third = await readExactRaw(plain, HandshakeLength)
    doAssert third == hello and tc.halfOpenCount == 1
  await plain.write(encodeHandshake(tc.metainfo.info.infoHash, id, supportExtensions = false))
  let hs = await tc.peerEvents.recv()
  doAssert hs.kind == pekHandshake and hs.hsPeerId == id
  await tc.handlePeerEvent(hs)
  let connected = await tc.peerEvents.recv()
  doAssert connected.kind == pekConnected
  await tc.handlePeerEvent(connected)
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0 and key notin tc.failedPeers
  doAssert tc.dhtDials.attempts == 1 and tc.dhtDials.handshakes == 1
  await tc.handlePeerEvent(connected)
  doAssert tc.dhtDials.handshakes == 1
  doAssert tc.peers[key] == peer and tc.recentPeerEvents().len == 0
  doAssert not peer.mseEncrypted and peer.state == psActive
  doAssert peer.transport == (if which == plainUtp: ptUtp else: ptTcp)
  plain.close()

proc fallback(which: FallbackCase): CpsVoidFuture {.cps.} =
  # Exercise the magnet client's normal dial and event accounting directly
  # with a synthetic DHT result, without running discovery or a DHT socket.
  var config = defaultConfig()
  config.encryptionMode = if which == encryptedOnly: emRequireEncrypted else: emPreferEncrypted
  if which == rescuePreferredPlain: config.encryptionMode = emPreferPlaintext
  config.enableUtp = which in {plainUtp, wrongSwarm, rescueTcp, rescuePreferredPlain} or
    which in NegotiatedCases
  config.enableDht = false
  config.listenPort = 0
  let tc = newMagnetClient(generatePeerId(), @[], config = config)
  tc.state = csDownloading
  var remote: UtpManager
  if config.enableUtp:
    tc.utpMgr = loopbackManager()
    remote = loopbackManager()
  let server = dualListener(remote)
  try:
    if remote != nil:
      tc.utpMgr.start()
      remote.start()
    await exerciseDial(tc, remote, server, which)
  finally:
    server.close()
    tc.releaseTransfers()
    tc.releaseNetwork()
    if remote != nil: remote.close()

proc runTest(task: CpsVoidFuture, timeoutMs = 8000) =
  let timed = withTimeout(task, timeoutMs)
  runCps(timed)
  timed.read()

discard getEventLoop()
when defined(testPeerHandshakesMt):
  let workers = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
for which in FallbackCase:
  when not defined(testSlowUtpGreeting):
    if which == negotiatedTimeout: continue
  runTest(fallback(which), if which == negotiatedTimeout: 25000 else: 8000)
  echo "PASS: preferred-encryption fallback and retirement, ", which
for encrypted in [true, false]:
  for split in [20, 1, HandshakeLength]:
    runTest(coalesced(encrypted, split))
  echo "PASS: MSE negotiation preserves the handshake and following frame, encrypted=", encrypted
for utp in [false, true]:
  for extended in [false, true]:
    runTest(fragmented(utp, extended))
  echo "PASS: fragmented handshake, peer ID, ", ClientIdentification, " and bitfield, uTP=", utp
for wrongLength in [true, false]:
  runTest(malformed(wrongLength))
echo "PASS: invalid handshakes produce one safe peer diagnostic, ordinary backoff and no torrent error"
when defined(testPeerHandshakesMt):
  shutdownMtRuntime(workers)
