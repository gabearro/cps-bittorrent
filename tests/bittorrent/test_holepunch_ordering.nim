## Deterministic crossed-uTP event ordering. The SYN tie-break is injected,
## then the real inbound reader exchanges a greeting over an in-memory stream.
## No sockets, timers for pacing, discovery or router access.
include cps/bittorrent/client
include holepunch_fixture
import std/importutils

const
  TargetIp = "127.0.0.1"
  TargetPort = 5902'u16
  TargetKey = "127.0.0.1:5902"

type
  ReplyAt = enum beforeSyn, awaitingAccept, greeting, wireReady, established, afterClose, noReply
  OutboundReply = enum whileDialing, beforeGreeting, afterGreeting, afterConnectedEvent
  LoserAt = enum beforeAccept, afterAccept, afterConnected
  RelayLife = enum live, bufferedEof, replaced
  Race = object
    tc: TorrentClient
    relay, dial: PeerConn
    origin: float

proc control(tc: TorrentClient): PeerConn =
  result = newPeerConn("::1", 5901, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  result.connGeneration = tc.nextConnGeneration
  result.transport = ptTcp
  result.state = psActive
  result.wasConnected = true
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17eee")
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc beginRace(): Race =
  privateAccess(PeerConn)
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  let tc = localClient(TorrentMetainfo(info: info), pex = false)
  tc.config.maxPeers = 2
  tc.dhtEnabled = true
  tc.utpMgr = UtpManager()  # No network loop. Drive the same tie-break as tryUtpConnect.
  let relay = tc.control()
  let dial = newPeerConn(TargetIp, TargetPort, info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  dial.connGeneration = tc.nextConnGeneration
  dial.source = srcDht
  dial.pendingDhtDial = true
  inc tc.dhtDials.attempts
  dial.utpManager = tc.utpMgr
  dial.pendingUtp = newCpsFuture[UtpStream]()
  let origin = epochTime() - 5
  relay.connectedAt = origin
  dial.connectedAt = origin + 1
  tc.raceIntroduction(dial, origin + 2)
  tc.setPeer(TargetKey, dial)
  inc tc.halfOpenCount
  doAssert relay.commands.len == 1 and not tc.hasPeerSlot
  let request = relay.commands.recv().read()
  doAssert request.id == msgExtended and request.extId == 17
  doAssert decodeHolepunchMsg(request.extPayload) == rendezvousMsg(TargetIp, TargetPort)
  doAssert tc.hp.needsConfirmation(TargetKey) and not tc.hp.hasRelay(TargetKey)
  Race(tc: tc, relay: relay, dial: dial, origin: origin)

proc response(r: Race, arrival: float): PeerEvent =
  PeerEvent(kind: pekExtMessage, peerAddr: r.relay.cachedAddr, connGeneration: r.relay.connGeneration,
    extName: UtHolepunchName, extPayload: encodeHolepunchMsg(connectMsg(TargetIp, TargetPort)),
    hpReceivedAt: r.origin + arrival)

proc departure(p: PeerConn): PeerEvent =
  PeerEvent(kind: pekDisconnected, peerAddr: p.cachedAddr, connGeneration: p.connGeneration)

proc inputStream(input: BufferStream): AsyncStream =
  # A plain BufferStream would feed the client's own handshake back to it.
  result = AsyncStream()
  result.readProc = proc(s: AsyncStream, size: int): CpsFuture[string] = input.read(size)
  result.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture = completedVoidFuture()
  result.closeProc = proc(s: AsyncStream) = input.close()

proc yieldToIncoming(dial: PeerConn) =
  privateAccess(PeerConn)
  dial.yieldedUtp = true
  dial.closeStream()

proc crossed(reply: ReplyAt, loser: LoserAt, life: RelayLife, buffered: bool): CpsFuture[bool] {.cps.} =
  let r = beginRace()
  let tc = r.tc
  let context = $reply & " " & $loser & " " & $life & " buffered=" & $buffered
  let frame = r.response(case reply
    of beforeSyn: 2.5
    of established: 4.0
    of afterClose: 4.75
    else: 3.5)
  let input = newBufferStream()
  var winner, replacement: PeerConn
  var connected, departed: PeerEvent
  for i in 0 .. ord(established):
    let step = ReplyAt(i)
    case step
    of beforeSyn: discard
    of awaitingAccept:
      r.dial.yieldToIncoming()
      if loser == beforeAccept:
        await tc.handlePeerEvent(r.dial.departure())
        # A listener can have an older stream at the same endpoint in
        # its backlog. Its SYN preceded this request and cannot take
        # the accepted winner's last slot.
        let stale = newBufferStream()
        tc.handleIncomingPeer(stale, TargetIp, TargetPort, ptUtp, incomingSynAt = r.origin + 1)
        doAssert stale.closed and TargetKey notin tc.peers and tc.rendezvousSlots.len == 1, context
    of greeting:
      tc.handleIncomingPeer(inputStream(input), TargetIp, TargetPort, ptUtp,
        incomingSynAt = r.origin + 3)
      winner = tc.peers[TargetKey]
      doAssert winner != r.dial and winner.inbound and winner.pendingDhtDial, context
      winner.connectedAt = r.origin + 3.25
      doAssert tc.halfOpenCount == 1 and not tc.hasPeerSlot, context
      if loser == afterAccept: await tc.handlePeerEvent(r.dial.departure())
    of wireReady:
      var remote = tc.peerId
      remote[0] = remote[0] xor 1
      await input.write(encodeHandshake(r.relay.infoHash, remote))
      let hello = await tc.peerEvents.recv()
      connected = await tc.peerEvents.recv()
      doAssert hello.kind == pekHandshake and connected.kind == pekConnected, context
      await tc.handlePeerEvent(hello)
      doAssert winner.handshakeComplete and not winner.wasConnected, context
      doAssert winner.handshakeAt > 0
      winner.handshakeAt = r.origin + 3.75
      if buffered:
        # Both sockets can close while the client is busy with a disk commit.
        input.signalEof()
        departed = await tc.peerEvents.recv()
        doAssert departed.kind == pekDisconnected and winner.state == psDisconnected, context
        doAssert winner.transportClosedAt > 0
        winner.transportClosedAt = r.origin + 4.5
        winner.closeStream()
        doAssert winner.transportClosedAt == r.origin + 4.5, context
    of established:
      await tc.handlePeerEvent(connected)
      await tc.handlePeerEvent(connected)
      if loser == afterConnected: await tc.handlePeerEvent(r.dial.departure())
    of afterClose, noReply: discard
    if step == reply or (reply == afterClose and step == established):
      if life == bufferedEof: r.relay.closeStream()
      await tc.handlePeerEvent(frame)
      await tc.handlePeerEvent(frame)
      if life != live:
        r.relay.closeStream()
        await tc.handlePeerEvent(r.relay.departure())
        replacement = tc.control()
        doAssert replacement.connGeneration != r.relay.connGeneration
        await tc.handlePeerEvent(frame)
        await tc.handlePeerEvent(r.relay.departure())
    if step < established: doAssert tc.hp.successes == 0, context
  let success = int(reply notin {noReply, afterClose})
  doAssert tc.peers[TargetKey] == winner and tc.peers.len == 2, context
  doAssert tc.connectedPeerCount == 2 - int(buffered) and tc.halfOpenCount == int(buffered), context
  doAssert tc.dhtDials.handshakes == 1 and tc.dhtDials.attempts == 1, context
  doAssert tc.hp.attempts == 1 and tc.hp.successes == success, context
  doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: 1, connects: success,
    probeConnects: success, probeSuccesses: success), context
  doAssert winner.source == (if success > 0: srcHolepunch else: srcIncoming), context
  doAssert winner.introducedBy == (if success > 0: r.relay.cachedAddr else: ""), context
  doAssert r.relay.relayedConnections == int(success > 0 and
    (life == live or (life == replaced and reply == established))), context
  if replacement != nil: doAssert replacement.relayedConnections == 0, context
  if not buffered:
    input.signalEof()
    departed = await tc.peerEvents.recv()
    doAssert departed.kind == pekDisconnected, context
  await tc.handlePeerEvent(departed)
  await tc.handlePeerEvent(connected)
  await tc.handlePeerEvent(departed)
  doAssert tc.connectedPeerCount == 1 and tc.halfOpenCount == 0 and TargetKey notin tc.peers, context
  doAssert not tc.hp.isExpected(TargetKey) and not tc.hp.isInFlight(TargetKey), context
  doAssert tc.rendezvousSlots.len == 0 and tc.dhtDials.handshakes == 1, context
  var successes = 0
  for event in tc.recentPeerEvents():
    if event.detail == "Holepunch connected":
      inc successes
      doAssert event.generation == winner.connGeneration and event.via == r.relay.cachedAddr, context
  doAssert successes == success and tc.hp.successes == success, context
  tc.releaseTransfers()
  return true

proc finishDial(p: PeerConn, transport: TransportKind, at: float) =
  privateAccess(PeerConn)
  p.pendingUtp = nil
  p.transport = transport
  p.state = psActive
  p.handshakeComplete = true
  p.handshakeAt = at

proc outbound(transport: TransportKind, reply: OutboundReply, buffered: bool): CpsFuture[bool] {.cps.} =
  # A direct uTP handshake can beat the relay, and a CONNECT that joins
  # an in-progress uTP dial must never get credit for its TCP fallback.
  let r = beginRace()
  let tc = r.tc
  let frame = r.response(if reply <= beforeGreeting: 2.5 else: 3.5)
  let context = $transport & " " & $reply & " buffered=" & $buffered
  if reply == whileDialing:
    await tc.handlePeerEvent(frame)
    doAssert r.dial.matchedConnect, context
  let p = r.dial
  p.finishDial(transport, r.origin + 3)
  let connected = PeerEvent(kind: pekConnected, peerAddr: TargetKey, connGeneration: p.connGeneration)
  if buffered: p.closeStream()
  if reply in {beforeGreeting, afterGreeting}: await tc.handlePeerEvent(frame)
  await tc.handlePeerEvent(connected)
  await tc.handlePeerEvent(connected)
  await tc.handlePeerEvent(frame)
  let success = transport == ptUtp and reply <= beforeGreeting
  let joined = int(success or reply == whileDialing)
  doAssert tc.hp.exchange == HolepunchExchange(requests: 1, probes: 1,
    connects: joined, probeConnects: joined, probeSuccesses: int(success),
    directWins: int(not success)), context
  doAssert p.source == (if success: srcHolepunch else: srcDht) and not p.matchedConnect, context
  doAssert p.introducedBy == (if success: r.relay.cachedAddr else: ""), context
  doAssert tc.hp.successes == int(success) and r.relay.relayedConnections == int(success), context
  doAssert tc.dhtDials.handshakes == 1 and not tc.hp.isExpected(TargetKey), context
  p.closeStream()
  await tc.handlePeerEvent(p.departure())
  doAssert tc.halfOpenCount == 0 and tc.connectedPeerCount == 1, context
  tc.releaseTransfers()
  return true

proc crossingFallback(step: ConnectionStep, closed, replyFirst: bool): CpsFuture[bool] {.cps.} =
  # A delayed introduction can arrive while a direct uTP dial has
  # already fallen back to TCP but has yet to receive a peer greeting.
  privateAccess(PeerConn)
  let r = beginRace()
  let tc = r.tc
  let frame = r.response(2.5)
  let old = r.dial
  old.pendingUtp = nil
  old.transport = ptTcp
  old.state = if step == stepTcpConnect: psConnecting else: psHandshaking
  old.connectionStep = step
  let context = $step & " closed=" & $closed & " replyFirst=" & $replyFirst
  if replyFirst: await tc.handlePeerEvent(frame)
  if closed:
    old.closeStream()
    await tc.handlePeerEvent(old.departure())
  let input = newBufferStream()
  tc.handleIncomingPeer(inputStream(input), TargetIp, TargetPort, ptUtp, incomingSynAt = r.origin + 3)
  let winner = tc.peers[TargetKey]
  doAssert winner != old and winner.inbound and old.state == psDisconnected, context
  if not replyFirst: await tc.handlePeerEvent(frame)
  await tc.handlePeerEvent(old.departure())
  doAssert tc.halfOpenCount == 1 and not tc.hasPeerSlot, context
  await input.write(encodeHandshake(r.relay.infoHash, generatePeerId()))
  for kind in [pekHandshake, pekConnected]:
    let event = await tc.peerEvents.recv()
    doAssert event.kind == kind
    await tc.handlePeerEvent(event)
  doAssert winner.introducedBy == r.relay.cachedAddr and winner.source == srcHolepunch, context
  doAssert r.relay.relayedConnections == 1 and tc.hp.successes == 1, context
  doAssert tc.hp.exchange.probeSuccesses == 1 and tc.hp.exchange.directWins == 0, context
  doAssert tc.dhtDials.handshakes == 1 and tc.connectedPeerCount == 2, context
  input.signalEof()
  let departure = await tc.peerEvents.recv()
  doAssert departure.kind == pekDisconnected
  await tc.handlePeerEvent(departure)
  tc.releaseTransfers()
  return true

proc greetingThenFailure(): CpsFuture[bool] {.cps.} =
  let r = beginRace()
  let tc = r.tc
  await tc.handlePeerEvent(r.response(2.5))
  doAssert r.dial.matchedConnect
  r.dial.finishDial(ptUtp, r.origin + 3)
  # A valid greeting preceded an extension write failure, so this is
  # no longer a crossed SYN. A later socket must start with no credit.
  r.dial.handshakeComplete = false
  r.dial.connectionStep = stepExtensions
  r.dial.closeStream()
  await tc.handlePeerEvent(r.dial.departure())
  doAssert not tc.hp.isExpected(TargetKey) and not tc.hp.isInFlight(TargetKey)
  let fresh = newBufferStream()
  tc.handleIncomingPeer(inputStream(fresh), TargetIp, TargetPort, ptUtp, incomingSynAt = epochTime())
  let current = tc.peers[TargetKey]
  doAssert current.source == srcIncoming and current.pendingIntroductions.len == 0
  doAssert not current.pendingDhtDial and not tc.hp.isExpected(TargetKey)
  await tc.handlePeerEvent(r.response(2.5))
  doAssert current.source == srcIncoming and tc.hp.successes == 0
  tc.releaseTransfers()
  return true

when defined(testHolepunchMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
else:
  discard getEventLoop()
for buffered in [false, true]:
  for transport in [ptUtp, ptTcp]:
    for reply in OutboundReply:
      doAssert runCps(withTimeout(outbound(transport, reply, buffered), 3000))
echo "PASS: 16 outbound uTP and TCP races credit only CONNECT received before the uTP greeting"
var cases = 0
for buffered in [false, true]:
  for loser in LoserAt:
    for life in RelayLife:
      for reply in ReplyAt:
        if reply == noReply and life != live: continue
        if reply == afterClose and not buffered: continue
        doAssert runCps(withTimeout(crossed(reply, loser, life, buffered), 3000))
        inc cases
echo "PASS: ", cases, " DHT crossed SYN, relay and buffered handshake orderings"
for step in [stepTcpConnect, stepHandshake]:
  for closed in [false, true]:
    for replyFirst in [false, true]:
      doAssert runCps(withTimeout(crossingFallback(step, closed, replyFirst), 3000))
echo "PASS: eight incoming uTP races across an incomplete TCP fallback"
doAssert runCps(withTimeout(greetingThenFailure(), 3000))
echo "PASS: a new endpoint owner cannot inherit an introduction after a failed extension write"
when defined(testHolepunchMt):
  loop.shutdownMtRuntime()
