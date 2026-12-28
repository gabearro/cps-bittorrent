## Drive actual PEX and rendezvous queues with a simulated clock. No sockets.
include cps/bittorrent/client
include holepunch_fixture

proc fixture(): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  result = localClient(TorrentMetainfo(info: info))
  result.utpMgr = UtpManager()

proc control(tc: TorrentClient, port: uint16, ip = "::1"): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.wasConnected = true
  result.transport = ptUtp
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi17e6:ut_pexi9eee")
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc introduce(tc: TorrentClient, relay: PeerConn, port: uint16, now: float) =
  tc.processPexPeers(@[("127.0.0.1", port)], @[uint8(pexHolepunch)], relay.cachedAddr, now)

proc expect(relay: PeerConn, port: uint16) =
  doAssert relay.commands.len == 1
  let msg = relay.commands.recv().read()
  doAssert msg.id == msgExtended and msg.extId == 17
  doAssert decodeHolepunchMsg(msg.extPayload) == rendezvousMsg("127.0.0.1", port)

const testTime = 10_000.0
const target = "127.0.0.1:6000"

block seedDiscoveryWhileReserved:
  for expired in [false, true]:
    let tc = fixture()
    tc.state = csSeeding
    tc.config.maxPeers = 3
    let relay = tc.control(5001)
    let now = epochTime()
    tc.hp.recordRelay(target, relay.cachedAddr, now)
    tc.scheduleHolepunches(now)
    doAssert tc.rendezvousSlots.len == 1
    let mark = getMonoTime()
    doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcPex, uint8(pexSeedOnly))
    for _ in 0 ..< SeedBurst[sdkSeed]:
      tc.recordSeedDial(tc.pendingPeers[0], mark)
    doAssert tc.queuePeerIfNeeded("203.0.113.2", 6881, srcPex, flagsPresent = true)
    doAssert tc.pendingPeers[0].seedOnlyHint
    if expired: tc.rendezvousSlots[0].sent -= RendezvousSlotSec
    let index = tc.nextDial()
    doAssert index >= 0 and tc.pendingPeers[index].downloaderHint
    doAssert tc.seedDialPlan(tc.pendingPeers[index], getMonoTime()).waitMs == 0
    doAssert tc.rendezvousSlots.len == (if expired: 0 else: 1)
    if not expired:
      tc.config.maxPeers = 2
      doAssert tc.nextDial() < 0
      doAssert tc.queuePeerIfNeeded("127.0.0.1", 6001, srcManual)
      doAssert tc.nextDial() < 0
      doAssert tc.queuePeerIfNeeded("127.0.0.1", 6000, srcManual)
      let joined = tc.nextDial()
      doAssert joined >= 0 and tc.nextPeer(joined).key == target
      tc.config.maxPeers = 3
      let spare = tc.nextDial()
      doAssert spare >= 0 and tc.pendingPeers[spare].downloaderHint
    tc.releaseTransfers()
  echo "PASS: active and expired introductions preserve ready seed referrals and reserved IPs"

proc racingPeer(tc: TorrentClient, port: uint16): PeerConn =
  result = newPeerConn("127.0.0.1", port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  result.source = srcDht
  result.utpManager = tc.utpMgr

block dhtRelaySelection:
  let tc = fixture()
  tc.dhtEnabled = true
  let wrong = tc.control(5000)
  wrong.infoHash[0] = wrong.infoHash[0] xor 1
  let first = tc.control(5001)
  let preferred = tc.control(5002)
  let now = epochTime()
  tc.hp.recordRelay(target, preferred.cachedAddr, now)
  tc.raceIntroduction(tc.racingPeer(6000), now)
  preferred.expect(6000)
  doAssert tc.recentPeerEvents(1)[0].phase == "Advertised by relay via PEX"
  doAssert tc.hp.needsConfirmation(target) and tc.hp.exchange.probes == 0
  let direct = tc.racingPeer(6001)
  tc.raceIntroduction(direct, now)
  first.expect(6001)
  doAssert tc.recentPeerEvents(1)[0].phase == "DHT target · No PEX hint"
  doAssert tc.hp.needsConfirmation(direct.cachedAddr)
  doAssert not tc.hp.hasRelay(direct.cachedAddr)
  tc.raceIntroduction(tc.racingPeer(6002), now + 1)
  doAssert tc.hp.attempts == 2
  tc.raceIntroduction(tc.racingPeer(6002), now + RelayResponseSec)
  preferred.expect(6002)
  doAssert wrong.commands.len == 0
  tc.hp.forgetRelay(first.cachedAddr)
  doAssert not tc.hp.isExpected(direct.cachedAddr)
  tc.releaseTransfers()
  echo "PASS: DHT prefers PEX, rotates eligible same-swarm relays and bounds speculative requests"

block racePrivacy:
  for reason in ["private", "preview", "probe", "disabled", "blocked", "no extension", "TCP only"]:
    let tc = fixture()
    tc.dhtEnabled = true
    let relay = tc.control(5100)
    let direct = tc.racingPeer(6100)
    case reason
    of "private": tc.isPrivate = true
    of "preview": tc.config.metadataOnly = true
    of "probe": tc.metadataProbe = true
    of "disabled": tc.config.enableHolepunch = false
    of "blocked": tc.config.setPeerBans(["::1"])
    of "no extension": relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi0eee")
    else: direct.utpManager = nil
    tc.raceIntroduction(direct, epochTime())
    doAssert relay.commands.len == 0 and tc.hp.attempts == 0, reason
    tc.releaseTransfers()
  echo "PASS: direct race honors privacy, capability, filtering and transport policy"

proc finalPex(peer: PeerConn): PeerEvent =
  let wire = encodePexMessage(
    @[("203.0.113.8", 6400'u16), ("192.0.2.9", 6401'u16), ("10.0.0.1", 6402'u16)],
    @[uint8(pexHolepunch), 0, 0], [],
    @[("2001:db8::8", 6403'u16)], @[uint8(pexHolepunch)])
  PeerEvent(kind: pekExtMessage, peerAddr: peer.cachedAddr, connGeneration: peer.connGeneration,
            extName: UtPexName, extPayload: wire)

proc consume(tc: TorrentClient, event: sink PeerEvent) =
  runCps(lock(tc.mtx))
  try:
    let task = tc.handlePeerEvent(move(event))
    runCps(task)
    task.read()
  finally:
    unlock(tc.mtx)

block bufferedDeclines:
  # The reader can reach EOF or decode a withdrawal before the client
  # handles an earlier ERROR. Only a negotiated, matching frame counts.
  discard getEventLoop()
  type Frame = enum valid, staleTime, staleGeneration, staleId, wrongPort,
                    wrongSwarm, policyClosed, afterClose
  for eof in [false, true]:
    for frame in Frame:
      if not eof and frame == afterClose: continue
      let tc = fixture()
      tc.config.maxPeers = 2
      let relay = tc.control(5001)
      relay.connGeneration = 11
      let sent = epochTime() - 0.5
      relay.connectedAt = sent - 1
      tc.introduce(relay, 6000, sent)
      tc.scheduleHolepunches(sent)
      relay.expect(6000)
      var msg = PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
        connGeneration: relay.connGeneration, extName: UtHolepunchName,
        hpLocalId: tc.localExtensions.localId(UtHolepunchName), hpReceivedAt: sent + 0.2,
        extPayload: encodeHolepunchMsg(errorMsg("127.0.0.1", 6000, HpErrNotConnected)))
      if eof: relay.closeStream()
      else: relay.extensions.decodeExtHandshake("d1:md12:ut_holepunchi0eee")
      case frame
      of valid: discard
      of staleTime: msg.hpReceivedAt = sent - 0.1
      of staleGeneration: inc msg.connGeneration
      of staleId: inc msg.hpLocalId
      of wrongPort: msg.extPayload = encodeHolepunchMsg(errorMsg("127.0.0.1", 6001, HpErrNotConnected))
      of wrongSwarm: inc relay.infoHash[0]
      of policyClosed: relay.closedByPolicy = true
      of afterClose: relay.transportClosedAt = sent + 0.1
      tc.consume(msg)
      tc.consume(msg)
      let context = $frame & " eof=" & $eof
      doAssert tc.hp.exchange.declines == int(frame == valid), context
      doAssert tc.hp.isExpected(target) == (frame != valid), context
      doAssert relay.commands.len == 0 and tc.halfOpenCount == 0, context
      if frame == valid:
        doAssert tc.rendezvousSlots.len == 0 and tc.hp.successes == 0, context
        if eof:
          tc.consume(PeerEvent(kind: pekDisconnected, peerAddr: relay.cachedAddr,
            connGeneration: relay.connGeneration))
        else:
          tc.consume(PeerEvent(kind: pekExtHandshake, peerAddr: relay.cachedAddr,
            connGeneration: relay.connGeneration, extRegistry: relay.extensions))
        doAssert not tc.hp.mayRequest(target, relay.cachedAddr, sent + 45), context
        doAssert tc.hp.mayRequest(target, relay.cachedAddr, epochTime() + DefaultErrorBackoffSec), context
      tc.releaseTransfers()
  echo "PASS: negotiated refusals survive buffered EOF and withdrawal exactly once"

block transportReports:
  discard getEventLoop()
  let tc = fixture()
  let a = tc.control(5011)
  let b = tc.control(5012)
  let hints = uint8(pexUtp) or uint8(pexHolepunch)
  let v4 = @[("192.0.2.41", 6001'u16)]
  let v6 = @[("2001:0db8:0:0:0:0:0:41", 6001'u16)]
  let k4 = "192.0.2.41:6001"
  let k6 = "[2001:db8::41]:6001"
  tc.processPexPeers(v4, @[hints], a.cachedAddr)
  tc.processPexPeers(v6, @[hints], a.cachedAddr)
  tc.processPexPeers(v4, @[], a.cachedAddr)
  doAssert tc.pexPeerFlags[k4] == hints and tc.hp.hasRoute(k4, a.cachedAddr)
  tc.processPexPeers(v4, @[uint8(pexUtp)], b.cachedAddr)
  tc.processPexPeers(@[("::ffff:192.0.2.41", 6001'u16)], @[0'u8], a.cachedAddr)
  doAssert tc.pexPeerFlags[k4] == uint8(pexUtp) and not tc.hp.hasRelay(k4)
  tc.processPexPeers(v4, @[0'u8], b.cachedAddr)
  doAssert k4 notin tc.pexPeerFlags and k4 notin tc.pexReports
  let pending = tc.nextPeer(tc.nextDial())
  doAssert pending.key == k4 and tc.dialPexFlags(k4, pending.pexFlags) == 0
  tc.consume(PeerEvent(kind: pekExtMessage, peerAddr: a.cachedAddr, extName: UtPexName,
    extPayload: encodePexMessage([], [], [], [], [], @[("2001:db8::41", 6001'u16)])))
  doAssert not tc.hp.hasRelay(k6) and tc.pexReports.len == 0 and tc.pexTargets.len == 0

  # Negotiated capabilities supersede referrals on an established connection.
  let live = tc.control(6001, v4[0][0])
  live.transport = ptTcp
  live.handledExtHandshake = true
  live.pexFlags = uint8(pexHolepunch)
  tc.processPexPeers(v4, @[hints], a.cachedAddr)
  tc.processPexPeers(v4, @[hints], b.cachedAddr)
  doAssert live.pexHasUtp and live.pexHasHolepunch
  b.extensions.decodeExtHandshake("d1:md6:ut_pexi0eee")
  tc.consume(PeerEvent(kind: pekExtHandshake, peerAddr: b.cachedAddr, extRegistry: b.extensions))
  doAssert b.cachedAddr notin tc.pexTargets and tc.hp.hasRoute(k4, a.cachedAddr)
  doAssert live.pexHasUtp and not tc.hp.hasRoute(k4, b.cachedAddr)
  tc.consume(PeerEvent(kind: pekDisconnected, peerAddr: a.cachedAddr))
  doAssert not live.pexHasUtp and live.pexHasHolepunch
  doAssert (tc.pexFlagsFor(live) and uint8(pexUtp)) == 0
  doAssert tc.pexTargets.len == 0 and tc.pexReports.len == 0
  tc.releaseTransfers()
  echo "PASS: PEX transport flags survive independent reports, never withdrawals, drops or relay EOF"

block boundedTransportHints:
  let tc = fixture()
  for i in 0 .. MaxPexPeerFlags:
    tc.updatePexTransport($i, "r", 0)
  doAssert tc.pexReports.len == 0 and tc.pexTargets.len == 0
  for i in 0 .. MaxPexPeerFlags:
    tc.updatePexTransport($i, "r", uint8(pexUtp))
  doAssert tc.pexReports.len == MaxPexPeerFlags
  for i in 1 .. MaxRelaysPerTarget:
    tc.updatePexTransport("0", $i, uint8(pexUtp))
  doAssert tc.pexReports["0"].sources.len == MaxRelaysPerTarget
  doAssert tc.dialPexFlags("1", uint8(pexHolepunch)) == PexTransportMask
  tc.forgetPexTransport("r")
  doAssert tc.pexPeerFlags["1"] == uint8(pexHolepunch)
  doAssert tc.pexReports.len == 1
  tc.forgetPexTarget("0")
  doAssert tc.pexReports.len == 0 and tc.pexTargets.len == 0
  tc.releaseTransfers()
  echo "PASS: PEX hints are bounded and preserve explicit caller flags"

block establishedSeedCooldown:
  discard getEventLoop()
  type Path = enum queuedPex, freshPex, dhtRace, remoteSeed, healthyClose
  for path in Path:
    let tc = fixture()
    doAssert tc.pieceMgr.receiveBlock(0, 0, "data", sample = false)
    tc.pieceMgr.applyVerification(0, true)
    tc.state = csSeeding
    tc.dhtEnabled = true
    let relay = tc.control(5001)
    relay.connGeneration = 1
    let port = 6000'u16
    template sendControl(msg: HolepunchMsg) =
      tc.consume(PeerEvent(kind: pekExtMessage, peerAddr: relay.cachedAddr,
        connGeneration: relay.connGeneration, extName: UtHolepunchName,
        extPayload: encodeHolepunchMsg(msg), hpReceivedAt: epochTime()))
    tc.introduce(relay, port, epochTime())
    tc.scheduleHolepunches(epochTime())
    relay.expect(port)
    if path != healthyClose:
      sendControl(errorMsg("127.0.0.1", port, HpErrNotConnected))
      doAssert tc.hp.exchange.declines == 1
    # A reciprocal invitation can match an independent inbound handshake.
    let peer = tc.control(port, "127.0.0.1")
    peer.connGeneration = 2
    peer.inbound = true
    peer.source = srcIncoming
    peer.incomingSynAt = peer.connectedAt
    peer.handshakeComplete = true
    peer.connectionStep = stepSession
    tc.accountEstablishedRoute(peer)
    sendControl(connectMsg("127.0.0.1", port))
    doAssert peer.source == srcHolepunch and peer.introducedBy == relay.cachedAddr
    doAssert tc.hp.successes == 1
    if path == healthyClose: peer.bytesUploaded = BlockSize
    if path == remoteSeed:
      tc.consume(PeerEvent(kind: pekHaveAll, peerAddr: target, connGeneration: 2))
      doAssert peer.markedSeedAt > 0
    if path == queuedPex: tc.introduce(relay, port, epochTime())
    peer.state = psDisconnected
    peer.transportClosedAt = epochTime()
    tc.consume(PeerEvent(kind: pekDisconnected, peerAddr: target, connGeneration: 2))
    doAssert target notin tc.peers and target notin tc.failedPeers
    if path == dhtRace:
      tc.raceIntroduction(tc.racingPeer(port), epochTime())
    else:
      if path != queuedPex: tc.introduce(relay, port, epochTime())
      tc.scheduleHolepunches(epochTime())
    doAssert tc.hp.exchange.requests == 1 and relay.commands.len == 0, $path
    let closed = epochTime()
    let delay = if path == healthyClose: DefaultRetrySec else: DefaultErrorBackoffSec
    doAssert not tc.hp.mayRequest(target, relay.cachedAddr, closed + delay - 1)
    doAssert tc.hp.mayRequest(target, relay.cachedAddr, closed + delay)
    let other = tc.control(5002)
    tc.introduce(other, port, closed)
    tc.scheduleHolepunches(closed)
    if path == remoteSeed:
      # The target explicitly sent HAVE_ALL. Its recent closure should
      # suppress a fresh dial through *any* relay, even after an error.
      doAssert target in tc.knownSeeders and other.commands.len == 0
      doAssert tc.deferKnownSeed(target, closed + SeedRetryDelaySec - 1, freshHint = true)
      doAssert not tc.deferKnownSeed(target, closed + SeedRetryDelaySec + 1, freshHint = true)
      tc.scheduleHolepunches(closed + SeedRetryDelaySec + 1)
    other.expect(port)
    doAssert relay.commands.len == 0
    tc.releaseTransfers()
  echo "PASS: closing an established introduction while seeding suppresses immediate PEX and DHT retries"

block relayPacing:
  let tc = fixture()
  tc.dhtEnabled = true
  let relay = tc.control(5001)
  let now = epochTime()
  tc.raceIntroduction(tc.racingPeer(6000), now)
  relay.expect(6000)
  # With only one possible relay, advancing the swarm-wide 5 s window
  # cannot turn it into the default destination of every DHT guess.
  tc.raceIntroduction(tc.racingPeer(6001), now + RelayResponseSec)
  doAssert relay.commands.len == 0
  let other = tc.control(5002)
  tc.raceIntroduction(tc.racingPeer(6001), now + RelayResponseSec)
  other.expect(6001)
  # A real PEX hint can still use the original relay for a different peer.
  tc.hp.recordRelay("127.0.0.1:6002", relay.cachedAddr, now + 6)
  tc.raceIntroduction(tc.racingPeer(6002), now + 6)
  relay.expect(6002)
  tc.hp.forgetRelay(other.cachedAddr)
  other.state = psDisconnected
  tc.raceIntroduction(tc.racingPeer(6003), now + DefaultRetrySec)
  relay.expect(6003)
  tc.releaseTransfers()
  echo "PASS: DHT guesses rotate across relays and preserve capacity for explicit routes"

block spreadAdvertisedTargets:
  let tc = fixture()
  tc.dhtEnabled = true
  let a = tc.control(5001)
  let b = tc.control(5002)
  let c = tc.control(5003)
  let now = epochTime()
  for i, relay in [a, b, c]:
    let port = (6000 + i).uint16
    # All three PEX lists have the same ordering for all the targets.
    for hint in [a, b, c]:
      tc.hp.recordRelay("127.0.0.1:" & $port, hint.cachedAddr, now)
    if i == 1: tc.scheduleHolepunches(now)
    else: tc.raceIntroduction(tc.racingPeer(port), now)
    relay.expect(port)
  doAssert tc.hp.exchange.requests == 3 and tc.hp.exchange.probes == 0
  tc.releaseTransfers()
  echo "PASS: scheduled and racing requests share the load across equally good PEX routes"

block rollingRelayBudget:
  var hp = initHolepunchState()
  let relay = "[::1]:5000"
  hp.recordAttempt("a", relay, testTime, 1, unconfirmed = true)
  hp.recordAttempt("b", relay, testTime + 4, 1)
  hp.recordAttempt("c", relay, testTime + 4, 1)
  hp.forgetRelay(relay)
  doAssert not hp.mayRequest("d", relay, testTime + 4.5)
  doAssert hp.mayRequest("d", relay, testTime + 5)
  hp.recordAttempt("d", relay, testTime + 5, 2)
  doAssert not hp.mayRequest("e", relay, testTime + 5.1)
  doAssert hp.mayRequest("e", relay, testTime + 9)
  doAssert not hp.mayRequest("e", relay, testTime + 9, blind = true)
  doAssert hp.mayRequest("e", relay, testTime + DefaultRetrySec, blind = true)
  hp.clearPending()
  doAssert hp.mayRequest("a", relay, testTime + 6, blind = true)
  echo "PASS: rolling relay limits survive reconnects and prevent split-window bursts"

block pairQuiet:
  var hp = initHolepunchState()
  let ip6 = "[::1]:6000"
  let relay = "[::1]:5000"
  hp.recordAttempt(ip6, relay, testTime, 3)
  hp.relayError(ip6, relay, HpErrNotConnected, testTime + 1)
  hp.removeTarget(ip6)
  hp.forgetRelay(relay)
  hp.recordRelay(ip6, relay, testTime + 3)
  doAssert not hp.mayRequest(ip6, relay, testTime + 4)
  doAssert hp.mayRequest(ip6, "127.0.0.1:6001", testTime + 4)
  doAssert hp.mayRequest("[::1]:6001", relay, testTime + 4)
  hp.cleanupExpired(testTime + DefaultRetrySec)
  doAssert not hp.mayRequest(ip6, relay, testTime + DefaultRetrySec)
  doAssert hp.mayRequest(ip6, relay, testTime + 1 + DefaultErrorBackoffSec)
  hp.recordDisconnect(ip6, introducedBy = relay, nowTs = testTime + 200)
  doAssert not hp.mayRequest(ip6, relay, testTime + 201)
  hp.clearPending()
  doAssert hp.mayRequest(ip6, relay, testTime + 201)
  echo "PASS: per-route IPv6 cooldown survives withdrawal, success and endpoint reuse but not shutdown"

block finalContacts:
  discard getEventLoop()
  for connected in [true, false]:
    let tc = fixture()
    tc.state = csSeeding
    tc.config.maxPeers = 1
    tc.config.setPeerBans(["192.0.2.9"])
    let sender = tc.control(6404)
    sender.handshakeComplete = true
    sender.connGeneration = 7
    if not connected:
      # The reader can finish before even pekConnected reaches the client.
      sender.wasConnected = false
      tc.connectedPeerCount = 0
      tc.halfOpenCount = 1
    let message = sender.finalPex()
    sender.closeStream()
    if not connected:
      tc.consume(PeerEvent(kind: pekConnected, peerAddr: sender.cachedAddr, connGeneration: 7))
    tc.consume(message)
    doAssert tc.pexPeersReceived == 2 and tc.pendingPeers.len == 2
    for key in ["203.0.113.8:6400", "[2001:db8::8]:6403"]:
      doAssert key in tc.pendingPeerKeys and not tc.hp.hasRelay(key)
    doAssert sender.commands.len == 0 and not tc.hasPeerSlot
    tc.consume(PeerEvent(kind: pekDisconnected, peerAddr: sender.cachedAddr, connGeneration: 7))
    doAssert tc.hasPeerSlot and tc.pendingPeers.len == 2
    tc.releaseTransfers()
  echo "PASS: PEX received immediately before EOF preserves eligible contacts without a dead relay"

block ignoredFinalContacts:
  type Reason = enum staleGeneration, noHandshake, noExtensions, withdrawn, localDisabled,
    wrongSwarm, privateNow, pexOff, blockedSender, policyClosed, rotated, stopped, malformed
  for reason in Reason:
    let tc = fixture()
    let sender = tc.control(6404)
    sender.connGeneration = 7
    var message = sender.finalPex()
    sender.closeStream()
    case reason
    of staleGeneration: inc sender.connGeneration
    of noHandshake: sender.wasConnected = false
    of noExtensions: sender.peerSupportsExtensions = false
    of withdrawn: sender.extensions.decodeExtHandshake("d1:md6:ut_pexi0eee")
    of localDisabled: sender.extensions.unregisterExtension(UtPexName)
    of wrongSwarm: inc sender.infoHash[0]
    of privateNow: tc.isPrivate = true
    of pexOff: tc.config.enablePex = false
    of blockedSender: tc.config.setPeerBans([sender.ip])
    of policyClosed: sender.closedByPolicy = true
    of rotated: sender.slotRotated = true
    of stopped: tc.state = csStopping
    of malformed: message.extPayload = "invalid"
    tc.consume(move(message))
    doAssert tc.pexPeersReceived == 0 and tc.pendingPeers.len == 0 and tc.pexPeerFlags.len == 0, $reason
    tc.releaseTransfers()
  echo "PASS: final PEX still requires a current, authorized connection and a valid message"

block silentRelay:
  let tc = fixture()
  let a = tc.control(5001)
  let b = tc.control(5002)
  let c = tc.control(5003)
  for relay in [a, b, c]: tc.introduce(relay, 6000, testTime)
  tc.scheduleHolepunches(testTime)
  a.expect(6000)
  tc.scheduleHolepunches(testTime + RelayResponseSec - 0.1)
  doAssert tc.hp.attempts == 1 and tc.hp.expectedFrom(target, a.cachedAddr, testTime)
  tc.scheduleHolepunches(testTime + RelayResponseSec)
  b.expect(6000)
  tc.hp.relayError(target, a.cachedAddr, HpErrNoSupport, testTime + RelayResponseSec)
  doAssert tc.hp.lastError == "" and tc.hp.expectedFrom(target, b.cachedAddr, testTime + RelayResponseSec)
  tc.scheduleHolepunches(testTime + 2 * RelayResponseSec)
  c.expect(6000)
  tc.scheduleHolepunches(testTime + DefaultRetrySec - 0.1)
  doAssert tc.hp.attempts == 3
  tc.scheduleHolepunches(testTime + DefaultRetrySec)
  a.expect(6000)
  let dial = testTime + DefaultRetrySec + 1
  tc.hp.markInFlight(target, dial)
  tc.hp.recordDisconnect(target, preserveAttempt = true)
  tc.scheduleHolepunches(dial + DefaultExpectedSec - 0.1)
  doAssert tc.hp.attempts == 4 and tc.hp.isExpected(target, dial)
  tc.hp.cleanupExpired(dial + DefaultExpectedSec)
  tc.scheduleHolepunches(dial + DefaultExpectedSec)
  b.expect(6000)
  tc.releaseTransfers()
  echo "PASS: silent relay rotates without resetting cooldown or overlapping a simultaneous open"

block explicitErrors:
  for code in [HpErrNoSuchPeer, HpErrNotConnected, HpErrNoSupport, HpErrNoSelf]:
    let tc = fixture()
    let a = tc.control(5001)
    let b = tc.control(5002)
    tc.introduce(a, 6000, testTime)
    tc.scheduleHolepunches(testTime)
    a.expect(6000)
    tc.hp.relayError(target, a.cachedAddr, code, testTime)
    doAssert not tc.hp.hasRelay(target) and tc.hp.lastError == errorName(code)
    for i in 1..3:
      tc.introduce(a, 6000, testTime + i.float)
      tc.scheduleHolepunches(testTime + i.float)
    doAssert tc.hp.attempts == 1 and not tc.hp.hasRelay(target)
    tc.introduce(b, 6000, testTime + 4)
    tc.scheduleHolepunches(testTime + 4)
    b.expect(6000)
    tc.hp.relayError(target, b.cachedAddr, code, testTime + 4)
    tc.hp.cleanupExpired(testTime + DefaultErrorBackoffSec)
    doAssert not tc.hp.hasRelay(target)
    tc.introduce(b, 6000, testTime + DefaultErrorBackoffSec)
    doAssert not tc.hp.hasRelay(target)
    tc.introduce(a, 6000, testTime + DefaultErrorBackoffSec)
    tc.scheduleHolepunches(testTime + DefaultErrorBackoffSec)
    a.expect(6000)
    tc.hp.recordSuccess(target)
    doAssert not tc.hp.hasRelay(target) and not tc.hp.isExpected(target, testTime)
    tc.releaseTransfers()
  echo "PASS: explicit errors retire only the selected relay and stale PEX repeats cannot undo them"

block fairTargets:
  let tc = fixture()
  let relay = tc.control(5001)
  tc.config.maxPeers = 2
  for port in 6000'u16..6009'u16: tc.introduce(relay, port, testTime)
  # With one free slot, earlier targets become eligible again before the
  # final targets get a chance. A scan restarting at the front starves them.
  for n in 0..9:
    tc.scheduleHolepunches(testTime + n.float * DefaultRetrySec)
    relay.expect((6000 + n).uint16)
  tc.hp.removeTarget("127.0.0.1:6001")
  tc.hp.removeRelay("127.0.0.1:6002", relay.cachedAddr)
  tc.hp.forgetRelay(relay.cachedAddr)
  for key in tc.hp.relayTargets: doAssert false, key
  tc.introduce(relay, 6100, testTime)
  tc.scheduleHolepunches(testTime)
  relay.expect(6100)
  tc.hp.clearPending()
  for key in tc.hp.relayTargets: doAssert false, key
  tc.releaseTransfers()
  echo "PASS: round robin covers every target under contention and cleans up removed routes"

block endpointChecks:
  let tc = fixture()
  let relay = tc.control(5001)
  let other = tc.control(5002, "192.0.2.1")
  for ip in ["0.0.0.0", "224.1.1.1", "10.1.2.3", "::", "fe80::1", "::ffff:10.1.2.3"]:
    tc.processPexPeers(@[(ip, 6000'u16)], @[uint8(pexHolepunch)], relay.cachedAddr, testTime)
  tc.introduce(relay, 0, testTime)
  tc.introduce(other, 6000, testTime)
  doAssert tc.pexPeerFlags.len == 0 and not tc.hp.hasRelay(target)
  let busy = tc.control(5003, "127.0.0.1")
  tc.introduce(relay, 6000, testTime)
  tc.scheduleHolepunches(testTime)
  doAssert tc.hp.attempts == 0
  tc.releasePeerSlot(busy.cachedAddr)
  tc.processPexPeers(@[("127.0.0.1", 6000'u16)], @[uint8(pexUtp)], relay.cachedAddr, testTime)
  doAssert not tc.hp.hasRelay(target)
  tc.introduce(relay, 6000, testTime)
  tc.scheduleHolepunches(testTime)
  relay.expect(6000)
  tc.releaseTransfers()
  let dual = fixture()
  let upstream = dual.control(5001, "127.0.0.1")
  discard dual.control(5002, "0:0:0:0:0:0:0:1")
  dual.processPexPeers(@[("::1", 6001'u16)], @[uint8(pexHolepunch)], upstream.cachedAddr, testTime)
  doAssert dual.hp.hasRelay("[::1]:6001")
  dual.scheduleHolepunches(testTime)
  doAssert dual.hp.attempts == 0
  dual.releaseTransfers()
  echo "PASS: invalid, withdrawn and currently undialable relay endpoints do not waste attempts"

block hintPressure:
  let tc = fixture()
  let relay = tc.control(5001)
  tc.introduce(relay, 6000, testTime)
  tc.scheduleHolepunches(testTime)
  relay.expect(6000)
  for i in 0 ..< MaxPexPeerFlags + 10:
    tc.pexPeerFlags[peerKey("127.0.0.1", (8000 + i).uint16)] = uint8(pexUtp)
  tc.cleanupStaleTables()
  doAssert tc.pexPeerFlags.len == MaxPexPeerFlags and target in tc.pexPeerFlags
  doAssert tc.hp.expectedFrom(target, relay.cachedAddr, testTime)
  tc.hp.relayError(target, relay.cachedAddr, HpErrNotConnected, testTime)
  tc.pexPeerFlags["127.0.0.1:800"] = uint8(pexUtp)
  tc.cleanupStaleTables()
  tc.introduce(relay, 6000, testTime + 1)
  doAssert not tc.hp.hasRelay(target)
  tc.introduce(relay, 6001, testTime + 1)
  # Transport hint eviction must not invalidate an independent live route.
  tc.pexPeerFlags.clear()
  tc.scheduleHolepunches(testTime + 1)
  relay.expect(6001)
  tc.releaseTransfers()
  echo "PASS: hint eviction preserves active rendezvous, independent routes and rejected-route cooldown"

proc takePex(peer: PeerConn): PexMessage =
  doAssert peer.commands.len == 1
  let wire = peer.commands.recv().read()
  doAssert wire.id == msgExtended and wire.extId == 9
  result = decodePexMessage(wire.extPayload)
  doAssert result.added.len == result.addedFlags.len
  doAssert result.added6.len == result.added6Flags.len
  doAssert result.added.len + result.added6.len + result.dropped.len +
    result.dropped6.len <= MaxPexPeers

block individualPex:
  let tc = fixture()
  let first = tc.control(7010)
  tc.nextPexRound()
  doAssert first.commands.len == 0
  let second = tc.control(7020, "127.0.0.1")
  tc.nextPexRound()
  doAssert first.takePex().added == @[(second.ip, second.port)]
  doAssert second.takePex().added6 == @[(first.ip, first.port)]
  let late = tc.control(7030)
  late.peerSupportsExtensions = false
  tc.nextPexRound()
  doAssert first.takePex().added6 == @[(late.ip, late.port)]
  doAssert second.takePex().added6 == @[(late.ip, late.port)]
  late.peerSupportsExtensions = true
  tc.nextPexRound()
  let baseline = late.takePex()
  doAssert baseline.added == @[(second.ip, second.port)]
  doAssert baseline.added6 == @[(first.ip, first.port)]
  doAssert first.commands.len == 0 and second.commands.len == 0
  tc.nextPexRound()
  doAssert late.commands.len == 0
  # Failed writes must not advance the individual recipient's view.
  late.commands.close()
  second.extensions.decodeExtHandshake("d1:md12:ut_holepunchi0eee")
  tc.nextPexRound()
  doAssert second.commands.len == 0
  let changed = first.takePex()
  doAssert changed.added == @[(second.ip, second.port)]
  doAssert (changed.addedFlags[0] and uint8(pexHolepunch)) == 0
  late.commands = newAsyncChannel[PeerMessage]()
  tc.nextPexRound()
  doAssert late.takePex() == changed and first.commands.len == 0
  tc.releasePeerSlot(second.cachedAddr)
  tc.nextPexRound()
  doAssert first.takePex().dropped == @[(second.ip, second.port)]
  doAssert late.takePex().dropped == @[(second.ip, second.port)]
  doAssert second.cachedAddr notin tc.sentPex
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  doAssert tc.sentPex.len == 0 and tc.lastPex[srPrimary] == nil
  tc.releaseTransfers()
  echo "PASS: PEX excludes the recipient, supplies late baselines and retries missed capability updates"

block boundedPex:
  let tc = fixture()
  let receiver = tc.control(7100)
  for i in 1..2 * MaxPexPeers + 5:
    let peer = tc.control((7100 + i).uint16, if i mod 2 == 0: "127.0.0.1" else: "::1")
    peer.peerSupportsExtensions = false
  var seen: HashSet[CompactPeer]
  for expected in [MaxPexPeers, MaxPexPeers, 5]:
    tc.nextPexRound()
    let msg = receiver.takePex()
    doAssert msg.added.len + msg.added6.len == expected
    for endpoint in msg.added & msg.added6:
      doAssert endpoint.port != receiver.port and endpoint notin seen
      seen.incl(endpoint)
  doAssert seen.len == 2 * MaxPexPeers + 5
  for endpoint in seen: tc.releasePeerSlot(peerKey(endpoint.ip, endpoint.port))
  for expected in [MaxPexPeers, MaxPexPeers, 5]:
    tc.nextPexRound()
    let msg = receiver.takePex()
    doAssert msg.dropped.len + msg.dropped6.len == expected
    for endpoint in msg.dropped & msg.dropped6:
      doAssert endpoint in seen
      seen.excl(endpoint)
  tc.nextPexRound()
  doAssert seen.len == 0 and receiver.commands.len == 0
  tc.releaseTransfers()
  doAssert tc.sentPex.len == 0
  echo "PASS: mixed IPv4 and IPv6 updates deliver each change once within the per-message cap"

proc receiveView(peer: PeerConn, known: var HashSet[CompactPeer],
                 live: HashSet[CompactPeer]) =
  let update = peer.takePex()
  for address in update.dropped & update.dropped6:
    doAssert address in known and address notin live
    known.excl(address)
  for address in update.added & update.added6:
    doAssert address != (peer.ip, peer.port)
    doAssert address in live and address notin known
    known.incl(address)

block sharedBatches:
  let tc = fixture()
  const count = 2 * MaxPexPeers + 20
  var peers: seq[PeerConn]
  var live: HashSet[CompactPeer]
  var known = newSeq[HashSet[CompactPeer]](count)
  for i in 0 ..< count:
    let peer = tc.control((8000 + i).uint16, if i mod 2 == 0: "::1" else: "127.0.0.1")
    peers.add(peer)
    live.incl((peer.ip, peer.port))
  for round in 0..2:
    tc.nextPexRound()
    let shared = tc.sentPex[peers[0].cachedAddr].roster
    for i, peer in peers:
      doAssert tc.sentPex[peer.cachedAddr].roster == shared
      peer.receiveView(known[i], live)
  tc.nextPexRound()
  for i, peer in peers:
    doAssert known[i].len == count - 1 and peer.commands.len == 0
  tc.releaseTransfers()
  echo "PASS: every recipient gets the complete swarm from shared batches without learning itself"

block changingSwarm:
  let tc = fixture()
  var a = tc.control(7300)
  let b = tc.control(7301)
  b.peerSupportsExtensions = false
  var live = [(a.ip, a.port), (b.ip, b.port)].toHashSet
  var seenA, seenB: HashSet[CompactPeer]
  for port in 7302'u16..7430'u16:
    let peer = tc.control(port, if port mod 2 == 0: "::1" else: "127.0.0.1")
    peer.peerSupportsExtensions = false
    live.incl((peer.ip, peer.port))
  tc.nextPexRound()
  a.receiveView(seenA, live)
  doAssert b.commands.len == 0
  b.peerSupportsExtensions = true
  for i in 0..2:
    tc.nextPexRound()
    if a.commands.len > 0: a.receiveView(seenA, live)
    b.receiveView(seenB, live)
  doAssert seenA.len == live.len - 1 and seenB.len == live.len - 1
  # Miss a full update on one connection only, while most peers retire.
  a.commands = newAsyncChannel[PeerMessage](1)
  doAssert a.commands.trySend(chokeMsg())
  for port in 7302'u16..7410'u16:
    let ip = if port mod 2 == 0: "::1" else: "127.0.0.1"
    tc.releasePeerSlot(peerKey(ip, port))
    live.excl((ip, port))
  tc.nextPexRound()
  b.receiveView(seenB, live)
  doAssert a.commands.recv().read().id == msgChoke
  let late = tc.control(7500)
  late.peerSupportsExtensions = false
  live.incl((late.ip, late.port))
  for i in 0..2:
    tc.nextPexRound()
    a.receiveView(seenA, live)
    if b.commands.len > 0: b.receiveView(seenB, live)
  doAssert seenA.len == live.len - 1 and seenB.len == live.len - 1
  # A new connection at the same endpoint needs a complete fresh baseline.
  tc.releasePeerSlot(a.cachedAddr)
  a = tc.control(7300)
  seenA.clear()
  tc.nextPexRound()
  a.receiveView(seenA, live)
  doAssert seenA.len == live.len - 1 and b.commands.len == 0
  tc.releaseTransfers()
  echo "PASS: independent PEX windows converge after churn, queue pressure and a same-address reconnect"

block pacedInitialPex:
  let tc = fixture()
  let first = tc.control(7601)
  let now = getMonoTime()
  template atMs(ms: int): MonoTime = now + initDuration(milliseconds = ms)
  tc.runPexUpdate(now)
  doAssert first.commands.isEmpty
  let second = tc.control(7602, "127.0.0.1")
  second.wasConnected = false
  tc.runPexUpdate(atMs(1))
  doAssert first.commands.isEmpty and second.commands.isEmpty
  second.wasConnected = true
  second.commands = newAsyncChannel[PeerMessage](1)
  doAssert second.commands.trySend(chokeMsg())
  doAssert tc.runPexUpdate(atMs(2)) == 1000
  doAssert first.takePex().added == @[(second.ip, second.port)]
  doAssert second.commands.recv().read().id == msgChoke
  # Empty deltas, half-open peers and failed sends did not use a minute.
  doAssert tc.runPexUpdate(atMs(1002)) == PexIntervalMs - 1000
  doAssert second.takePex().added6 == @[(first.ip, first.port)]
  let third = tc.control(7603)
  tc.runPexUpdate(atMs(2002))
  let initial = third.takePex()
  doAssert initial.added == @[(second.ip, second.port)]
  doAssert initial.added6 == @[(first.ip, first.port)]
  third.extensions.decodeExtHandshake("d1:md6:ut_pexi0eee")
  tc.runPexUpdate(atMs(3002))
  third.extensions.decodeExtHandshake("d1:md6:ut_pexi9eee")
  doAssert tc.runPexUpdate(atMs(PexIntervalMs + 1)) == 1
  doAssert first.commands.isEmpty and second.commands.isEmpty and third.commands.isEmpty
  tc.runPexUpdate(atMs(PexIntervalMs + 2))
  doAssert first.takePex().added6 == @[(third.ip, third.port)]
  doAssert second.commands.isEmpty and third.commands.isEmpty
  tc.runPexUpdate(atMs(PexIntervalMs + 1002))
  doAssert second.takePex().added6 == @[(third.ip, third.port)]
  doAssert first.commands.isEmpty and third.commands.isEmpty
  tc.runPexUpdate(atMs(PexIntervalMs + 2002))
  doAssert third.takePex() == initial
  tc.releaseTransfers()
  echo "PASS: first useful PEX delta, queue retries and BEP 10 renegotiation obey independent send clocks"

block unresolvedMagnet:
  var config = defaultConfig()
  config.enablePex = true
  let tc = newMagnetClient(default(array[20, byte]), @[], config = config)
  tc.state = csDownloading
  let a = tc.control(7611)
  let b = tc.control(7612)
  tc.runPexUpdate()
  doAssert a.commands.isEmpty and b.commands.isEmpty and tc.sentPex.len == 0
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  tc.runPexUpdate()
  doAssert tc.sentPex.len == 0
  for peer in [a, b]:
    # Private gating may send a BEP 10 update withdrawing ut_pex.
    while not peer.commands.isEmpty:
      let wire = peer.commands.recv().read()
      doAssert wire.id == msgExtended and wire.extId == ExtHandshakeId
  tc.releaseTransfers()
  echo "PASS: PEX withholds outbound endpoints until metadata confirms a public swarm"

proc promptPex(): CpsFuture[bool] {.cps.} =
  let tc = fixture()
  tc.state = csSeeding
  let first = tc.control(7621)
  let worker = tc.pexLoop()
  # Let the initial, self-only sweep run before the first useful contact.
  while true:
    await lock(tc.mtx)
    if tc.pexWake != nil: break
    unlock(tc.mtx)
    await cpsSleep(10)
  doAssert first.commands.isEmpty
  let other = tc.control(7622, "127.0.0.1")
  other.wasConnected = false
  dec tc.connectedPeerCount
  other.extensions.decodeExtHandshake("d1:md6:ut_pexi0eee")
  await tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: other.cachedAddr))
  doAssert tc.pexWake == nil
  unlock(tc.mtx)
  while first.commands.isEmpty: await cpsSleep(10)
  doAssert first.takePex().added == @[(other.ip, other.port)]
  await lock(tc.mtx)
  while not other.commands.isEmpty:
    let wire = other.commands.recv().read()
    doAssert wire.id != msgExtended or wire.extId != 9
  other.extensions.decodeExtHandshake("d1:md6:ut_pexi9eee")
  await tc.handlePeerEvent(PeerEvent(kind: pekExtHandshake, peerAddr: other.cachedAddr,
    extRegistry: other.extensions))
  # A burst of changes joins this same batch and never resets its timer.
  for i in 0 ..< 20: tc.wakePex()
  unlock(tc.mtx)
  while other.commands.isEmpty: await cpsSleep(10)
  doAssert other.takePex().added6 == @[(first.ip, first.port)]
  doAssert first.commands.isEmpty
  tc.stop()
  await worker
  tc.releaseTransfers()
  return true

when defined(testHolepunchMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
doAssert runCps(withTimeout(promptPex(), 4000))
when defined(testHolepunchMt):
  shutdownMtRuntime(loop)
echo "PASS: a seeder responds promptly to new contacts and PEX negotiation, and stops without waiting a minute"
