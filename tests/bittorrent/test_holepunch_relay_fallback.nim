## Relay selection must use negotiated extension IDs, preserve independent
## discovery paths and avoid inventing PEX hints. All I/O is in memory.
include cps/bittorrent/client
include holepunch_fixture

proc fixture(): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  result = localClient(TorrentMetainfo(info: info))
  result.utpMgr = UtpManager()

proc endpoint(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  newPeerConn(ip, port, tc.metainfo.info.infoHash, tc.peerId,
    tc.peerEvents, tc.localExtensions)

proc established(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  result = tc.endpoint(ip, port)
  result.state = psActive
  result.wasConnected = true
  result.connGeneration = uint32(port)
  tc.setPeer(result.cachedAddr, result)
  inc tc.connectedPeerCount

proc relay(tc: TorrentClient, port: uint16, id: uint8): PeerConn =
  result = tc.established("192.0.2.1", port)
  result.peerSupportsExtensions = true
  result.extensions.decodeExtHandshake("d1:md12:ut_holepunchi" & $id & "e6:ut_pexi9eee")

proc requestSent(relay, target: PeerConn, id: uint8) =
  doAssert relay.commands.len == 1
  let msg = relay.commands.recv().read()
  doAssert msg.id == msgExtended and msg.extId == id
  doAssert decodeHolepunchMsg(msg.extPayload) == rendezvousMsg(target.ip, target.port)

discard getEventLoop()

block alternateAdvertisedRelay:
  # The first route is preferred while healthy. If its command queue
  # cannot accept the message, try the other advertisement in this tick.
  for busy in [false, true]:
    let tc = fixture()
    let first = tc.relay(5001, 21)
    let second = tc.relay(5002, 73)
    let target = tc.endpoint("2001:db8::8", 6200)
    target.source = srcPex
    target.utpManager = tc.utpMgr
    let now = epochTime()
    for sender in [first, second]:
      tc.processPexPeers(@[(target.ip, target.port)], @[uint8(pexHolepunch)], sender.cachedAddr, now)
    if busy:
      first.commands = newAsyncChannel[PeerMessage](1)
      doAssert first.commands.trySend(chokeMsg())
    tc.raceIntroduction(target, now)
    doAssert target.duringRendezvous and tc.hp.exchange.requests == 1
    doAssert tc.hp.exchange.probes == 0
    if busy:
      doAssert first.commands.recv().read().id == msgChoke
      second.requestSent(target, 73)
      doAssert tc.hp.expectedFrom(target.cachedAddr, (second.cachedAddr, second.connGeneration), now)
    else:
      first.requestSent(target, 21)
      doAssert second.commands.len == 0
      doAssert tc.hp.expectedFrom(target.cachedAddr, (first.cachedAddr, first.connGeneration), now)
    tc.releaseTransfers()
  echo "PASS: an unavailable preferred relay falls back immediately using the alternate's BEP 10 ID"

block lostAdvertisement:
  # PEX cannot invent a relay after the sole advertiser leaves. A DHT
  # discovery can ask a negotiated peer, but cannot turn a guess into PEX.
  let tc = fixture()
  tc.dhtEnabled = true
  let departed = tc.relay(5001, 21)
  let disabled = tc.relay(5002, 0)
  let alternate = tc.relay(5003, 73)
  let target = tc.endpoint("192.0.2.8", 6200)
  target.utpManager = tc.utpMgr
  let key = target.cachedAddr
  let now = epochTime()
  tc.processPexPeers(@[(target.ip, target.port)], @[uint8(pexHolepunch)], departed.cachedAddr, now)
  doAssert tc.hp.hasRoute(key, departed.cachedAddr)
  tc.hp.recordDisconnect(departed.cachedAddr, nowTs = now)
  tc.releasePeerSlot(departed.cachedAddr)
  target.source = srcPex
  tc.raceIntroduction(target, now)
  doAssert tc.hp.attempts == 0 and not target.duringRendezvous
  doAssert disabled.extensions.localId(UtHolepunchName) != 0
  doAssert not disabled.extensions.supportsExtension(UtHolepunchName)
  target.source = srcDht
  tc.raceIntroduction(target, now)
  alternate.requestSent(target, 73)
  doAssert disabled.commands.len == 0 and departed.commands.len == 0
  doAssert tc.hp.expectedFrom(key, (alternate.cachedAddr, alternate.connGeneration), now)
  doAssert tc.hp.exchange.probes == 1 and not tc.hp.hasRelay(key)
  tc.releaseTransfers()
  echo "PASS: only a DHT rediscovery permits speculative fallback after the sole PEX relay leaves"

block backlogEndpoints:
  # Feed queued streams to utpAccept without opening a socket. The connected
  # uTP endpoint still wins over a different TCP port in BEP 10, while PEX
  # must never leak an ephemeral incoming TCP source port.
  privateAccess(UtpManager)
  let tc = fixture()
  let recipient = tc.relay(5000, 7)
  let queued = [UtpStream(remoteIp: "192.0.2.7", remotePort: 6001),
                UtpStream(remoteIp: "2001:db8::8", remotePort: 6002)]
  for stream in queued: tc.utpMgr.acceptBacklog.addLast(stream)
  for expected in queued:
    let stream = runCps(tc.utpMgr.utpAccept())
    doAssert stream == expected
    let peer = tc.established(stream.remoteIp, uint16(stream.remotePort))
    peer.inbound = true
    peer.transport = ptUtp
    peer.remoteListenPort = 6999
  doAssert tc.utpMgr.acceptBacklog.len == 0
  let tcp = tc.established("192.0.2.9", 55000)
  tcp.inbound = true
  tcp.remoteListenPort = 6010
  let hidden = tc.established("192.0.2.10", 55001)
  hidden.inbound = true
  discard tc.established("192.0.2.11", 6011)
  tc.runPexUpdate()
  doAssert recipient.commands.len == 1
  let wire = recipient.commands.recv().read()
  doAssert wire.id == msgExtended and wire.extId == 9
  let msg = decodePexMessage(wire.extPayload)
  doAssert msg.added.len == 3 and msg.added6.len == 1
  doAssert ("192.0.2.7", 6001'u16) in msg.added
  doAssert ("2001:db8::8", 6002'u16) in msg.added6
  doAssert (tcp.ip, tcp.remoteListenPort) in msg.added
  doAssert ("192.0.2.11", 6011'u16) in msg.added
  tc.releaseTransfers()
  echo "PASS: queued uTP and TCP peers publish only reachable PEX endpoints"

block lsdRediscovery:
  let tc = fixture()
  tc.config.enableLsd = true
  let sender = tc.relay(5000, 21)
  tc.processPexPeers(@[("192.0.2.9", 6010'u16)], @[uint8(pexHolepunch)], sender.cachedAddr)
  proc announce(ip: string, port: uint16): RawDatagram =
    result.data = encodeLsdAnnounce(tc.metainfo.info.infoHash, port, "remote")
    result.addrLen = fillSockaddrIp(ip, 6771, AF_INET, result.srcAddr)
  let fresh = announce("192.0.2.10", 6010)
  tc.processLsdBatch([announce(sender.ip, sender.port), announce("192.0.2.9", 6010), fresh, fresh])
  doAssert tc.pendingPeers.len == 2 and tc.lsdPeersDiscovered == 1
  doAssert tc.peers.len == 1 and tc.halfOpenCount == 0
  doAssert tc.hp.hasRoute("192.0.2.9:6010", sender.cachedAddr)
  for i in 0 ..< tc.pendingPeers.len:
    let pending = tc.pendingPeers[i]
    if pending.ip == "192.0.2.9": doAssert pending.source == srcPex
    else: doAssert pending.ip == "192.0.2.10" and pending.source == srcLsd
  tc.releaseTransfers()
  echo "PASS: LSD deduplicates connected and queued endpoints without replacing PEX evidence"
