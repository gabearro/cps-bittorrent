## Exercise the same filters as trackers, DHT, PEX and LAN discovery.
import cps/runtime
import cps/bittorrent/peer
import std/monotimes

# Stop at transport startup, after the real scheduler and all admission
# checks. A successful dial stays half-open until its scripted event.
proc run(p: PeerConn): CpsVoidFuture = completedVoidFuture()
let dialTime = monotimes.getMonoTime()
proc getMonoTime(): MonoTime = dialTime

include cps/bittorrent/client
import std/options

# === IP validation ===

block: # public IPs accepted
  assert isPublicIpv4("8.8.8.8")
  assert isPublicIpv4("1.2.3.4")
  assert isPublicIpv4("203.0.113.1")
  echo "PASS: public IPs accepted"

block: # private RFC 1918 IPs rejected
  assert not isPublicIpv4("10.0.0.1")
  assert not isPublicIpv4("10.255.255.255")
  assert not isPublicIpv4("172.16.0.1")
  assert not isPublicIpv4("172.31.255.255")
  assert not isPublicIpv4("192.168.0.1")
  assert not isPublicIpv4("192.168.255.255")
  echo "PASS: RFC 1918 private IPs rejected"

block: # loopback rejected
  assert not isPublicIpv4("127.0.0.1")
  assert not isPublicIpv4("127.255.255.255")
  echo "PASS: loopback IPs rejected"

block: # multicast and reserved rejected
  assert not isPublicIpv4("224.0.0.1")
  assert not isPublicIpv4("239.255.255.255")
  assert not isPublicIpv4("240.0.0.1")
  assert not isPublicIpv4("255.255.255.255")
  echo "PASS: multicast/reserved IPs rejected"

block: # CGNAT rejected
  assert not isPublicIpv4("100.64.0.1")
  assert not isPublicIpv4("100.127.255.255")
  echo "PASS: CGNAT IPs rejected"

block: # link-local rejected
  assert not isPublicIpv4("169.254.0.1")
  assert not isPublicIpv4("169.254.255.255")
  echo "PASS: link-local IPs rejected"

block: # 0.x.x.x rejected
  assert not isPublicIpv4("0.0.0.0")
  assert not isPublicIpv4("0.1.2.3")
  echo "PASS: 0.x.x.x IPs rejected"

block: # empty and IPv6 rejected
  assert not isPublicIpv4("")
  assert not isPublicIpv4("::1")
  assert not isPublicIpv4("2001:db8::1")
  echo "PASS: empty and IPv6 rejected"

block: # malformed rejected
  assert not isPublicIpv4("not-an-ip")
  assert not isPublicIpv4("1.2.3")
  assert not isPublicIpv4("1.2.3.4.5")
  echo "PASS: malformed IPs rejected"

block test_ipv6_public_accepted:
  assert isPublicIpv6("2001:db8::1")
  assert isPublicIpv6("2607:f8b0:4004:800::200e")  # Google
  echo "PASS: public IPv6 addresses accepted"

block test_ipv6_loopback_rejected:
  assert not isPublicIpv6("::1")
  echo "PASS: IPv6 loopback rejected"

block test_ipv6_unspecified_rejected:
  assert not isPublicIpv6("::")
  echo "PASS: IPv6 unspecified rejected"

block test_ipv6_link_local_rejected:
  assert not isPublicIpv6("fe80::1")
  assert not isPublicIpv6("fe80::abcd:1234")
  echo "PASS: IPv6 link-local rejected"

block test_ipv6_unique_local_rejected:
  assert not isPublicIpv6("fc00::1")
  assert not isPublicIpv6("fd00::1")
  echo "PASS: IPv6 unique-local rejected"

block test_ipv6_multicast_rejected:
  assert not isPublicIpv6("ff02::1")
  assert not isPublicIpv6("ff0e::1")
  echo "PASS: IPv6 multicast rejected"

block test_ipv6_empty_and_ipv4_rejected:
  assert not isPublicIpv6("")
  assert not isPublicIpv6("8.8.8.8")
  echo "PASS: empty/IPv4 rejected by isPublicIpv6"

proc lease(bound, mapped: uint16, proto = mpTcp): NatMapping =
  NatMapping(internalPort: bound, externalPort: mapped, proto: proto,
             natProto: npNatPmp, createdAt: epochTime(), lifetime: 7200)

proc fixture(): TorrentClient =
  result = newMagnetClient(default(array[20, byte]), @[], "discovery")
  result.config.listenPort = 6881
  result.natMgr = NatManager(localIp: "192.168.10.13", externalIp: "123.213.32.10",
    mappings: @[lease(6881, 16881)])

block admission:
  let tc = fixture()
  for invalid in ["4.3.2.256", "9..2.3", "7.12.1.", "12.3.4", "1.2.3.4.5", "1..2.3",
                  "2001::1::1", "2001:fffff::", "::ffff:7f00:1", "::ffff:192.168.1.1"]:
    doAssert not tc.queuePeerIfNeeded(invalid, 6881, srcTracker), invalid
  doAssert not tc.queuePeerIfNeeded("98.76.54.32", 0, srcDht)
  doAssert tc.queuePeerIfNeeded("98.76.54.32", 6881, srcDht)
  doAssert not tc.queuePeerIfNeeded("::ffff:624c:3620", 6881, srcPex)
  doAssert tc.popPendingPeer().priority == 0xec2d7224'u32
  doAssert tc.queuePeerIfNeeded("192.168.10.12", 65535, srcLsd)
  doAssert tc.popPendingPeer().priority == peerPriority(tc.natMgr.localIp, "192.168.10.12")
  echo "PASS: real queue checks addresses, ports, mapped duplicates and discovery source"

block mixedFamilies:
  let tc = fixture()
  doAssert tc.queuePeerIfNeeded("2001:db8::1", 6881, srcTracker)
  doAssert tc.popPendingPeer().priority == UnknownPeerPriority
  tc.localIpv6 = "2001:db8::3"
  doAssert not tc.queuePeerIfNeeded("2001:db8:0::3", 6881, srcTracker)
  doAssert tc.queuePeerIfNeeded("2001:db8::1", 6881, srcPex)
  doAssert tc.popPendingPeer().priority == peerPriority(tc.localIpv6, "2001:db8::1")
  echo "PASS: IPv4 NAT information no longer suppresses IPv6 discovery"

block sharedPublicAddress:
  let tc = fixture()
  let ip = tc.natMgr.externalIp
  doAssert not tc.queuePeerIfNeeded(ip, 16881, srcTracker)
  doAssert not tc.queuePeerIfNeeded("::ffff:" & ip, 16881, srcPex)
  doAssert tc.queuePeerIfNeeded(ip, 6881, srcTracker)
  doAssert tc.popPendingPeer().priority == peerPriority(ip, ip, 16881, 6881)
  echo "PASS: public mapping and a different port behind the same NAT"

block splitPorts:
  let tc = fixture()
  tc.utpMgr = UtpManager(port: 6882)
  let ip = tc.natMgr.externalIp
  let udp = lease(6882, 26881, mpUdp)
  tc.natMgr.mappings.add(udp)
  doAssert tc.ownTransports(ip, 16881) == {ptTcp}
  doAssert tc.ownTransports(ip, 26881) == {ptUtp}
  doAssert tc.ownTransports(tc.natMgr.localIp, 6882) == {ptUtp}
  doAssert tc.ownTransports("::1", 6882) == {ptUtp}
  doAssert not tc.queuePeerIfNeeded("::ffff:" & ip, 26881, srcPex, uint8(pexUtp))
  doAssert not tc.queuePeerIfNeeded(ip, 26881, srcPex, uint8(pexHolepunch))
  doAssert not tc.queuePeerIfNeeded(ip, 26881, srcHolepunch)
  doAssert not tc.queuePeerIfNeeded(ip, 16881, srcTracker)
  doAssert tc.queuePeerIfNeeded(ip, 16881, srcHolepunch)
  # A different peer may have TCP on this number behind the same gateway.
  doAssert tc.queuePeerIfNeeded(ip, 26881, srcTracker)
  doAssert tc.queuePeerIfNeeded(ip, 26882, srcPex, uint8(pexUtp))
  udp.externalPort = 27881
  doAssert not tc.isOwnAddress(ip, 26881)
  doAssert tc.isOwnAddress(ip, 27881)
  tc.natMgr.doubleNat = true
  let outer = lease(27881, 37881, mpUdp)
  tc.natMgr.outerMgr = NatManager(mappings: @[outer])
  doAssert tc.ownTransports(ip, 37881) == {ptUtp}
  doAssert not tc.isOwnAddress(ip, 27881)
  outer.createdAt -= 8000
  doAssert not tc.isOwnAddress(ip, 37881)
  echo "PASS: split TCP and uTP bindings, remapped UDP and expired outer leases"

block udpOnlyAdvertisement:
  let tc = fixture()
  let ip = tc.natMgr.externalIp
  tc.utpMgr = UtpManager(port: 6882)
  tc.config.sharedUtpMgr = tc.utpMgr
  let udp = lease(6882, 26881, mpUdp)
  tc.natMgr.mappings.add(udp)
  tc.updateSharedPeerListener(nil)
  # During TCP cleanup the old lease may still be visible. It cannot
  # determine the advertised port or mask a different TCP endpoint.
  doAssert tc.listener == nil and tc.config.disableIncomingPeers
  doAssert tc.config.listenPort == 6882 and tc.publicListenPort() == 26881
  doAssert tc.ownTransports(ip, 16881) == {}
  doAssert tc.ownTransports(ip, 26881) == {ptUtp}
  doAssert tc.ownTransports("::1", 6882) == {ptUtp}
  let params = tc.trackerParams()
  doAssert params.resolvePort("203.0.113.2") == 26881
  doAssert params.resolvePort("2001:db8::1") == 6882
  doAssert params.resolvePort(tc.natMgr.localIp) == 6882
  udp.createdAt -= 8000
  doAssert params.resolvePort("203.0.113.2") == 6882
  echo "PASS: UDP-only clients advertise the live UDP lease and ignore residual TCP grants"

block pendingRemap:
  let tc = fixture()
  tc.state = csDownloading
  tc.utpMgr = UtpManager(port: 6882)
  tc.natMgr.externalIp = "127.0.0.1"
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 26881, srcLsd, uint8(pexUtp))
  tc.natMgr.mappings.add(lease(6882, 26881, mpUdp))
  let pending = tc.popPendingPeer()
  doAssert not runCps(tc.addPeer(pending.ip, pending.port, pending.source, pending.pexFlags))
  doAssert tc.halfOpenCount == 0 and tc.peers.len == 0
  echo "PASS: a new lease invalidates a queued self-dial before it opens a connection"

block advertisedEndpoints:
  let tc = fixture()
  tc.natMgr.mappings = @[lease(6881, 12345, mpUdp), lease(7882, 22222)]
  let params = tc.trackerParams()
  let public = "203.0.113.2"
  doAssert params.resolvePort(public) == 6881
  # A gateway reply can arrive during address resolution or the handshake.
  let tcp = lease(6881, 16881)
  tc.natMgr.mappings.add(tcp)
  doAssert params.resolvePort(public) == 16881
  doAssert params.resolvePort("::ffff:" & public) == 16881
  for ip in ["127.0.0.1", "192.168.10.2", "::1", "2001:db8::5"]:
    doAssert params.resolvePort(ip) == 6881
    doAssert decodeDhtMessage(tc.dhtAnnouncement(default(NodeId), ip, "token")).announcePort == 6881
  let announced = decodeDhtMessage(tc.dhtAnnouncement(default(NodeId), public, "token"))
  doAssert announced.announcePort == 16881 and not announced.impliedPort
  let peer = newPeerConn(public, 4321, tc.metainfo.info.infoHash, tc.peerId,
                         tc.peerEvents, tc.localExtensions)
  peer.state = psActive
  peer.peerSupportsExtensions = true
  peer.localUtpPort = 6881
  peer.localMetadataSize = 100
  doAssert tc.refreshPeerPort(peer) and tc.refreshPeerPort(peer)
  doAssert peer.commands.len == 1
  let update = peer.commands.tryRecv().get()
  let payload = decode(update.extPayload)
  doAssert payload["p"].intVal == 16881 and payload["metadata_size"].intVal == 100
  tcp.externalPort = 18881
  doAssert params.resolvePort(public) == 18881
  doAssert tc.refreshPeerPort(peer) and peer.localUtpPort == 18881
  tc.natMgr.doubleNat = true
  doAssert params.resolvePort(public) == 6881
  let outer = lease(18881, 26881)
  tc.natMgr.outerMgr = NatManager(mappings: @[outer])
  doAssert params.resolvePort(public) == 26881
  outer.internalPort = 18882
  doAssert params.resolvePort(public) == 6881
  when declared(isActive):
    outer.internalPort = 18881
    outer.createdAt -= 8000
    doAssert params.resolvePort(public) == 6881
    tc.natMgr.outerMgr = nil
    tc.natMgr.doubleNat = false
    tcp.createdAt -= 8000
    doAssert params.resolvePort(public) == 6881
  echo "PASS: late TCP remaps, DHT and BEP 10 ports, double NAT and lease expiry"

block latePublicAddress:
  let tc = fixture()
  let node = DhtNode(id: generateNodeId(), ip: "203.0.113.42", port: 4321)
  doAssert tc.dhtRoutingTable.addNode(node)
  tc.refreshSecureDhtIdentity()
  let newId = tc.dhtNodeId
  doAssert isValidSecureNodeId(newId, tc.natMgr.externalIp)
  doAssert tc.dhtRoutingTable.ownId == newId and tc.dhtRoutingTable6.ownId == newId
  doAssert tc.dhtRoutingTable.totalNodes() == 1
  tc.refreshSecureDhtIdentity()
  doAssert tc.dhtNodeId == newId
  echo "PASS: late gateway identity keeps learned DHT contacts"

const
  busy = "192.0.2.1"
  free = "192.0.2.2"

proc transfer(seed: bool, cap = 3): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  result = newTorrentClient(TorrentMetainfo(info: info), ClientConfig(maxPeers: cap))
  result.restoreVerifiedPieces(@[seed])
  result.state = if seed: csSeeding else: csDownloading

proc finishDial(tc: TorrentClient, p: PeerConn) =
  p.closeStream()
  let task = tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: p.cachedAddr,
    connGeneration: p.connGeneration))
  runCps(task)
  task.read()
  while getEventLoop().poll(): discard

proc closeWorker(tc: TorrentClient, worker: CpsVoidFuture) =
  tc.stop()
  runCps(worker)
  worker.read()
  tc.releaseTransfers()

block transientPorts:
  for seed in [false, true]:
    for prior in [0, IpFailThreshold - 1]:
      let tc = transfer(seed)
      doAssert runCps(tc.addPeer(busy, 7000, srcTracker))
      let incumbent = tc.peers[peerKey(busy, 7000)]
      incumbent.state = psHandshaking
      tc.failedIps[busy] = (prior, epochTime())
      doAssert tc.queuePeerIfNeeded("::ffff:" & busy, 7001, srcTracker)
      doAssert tc.queuePeerIfNeeded(free, 7001, srcTracker)
      let worker = tc.connectLoop()
      doAssert peerKey(free, 7001) in tc.peers and tc.halfOpenCount == 2
      doAssert peerKey(busy, 7001) in tc.pendingPeerKeys and tc.dialWake != nil
      doAssert tc.pendingPeers[0].order == 1
      tc.finishDial(incumbent)
      doAssert (peerKey(busy, 7001) in tc.peers) == (prior == 0)
      doAssert tc.failedIps[busy].count == prior + 1 and tc.dialWake != nil
      tc.closeWorker(worker)
  echo "PASS: transient IP conflict keeps the other port, respects backoff and permits another IP"

block busyQueue:
  for seed in [false, true]:
    let tc = transfer(seed, 2)
    doAssert runCps(tc.addPeer(busy, 7000, srcTracker))
    for i in 1 .. MaxPendingPeers:
      doAssert tc.queuePeerIfNeeded(busy, uint16(7000 + i), srcTracker)
    doAssert tc.queuePeerIfNeeded(free, 7000, srcTracker)
    doAssert tc.pendingPeers.len == MaxPendingPeers and tc.pendingPeerKeys.len == MaxPendingPeers
    doAssert peerKey(busy, 7001) in tc.pendingPeerKeys
    doAssert peerKey(busy, uint16(7000 + MaxPendingPeers)) notin tc.pendingPeerKeys
    let worker = tc.connectLoop()
    doAssert peerKey(free, 7000) in tc.peers and tc.halfOpenCount == 2
    doAssert tc.pendingPeers.len == MaxPendingPeers - 1 and tc.dialWake != nil
    tc.closeWorker(worker)
  echo "PASS: redundant busy-host ports yield space to a usable address without enlarging the heap"

block changedRoster:
  let tc = transfer(false)
  doAssert runCps(tc.addPeer(busy, 7000, srcTracker))
  doAssert tc.queuePeerIfNeeded(busy, 7001, srcTracker)
  for i in 1 ..< MaxPendingPeers:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 7000, srcTracker)
  doAssert not tc.queuePeerIfNeeded(free, 7000, srcTracker)
  # A full replacement batch can introduce a repeated host.
  tc.removePendingPeer(peerKey("203.0.113.1", 7000))
  doAssert tc.queuePeerIfNeeded(busy, 7002, srcTracker)
  doAssert tc.queuePeerIfNeeded(free, 7000, srcTracker)
  doAssert peerKey(busy, 7001) in tc.pendingPeerKeys and peerKey(busy, 7002) notin tc.pendingPeerKeys
  tc.releaseTransfers()
  echo "PASS: a new queue insertion invalidates the distinct-address shortcut"

block deferredSlice:
  let tc = transfer(false, 20)
  for i in 1 .. 10:
    let ip = "192.0.2." & $i
    doAssert runCps(tc.addPeer(ip, 7000, srcTracker))
    doAssert tc.queuePeerIfNeeded(ip, 7001, srcTracker)
  let worker = tc.connectLoop()
  # More blocked addresses than the eight-attempt slice must still sleep.
  doAssert tc.pendingPeers.len == 10 and tc.dialWake != nil
  let owner = tc.peers[peerKey(busy, 7000)]
  owner.state = psActive
  let connected = tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: owner.cachedAddr,
    connGeneration: owner.connGeneration))
  runCps(connected)
  connected.read()
  tc.wakeDials()
  while getEventLoop().poll(): discard
  doAssert peerKey(busy, 7001) notin tc.pendingPeerKeys and tc.pendingPeers.len == 9
  doAssert tc.dialWake != nil
  tc.closeWorker(worker)
  echo "PASS: a blocked slice sleeps and a settled connection releases obsolete offers"

block seedCredit:
  let tc = transfer(true, 4)
  tc.config.enablePex = true
  doAssert runCps(tc.addPeer(busy, 7000, srcTracker))
  let incumbent = tc.peers[peerKey(busy, 7000)]
  doAssert tc.queuePeerIfNeeded(busy, 7001, srcPex, flagsPresent = true)
  doAssert tc.queuePeerIfNeeded(free, 7001, srcPex, flagsPresent = true)
  doAssert tc.queuePeerIfNeeded("192.0.2.3", 7001, srcTracker)
  tc.nextSeedDial[sdkExplore] = dialTime + initDuration(seconds = 60)
  let worker = tc.connectLoop()
  doAssert tc.nextSeedDial[sdkReferral] == dialTime + initDuration(milliseconds = SeedSpacingMs[sdkReferral])
  doAssert peerKey(free, 7001) in tc.peers and tc.pendingPeers.len == 2
  tc.finishDial(incumbent)
  doAssert peerKey(busy, 7001) in tc.peers and tc.pendingPeers.len == 1
  doAssert tc.pendingPeers[0].source == srcTracker
  tc.closeWorker(worker)
  echo "PASS: a deferred seeding referral spends no credit and exploration still waits"

block liveSeedReferral:
  let tc = transfer(true, 4)
  tc.config.enablePex = true
  for i in 1 .. MaxPendingPeers:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 7000, srcTracker)
  tc.nextSeedDial[sdkExplore] = dialTime + initDuration(seconds = 60)
  let worker = tc.connectLoop()
  doAssert tc.halfOpenCount == 0 and tc.dialWake != nil
  # Keep the wakeup behind the client lock, as in the wire event handler.
  # The same notification can arrive in both address families. Count it once.
  runCps(lock(tc.mtx))
  tc.processPexPeers(@[(free, 7001'u16)], @[], "")
  tc.processPexPeers(@[("::ffff:" & free, 7001'u16)], @[0'u8], "")
  doAssert tc.pexPeersReceived == 1 and tc.pendingPeers.len == MaxPendingPeers
  doAssert tc.pendingPeerKeys.len == MaxPendingPeers and tc.isPeerQueued(free, 7001)
  doAssert not tc.isPeerQueued("203.0.113." & $MaxPendingPeers, 7000)
  unlock(tc.mtx)
  while getEventLoop().poll(): discard
  doAssert peerKey(free, 7001) in tc.peers and tc.halfOpenCount == 1
  doAssert tc.pendingPeers.len == MaxPendingPeers - 1
  doAssert tc.nextSeedDial[sdkExplore] == dialTime + initDuration(seconds = 60)
  tc.closeWorker(worker)
  echo "PASS: a new PEX contact can dial through a full speculative queue"

block boundedSeedReferrals:
  let tc = transfer(true, 4)
  tc.config.enablePex = true
  tc.metainfo.info.infoHashV2[0] = 2
  for i in 1 .. MaxPendingPeers - 5:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 7000, srcDht)
  doAssert tc.queuePeerIfNeeded(busy, 7001, srcTracker, swarm = srAlternate)
  doAssert tc.queuePeerIfNeeded(busy, 7002, srcTracker, tcpOnly = true)
  doAssert tc.queuePeerIfNeeded(busy, 7003, srcTracker)
  doAssert not tc.queuePeerIfNeeded(busy, 7003, srcDht, swarm = srAlternate)
  doAssert tc.queuePeerIfNeeded(busy, 7004, srcDht)
  tc.rendezvousSlots.add((peerKey(busy, 7004), busy, default(RelayRef), epochTime(), false))
  doAssert tc.queuePeerIfNeeded(busy, 7005, srcManual)
  doAssert tc.pendingPeers.len == MaxPendingPeers
  tc.processPexPeers(@[(free, 7000'u16)], @[uint8(pexSeedOnly)], "")
  var roster: seq[CompactPeer]
  for port in 7100'u16 .. 7105'u16: roster.add((free, port))
  tc.processPexPeers(roster, newSeq[uint8](roster.len), "")
  doAssert tc.pexPeersReceived == 0
  for i in 1 .. SeedBurst[sdkReferral] + 1:
    tc.processPexPeers(@[("198.51.100." & $i, 7001'u16)], @[0'u8], "")
    doAssert tc.isPeerQueued("198.51.100." & $i, 7001) == (i <= SeedBurst[sdkReferral])
  doAssert tc.pendingPeers.len == MaxPendingPeers and tc.pendingPeerKeys.len == MaxPendingPeers
  doAssert tc.pexPeersReceived == SeedBurst[sdkReferral] and not tc.isPeerQueued(free, 7000)
  for port in 7001'u16 .. 7005'u16: doAssert tc.isPeerQueued(busy, port)
  doAssert tc.otherPeerRoutes[peerKey(busy, 7003)].swarm == srAlternate
  tc.releaseTransfers()
  echo "PASS: a single referral burst preserves other routes, retries, introductions and manual peers"

block alternateFallback:
  let tc = transfer(false)
  tc.metainfo.info.infoHashV2[0] = 2
  doAssert runCps(tc.addPeer(busy, 7000, srcTracker))
  let incumbent = tc.peers[peerKey(busy, 7000)]
  let key = peerKey(busy, 7001)
  doAssert tc.queuePeerIfNeeded(busy, 7001, srcDht)
  doAssert not tc.queuePeerIfNeeded(busy, 7001, srcTracker, swarm = srAlternate)
  let worker = tc.connectLoop()
  doAssert tc.otherPeerRoutes[key].swarm == srAlternate
  tc.finishDial(incumbent)
  doAssert tc.peers[key].source == srcDht
  tc.finishDial(tc.peers[key])
  doAssert tc.peers[key].source == srcTracker and tc.peers[key].infoHash == tc.swarmHash(srAlternate)
  tc.closeWorker(worker)
  echo "PASS: both advertised swarm identities survive a transient IP conflict"
