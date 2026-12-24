## Exercise the same filters as trackers, DHT, PEX and LAN discovery.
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
