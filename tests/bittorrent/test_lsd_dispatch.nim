## BEP 14 integration using an ephemeral port, the loopback interface and
## a multicast TTL of zero. No tracker, peer, NAT or other discovery tasks.
include cps/bittorrent/client

const Loopback = "127.0.0.1"

proc fixture(id: byte): TorrentClient =
  var infoHash: array[20, byte]
  infoHash[0] = id
  result = newMagnetClient(infoHash, @[], config = ClientConfig(
    enableLsd: true, listenPort: 5100'u16 + id.uint16, maxPeers: 4))
  result.state = csDownloading

proc receiver(first, second: TorrentClient): LsdDispatcher =
  proc lookup(hash: array[20, byte]): TorrentClient =
    if hash[0] in [1'u8, 3'u8]: return first
    if hash[0] == 2: return second
  newLsdDispatcher(lookup, 0, Loopback)

proc packet(data: string): RawDatagram =
  result.data = data
  result.addrLen = fillSockaddrIp(Loopback, 6123, AF_INET, result.srcAddr)

proc checkRouting(router: LsdDispatcher, first, second: TorrentClient) =
  let hash = first.metainfo.info.infoHash
  let msg = encodeLsdAnnounce(hash, 6200, "another")
  let multi = msg.replace("cookie:", "Infohash: " & bytesToHex(hash) &
    "\r\nInfohash: " & bytesToHex(second.metainfo.info.infoHash) & "\r\ncookie:")
  doAssert router.routeLsdDatagram(packet(multi)) == 2
  doAssert first.lsdInbox.drainDatagrams().len == 1
  doAssert second.lsdInbox.drainDatagrams().len == 1

  var wrong = hash
  wrong[1] = 9  # Lookup returns first, still require a complete info hash match.
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(wrong, 6200))) == 0
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(hash, 0))) == 0
  doAssert router.routeLsdDatagram(packet(msg.replace("6200", "71736"))) == 0
  doAssert router.routeLsdDatagram(packet(msg.replace("6200", "-1"))) == 0
  doAssert router.routeLsdDatagram(packet(msg.replace(bytesToHex(hash), repeat('x', 40)))) == 0
  doAssert router.routeLsdDatagram(packet(msg & repeat('x', MaxDiscoveryDatagram))) == 0
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(hash, 6200, first.lsdCookie))) == 0
  first.config.enableLsd = false
  doAssert router.routeLsdDatagram(packet(multi)) == 1
  doAssert second.lsdInbox.drainDatagrams().len == 1
  first.config.enableLsd = true
  doAssert first.lsdInbox.count.load() == 0
  echo "PASS: shared LSD routes once per eligible hash and skips malformed and local messages"

  first.metainfo.info.infoHashV2[0] = 3
  let other = first.metainfo.info.alternateInfoHash
  let both = encodeLsdAnnounce(hash, 6250, "neighbor", other)
  doAssert decodeLsdAnnounce(both).len == 2
  doAssert router.routeLsdDatagram(packet(both)) == 1
  doAssert first.lsdInbox.drainDatagrams().len == 1
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(other, 6251))) == 1
  first.processLsdBatch(first.lsdInbox.drainDatagrams())
  let pending = first.popPendingPeer()
  doAssert pending.swarm == srAlternate and pending.source == srcLsd and pending.port == 6251
  first.lsdPeersDiscovered = 0
  echo "PASS: one hybrid multicast packet per inbox, alternate-only LAN peer preserves its route"

proc waitPeer(tc: TorrentClient, port: uint16): CpsVoidFuture {.cps.} =
  var attempts = 0
  while attempts < 200:
    await lock(tc.mtx)
    let queued = tc.isPeerQueued(Loopback, port)
    unlock(tc.mtx)
    if queued: return
    await cpsSleep(10)
    inc attempts
  raise newException(AsyncIoError, "missing loopback LSD peer " & $port)

proc indexedFixture(id: byte, router: LsdDispatcher): TorrentClient =
  var hash: NodeId
  hash[0] = id
  result = newMagnetClient(hash, @[], config = ClientConfig(
    enableLsd: true, listenPort: 5110, maxPeers: 4, sharedLsd: router))
  result.state = csDownloading
  doAssert result.config.sharedLsdSock == router.socket

proc checkIndex(router: LsdDispatcher, first: TorrentClient) =
  first.state = csStarting
  first.config.metadataOnly = true
  doAssert first.registerLsd()
  let wire = encodeLsdAnnounce(first.swarmHash(srPrimary), 6200, "neighbor")
  doAssert router.routeLsdDatagram(packet(wire)) == 1
  doAssert first.lsdInbox.count.load() == 1
  first.state = csDownloading
  doAssert not first.lsdMaySend
  first.config.metadataOnly = false
  first.connectedPeerCount = first.config.maxPeers
  first.processLsdBatch(first.lsdInbox.drainDatagrams())
  doAssert first.isPeerQueued(Loopback, 6200)
  doAssert not first.hasPeerSlot()
  first.config.peerFilter = parsePeerIpFilter("127.0.0.1")
  doAssert router.routeLsdDatagram(packet(wire)) == 0
  first.config.peerFilter = nil
  var outside = packet(wire)
  outside.addrLen = fillSockaddrIp("192.0.2.2", 6123, AF_INET, outside.srcAddr)
  doAssert router.routeLsdDatagram(outside) == 0 # Explicit loopback only
  for ip in ["0.0.0.0", "224.1.1.1", "255.255.255.255"]:
    doAssert not validLsdSource(ip, false)
  doAssert validLsdSource("169.254.1.3", false)
  echo "PASS: indexed discovery retains startup and full-slot referrals, enforces policy"

proc indexedDiscovery(): CpsVoidFuture {.cps.} =
  let router = newLsdDispatcher(nil, 0, Loopback)
  let watcher = openLsdSocket(router.socket.localPort(), Loopback)
  let first = indexedFixture(5, router)
  let second = indexedFixture(6, router)
  let pending = indexedFixture(7, router)
  let privateClient = indexedFixture(8, router)
  checkIndex(router, first)
  first.metainfo.info.infoHashV2[0] = 9
  first.metadataExchange = nil
  second.metadataExchange = nil
  let receive = watcher.recvFrom(1500)
  for client in [first, second, pending, privateClient]:
    doAssert client.setupLsdSocket()
    client.announceLsd()
  privateClient.isPrivate = true
  privateClient.applyPrivateProtocolGating()
  doAssert router.byHash.len == 4 # Two public transfers, three public hashes, one pending
  let frame = await withTimeout(receive, 2000)
  doAssert frame.address == Loopback
  doAssert frame.data.endsWith("\r\n\r\n\r\n") and frame.data.len < 1400
  let announcements = decodeLsdAnnounce(frame.data)
  doAssert announcements.len == 3
  for ann in announcements:
    doAssert ann.infoHash[0] in [5'u8, 6, 9] and ann.port == 5110 and ann.cookie == router.cookie
  doAssert router.routeLsdDatagram(packet(frame.data)) == 0
  doAssert first.lsdAnnounceCount == 1 and second.lsdAnnounceCount == 1
  doAssert pending.lsdAnnounceCount == 0 and privateClient.lsdAnnounceCount == 0
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(first.swarmHash(srAlternate), 6310))) == 1
  pending.metadataExchange = nil
  pending.announceLsd()
  let next = router.nextSend
  doAssert router.announceDue(next - 1) == 0
  doAssert router.announceDue(next) == 1
  doAssert pending.lsdAnnounceCount == 1 and privateClient.lsdAnnounceCount == 0
  doAssert router.announceDue(next + 60_000) == 0
  for client in [first, second, pending, privateClient]:
    client.stop()
    client.releaseNetwork()
  doAssert router.byHash.len == 0
  watcher.close()
  router.close()
  await router.join()
  doAssert router.worker.finished and router.announcer.finished
  echo "PASS: one packet for three hashes, session pacing, privacy and shutdown"

proc checkRetry() =
  let tc = fixture(10)
  tc.lsdResult(50, "no interface")
  doAssert tc.lsdDue == 1050 and tc.lsdAnnounceCount == 0
  tc.lsdResult(1050, "no interface")
  doAssert tc.lsdDue == 3050
  for i in 1 .. 12: tc.lsdResult(tc.lsdDue, "no interface")
  doAssert tc.lsdRetryMs == 60_000
  tc.lsdResult(1_000_000, "")
  doAssert tc.lsdDue == 1_300_000 and tc.lsdRetryMs == 0 and tc.lsdLastError == ""
  var hashes: array[LsdBatchHashes, NodeId]
  for i in 0 ..< hashes.len: hashes[i][0] = byte(i + 1)
  let frame = encodeLsdBatch(hashes, 65535, repeat('c', 64))
  doAssert frame.len < 1400 and decodeLsdAnnounce(frame).len == LsdBatchHashes
  tc.stop()
  tc.releaseNetwork()
  echo "PASS: bounded startup backoff, recovery and wire size"

proc runDiscovery(): CpsVoidFuture {.cps.} =
  await cpsYield()
  checkRetry()
  await indexedDiscovery()
  let first = fixture(1)
  let second = fixture(2)
  second.state = csSeeding
  let router = receiver(first, second)
  let port = router.socket.localPort()
  first.config.sharedLsdSock = router.socket
  second.config.sharedLsdSock = router.socket
  doAssert first.setupLsdSocket() and second.setupLsdSocket()
  checkRouting(router, first, second)

  # A standalone client can bind and join the same group and port. Its
  # socket sends only over loopback, including the multicast delivery below.
  let standalone = fixture(1)
  standalone.config.listenPort = 6300
  doAssert not standalone.setupLsdSocket(-1, Loopback)
  doAssert standalone.lsdLastError.len > 0 and not standalone.lsdInbox.isClosed
  doAssert standalone.setupLsdSocket(port, Loopback), standalone.lsdLastError
  doAssert standalone.lsdLastError.len == 0
  let a = first.lsdRecvDrainLoop()
  let b = second.lsdRecvDrainLoop()
  let c = standalone.lsdRecvDrainLoop()
  let h1 = first.metainfo.info.infoHash
  let h2 = second.metainfo.info.infoHash
  let multi = encodeLsdAnnounce(h1, 6200).replace("\r\n\r\n",
    "\r\nInfohash: " & bytesToHex(h2) & "\r\n\r\n")
  doAssert standalone.lsdSock.trySendToAddr(multi, LsdMulticastAddr, port)
  await first.waitPeer(6200)
  await second.waitPeer(6200)
  await standalone.waitPeer(6200)
  doAssert first.lsdPeersDiscovered == 1 and second.lsdPeersDiscovered == 1
  doAssert standalone.lsdPeersDiscovered == 1
  # A magnet can learn peers but cannot advertise an unverified swarm.
  first.announceLsd(port)
  doAssert first.lsdAnnounceCount == 0
  first.metadataExchange = nil
  first.announceLsd(port)
  doAssert first.lsdAnnounceCount == 1 and first.lsdLastError.len == 0
  await standalone.waitPeer(first.config.listenPort)
  doAssert first.lsdPeersDiscovered == 1 and second.lsdPeersDiscovered == 1
  echo "PASS: loopback multicast reaches shared and standalone sockets on one port"

  first.isPrivate = true
  first.applyPrivateProtocolGating()
  await a
  first.announceLsd(port)
  doAssert first.lsdAnnounceCount == 1
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(h1, 6700))) == 0
  doAssert router.routeLsdDatagram(packet(encodeLsdAnnounce(first.metainfo.info.alternateInfoHash, 6700))) == 0
  first.stop()
  first.releaseNetwork()
  doAssert not router.socket.closed
  second.stop()
  await b
  doAssert router.routeLsdDatagram(packet(multi)) == 0
  second.releaseNetwork()
  doAssert not router.socket.closed
  standalone.isPrivate = true
  standalone.applyPrivateProtocolGating()
  await c
  doAssert standalone.lsdSock.closed
  standalone.stop()
  standalone.releaseNetwork()
  router.close()
  router.close()
  await router.join()
  doAssert router.socket.closed and router.inbox.isClosed
  doAssert router.routeLsdDatagram(packet(multi)) == 0
  doAssert not second.setupLsdSocket()
  echo "PASS: private metadata, stop and dispatcher close respect socket ownership"

when defined(testDiscoveryMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  let running = withTimeout(runDiscovery(), 8000)
  runCps(running)
  running.read()
finally:
  when defined(testDiscoveryMt): shutdownMtRuntime(loop)
