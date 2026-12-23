## Optional loopback interoperability test. Run through interop_holepunch.py.
include cps/bittorrent/client
include holepunch_fixture

proc interopClient(meta: TorrentMetainfo): TorrentClient =
  # Exercise the normal negotiation policy against the other implementation.
  result = localClient(meta)
  result.config.encryptionMode = defaultConfig().encryptionMode

proc startRendezvous(client: TorrentClient, target: string) =
  # Simulate the direct-dial cooldown. All PEX, BEP 55 and uTP messages
  # themselves must travel over real connections.
  client.removePendingPeer(target)
  client.failedPeers[target] = epochTime()
  client.scheduleHolepunches(epochTime())
  doAssert client.hp.attempts == 1

proc finish(link: ControlPath): CpsVoidFuture {.cps.} =
  await waitAll([link.inbound, link.outbound])
  link.local.close()
  link.upstream.close()

proc targetTest(meta: TorrentMetainfo, target: uint16, receiving: bool = false): CpsFuture[bool] {.cps.} =
  # The relay can exchange metadata and control messages but no pieces.
  let relay = interopClient(meta)
  relay.pieceMgr = nil
  let endpoint = interopClient(meta)
  endpoint.storageMgr = newStorageManager(meta.info, if receiving: "received" else: "source")
  endpoint.storageMgr.openFiles()
  endpoint.restoreVerifiedPieces(endpoint.storageMgr.verifyExistingFiles(meta.info))
  if receiving:
    if endpoint.pieceMgr.verifiedCount != 0: return false
    # Keep the application reader behind libtorrent's sender. The entire
    # receive window can hold only four of the 64 pieces at once.
    endpoint.bandwidthLimiter = newBandwidthLimiter(downloadBps = 512 * 1024, percent = 100)
  else:
    if not endpoint.pieceMgr.isComplete: return false
    endpoint.state = csSeeding

  let entry = tcpListen("::1", 0, domain = AF_INET6)
  let inbox = tcpListen("127.0.0.1", 0)
  relay.config.listenPort = inbox.localPort().uint16
  let manager = endpointManager(entry, inbox, if receiving: 65536 else: DefaultWindowSize)
  let port = manager.port.uint16
  endpoint.config.listenPort = port
  let endpointEvents = endpoint.eventLoop()
  let relayEvents = relay.eventLoop()
  let added = await relay.addPeer("127.0.0.1", target)
  if not added: return false
  while not relay.understandsRelay("127.0.0.1", target): await cpsSleep(2)
  let link = await openControl(endpoint, relay, entry, inbox)
  while not (endpoint.understandsRelay("::1", entry.localPort().uint16) and
             relay.understandsRelay("127.0.0.1", port)): await cpsSleep(2)
  endpoint.utpMgr = manager
  manager.start()
  let accepts = endpoint.utpAcceptLoop()

  # Advertise only to the endpoint. The receiver can learn the endpoint's address
  # only from the relay's CONNECT message. It can vary its ID per connection.
  let requester = relay.findConnectedPeerByEndpoint("127.0.0.1", port)
  let peers: seq[CompactPeer] = @[("127.0.0.1", target)]
  let payload = encodePexMessage(peers, relay.pexBuildFlags(peers), @[])
  if not requester.commands.trySend(extendedMsg(requester.extensions.remoteId(UtPexName), payload)):
    return false
  let key = peerKey("127.0.0.1", target)
  while not endpoint.hp.hasRelay(key): await cpsSleep(2)
  endpoint.startRendezvous(key)
  while endpoint.hp.successes == 0: await cpsSleep(1)
  let direct = endpoint.peers.getOrDefault(key)
  if direct == nil or direct.transport != ptUtp or direct.source != srcHolepunch: return false
  let control = endpoint.peers.getOrDefault(peerKey("::1", entry.localPort().uint16))
  if control == nil or control.transport != ptTcp or control.relayedConnections != 1: return false
  if receiving:
    while not endpoint.pieceMgr.isComplete:
      if endpoint.state != csDownloading or direct.state != psActive: return false
      await cpsSleep(5)
    if direct.bytesDownloaded != meta.info.totalLength: return false
  else:
    while direct.bytesUploaded < meta.info.totalLength: await cpsSleep(5)
    # Wait for the recipient to verify all pieces before closing its stream.
    while not fileExists("verified"): await cpsSleep(5)
  endpoint.stop()
  relay.stop()
  await endpointEvents
  await relayEvents
  endpoint.releaseTransfers()
  relay.releaseTransfers()
  endpoint.releaseNetwork()
  relay.releaseNetwork()
  accepts.cancel()
  entry.close()
  inbox.close()
  await link.finish()
  return manager.connectionCount == 0 and endpoint.hp.successes == 1 and relay.hp.attempts == 0

proc bindPair(): tuple[manager: UtpManager, listener: TcpListener] =
  # libtorrent must see the same port for the TCP peer and the uTP target.
  for attempt in 0 ..< 8:
    let manager = loopbackManager()
    try:
      return (manager, tcpListen("127.0.0.1", manager.port))
    except CatchableError:
      manager.close()
  raise newException(system.IOError, "No shared TCP and UDP port on loopback")

proc relayTest(meta: TorrentMetainfo): CpsFuture[bool] {.cps.} =
  # libtorrent dials both TCP ports and introduces two CPS peers. The
  # IPv6 loopback hops keep the ordinary per-IP connection limit in force.
  let a = interopClient(meta)
  let b = interopClient(meta)
  let inboxA = tcpListen("::1", 0, domain = AF_INET6)
  let inboxB = tcpListen("::1", 0, domain = AF_INET6)
  let first = bindPair()
  let second = bindPair()
  a.config.listenPort = first.manager.port.uint16
  b.config.listenPort = second.manager.port.uint16
  let aKey = peerKey("127.0.0.1", a.config.listenPort)
  let bKey = peerKey("127.0.0.1", b.config.listenPort)
  let eventsA = a.eventLoop()
  let eventsB = b.eventLoop()
  let acceptingA = bridgeControl(a, first.listener.accept(), inboxA, "::1")
  let acceptingB = bridgeControl(b, second.listener.accept(), inboxB, "::1")
  writeFile("ports.tmp", $a.config.listenPort & " " & $b.config.listenPort)
  moveFile("ports.tmp", "ports")
  let linkA = await acceptingA
  let linkB = await acceptingB
  a.utpMgr = first.manager
  b.utpMgr = second.manager
  a.utpMgr.start()
  b.utpMgr.start()
  let acceptA = a.utpAcceptLoop()
  let acceptB = b.utpAcceptLoop()
  while not a.hp.hasRelay(bKey): await cpsSleep(10)
  a.startRendezvous(bKey)
  while a.hp.successes == 0 or b.hp.successes == 0: await cpsSleep(2)
  let ok = a.peers[bKey].remotePeerId == b.peerId and b.peers[aKey].remotePeerId == a.peerId and
    a.peers[bKey].transport == ptUtp and b.peers[aKey].transport == ptUtp and
    a.hp.attempts == 1 and b.hp.attempts == 1
  writeFile("finished", "") # Release the libtorrent side of both TCP forwarders.
  a.stop()
  b.stop()
  await eventsA
  await eventsB
  a.releaseTransfers()
  b.releaseTransfers()
  a.releaseNetwork()
  b.releaseNetwork()
  acceptA.cancel()
  acceptB.cancel()
  first.listener.close()
  second.listener.close()
  inboxA.close()
  inboxB.close()
  await linkA.finish()
  await linkB.finish()
  return ok and first.manager.connectionCount == 0 and second.manager.connectionCount == 0

discard getEventLoop()
let meta = parseTorrentFile("local.torrent")
case paramStr(1)
of "target": doAssert runCps(withTimeout(targetTest(meta, parseInt(paramStr(2)).uint16), 20_000))
of "sender": doAssert runCps(withTimeout(targetTest(meta, parseInt(paramStr(2)).uint16, receiving = true), 20_000))
of "relay": doAssert runCps(withTimeout(relayTest(meta), 20_000))
else: quit("Run interop_holepunch.py to create the test fixtures", 1)
