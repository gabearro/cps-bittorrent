## BEP 9 x.pe. No external traffic or DNS. The peers serving metainfo are
## real client instances on separate loopback listeners and temporary roots.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import std/[tempfiles, options]
include v2_fixture

proc checked(future: CpsVoidFuture) =
  let timed = withTimeout(future, 9000)
  runCps(timed)
  timed.read()

proc configFor(root: string, listener: TcpListener = nil): ClientConfig =
  ClientConfig(downloadDir: root, sharedListener: listener, maxPeers: 2,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    maxRacersPerBlock: 1, allowLocalMagnetPeers: true)

proc checkParsing() =
  let base = "magnet:?xt=urn:btih:" & repeat('a', 40)
  let uri = base & "&x.pe=Ex-Ample.invalid%3A80&x.pe=ex-ample.invalid:80" &
    "&x.pe=%5B2001%3Adb8%3A0%3A0%3A%3A1%5D%3A65535&x.pe=[2001:DB8::1]:65535" &
    "&x.pe=[::ffff:127.0.0.1]:1&x.pe=127.0.0.1:1"
  let parsed = parseMagnet(uri)
  doAssert parsed.peerHints == @[
    MagnetPeer(host: "ex-ample.invalid", port: 80),
    MagnetPeer(host: "2001:db8::1", port: 65535),
    MagnetPeer(host: "127.0.0.1", port: 1)]
  for bad in ["", ":", "peer", "peer:0", "peer:-1", "peer:65536", "peer:7x",
              "host/path:1", "x%00:123", "user@host:12", "[]:24", "[::1]", "::1:24",
              "[:::]:24", "[1.2.3.4]:8", "300.0.0.1:99", "a..b:8", "-host:80", "peer:1%3g"]:
    doAssert parseMagnet(base & "&x.pe=" & bad).peerHints.len == 0, bad
  doAssert parseMagnet(base & "&x.pe=host:8#example&x.pe=other:9").peerHints ==
    @[MagnetPeer(host: "host", port: 8)]
  var many = base
  for i in 1..100: many.add("&x.pe=localhost:" & $i)
  doAssert parseMagnet(many).peerHints.len == MaxMagnetPeers
  doAssert parseMagnetLink(uri).infoHash == parsed.infoHash

proc fakeDns(client: TorrentClient, host: string, family: Domain): CpsFuture[seq[string]] =
  doAssert host == "peer.invalid"
  if family == AF_INET: completedFuture(@["127.0.0.1", "127.0.0.1"])
  else: completedFuture(@["::1"])

proc stalledDns(client: TorrentClient, host: string, family: Domain): CpsFuture[seq[string]] =
  newCpsFuture[seq[string]]()

proc gating(root: string): CpsVoidFuture {.cps.} =
  let fixture = paddedV1Fixture()
  fixture["info"]["private"] = bInt(1)
  let privateMeta = parseTorrent(encode(fixture))
  let magnet = parseMagnet("magnet:?xt=urn:btih:" & privateMeta.info.infoHashHex &
    "&x.pe=peer.invalid:4000&x.pe=10.10.1.1:4001&x.pe=[::1]:4002" &
    "&x.pe=169.254.1.2:4003&x.pe=[ff02::1]:4004")
  let config = configFor(root)
  let cached = newTorrentClient(privateMeta, config)
  cached.setMagnetPeers(magnet.peerHints)
  doAssert cached.magnetPeers.len == 0
  let restricted = newMagnetClient(magnet, ClientConfig())
  restricted.state = csDownloading
  await waitAll(restricted.startMagnetPeers(fakeDns))
  doAssert restricted.pendingPeers.len == 0
  restricted.stop()

  let tc = newMagnetClient(magnet, config)
  tc.state = csDownloading
  await waitAll(tc.startMagnetPeers(fakeDns))
  doAssert tc.pendingPeers.len == 4 and tc.magnetPeers.len == 0
  doAssert "[::1]:4000" in tc.pendingPeerKeys and "127.0.0.1:4000" in tc.pendingPeerKeys
  let active = newPeerConn("127.0.0.1", 4200, magnet.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  active.state = psActive
  active.source = srcMagnet
  tc.setPeer(active.cachedAddr, active)
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  doAssert tc.peers.len == 0 and tc.pendingPeers.len == 0 and tc.pendingPeerKeys.len == 0
  # A lookup finishing after publication must not recreate its candidate.
  tc.queueMagnetPeer("127.0.0.1", 4300)
  doAssert tc.pendingPeers.len == 0
  tc.stop()
  # Independent tracker confirmation of the same swarm must survive
  # deduplication even when the magnet hint reached the dial queue first.
  let confirmed = newMagnetClient(magnet, config)
  confirmed.state = csDownloading
  let ip = "203.0.113.8"
  confirmed.queueMagnetPeer(ip, 4500)
  doAssert not confirmed.queuePeerIfNeeded(ip, 4500, srcTracker)
  let live = newPeerConn(ip, 4501, magnet.infoHash, confirmed.peerId,
    confirmed.peerEvents, confirmed.localExtensions)
  live.source = srcMagnet
  live.state = psActive
  confirmed.setPeer(live.cachedAddr, live)
  doAssert not confirmed.queuePeerIfNeeded(ip, 4501, srcTracker)
  confirmed.isPrivate = true
  confirmed.applyPrivateProtocolGating()
  doAssert confirmed.pendingPeers.len == 1 and confirmed.popPendingPeer().source == srcTracker
  doAssert confirmed.peers.len == 1 and live.source == srcTracker
  confirmed.stop()
  confirmed.releaseTransfers()
  let stalled = newMagnetClient(magnet, config)
  stalled.state = csDownloading
  let workers = stalled.startMagnetPeers(stalledDns)
  doAssert workers.len == 2
  stalled.stop()
  await withTimeout(waitAll(workers), 500)
  let becomesPrivate = newMagnetClient(magnet, config)
  becomesPrivate.state = csDownloading
  let pending = becomesPrivate.startMagnetPeers(stalledDns)
  becomesPrivate.isPrivate = true
  becomesPrivate.applyPrivateProtocolGating()
  await withTimeout(waitAll(pending), 500)
  doAssert becomesPrivate.pendingPeers.len == 0 and not becomesPrivate.stopSignal.finished
  becomesPrivate.stop()

proc preview(root, host: string, family: Domain): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture(true)))
  let seedListener = tcpListen(host, 0, domain = family)
  let targetListener = tcpListen(host, 0, domain = family)
  let seed = newTorrentClient(meta, configFor(root / "source", seedListener))
  var config = configFor(root / "target", targetListener)
  config.metadataOnly = true
  let endpoint = peerKey(host, seedListener.localPort.uint16)
  let uri = "magnet:?xt=urn:btih:" & meta.info.infoHashHex &
    "&xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex & "&x.pe=" & endpoint
  let tc = newMagnetClient(parseMagnet(uri), config)
  let serving = seed.start()
  let fetching = tc.start()
  try:
    let startedSeed = await seed.events.recv()
    let startedTarget = await tc.events.recv()
    doAssert startedSeed.kind == cekStarted and startedTarget.kind == cekStarted
    let stream = await seedListener.accept()
    doAssert tc.peers[endpoint].source == srcMagnet
    doAssert tc.otherPeerRoutes[endpoint].swarm == srAlternate
    seed.handleIncomingPeer(stream, host, targetListener.localPort.uint16)
    await fetching
    doAssert tc.state == csStopped and not dirExists(root / "target")
    doAssert tc.metainfo.rawInfoDict == meta.rawInfoDict
    doAssert tc.metainfo.rawPieceLayers == meta.rawPieceLayers
    var ready = 0
    while not tc.events.isEmpty:
      if tc.events.tryRecv().get().kind == cekMetadataReady: inc ready
    doAssert ready == 1
    seed.stop()
    await serving
  finally:
    seed.stop()
    tc.stop()
    seedListener.close()
    targetListener.close()

proc ipv6Available(): bool =
  try:
    let listener = tcpListen("::1", 0, domain = AF_INET6)
    listener.close()
    return true
  except CatchableError:
    return false

when defined(testMagnetMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
let root = createTempDir("cps-magnet-hints-", "")
try:
  checkParsing()
  checked(gating(root / "gating"))
  echo "PASS: magnet hint parsing, DNS, address policy, stop and private purge"
  checked(preview(root / "v4", "127.0.0.1", AF_INET))
  echo "PASS: hybrid metadata preview via a single IPv4 magnet hint"
  if ipv6Available():
    checked(preview(root / "v6", "::1", AF_INET6))
    echo "PASS: hybrid metadata preview via a single IPv6 magnet hint"
  else:
    echo "SKIP: IPv6 loopback unavailable"
finally:
  when defined(testMagnetMt): shutdownMtRuntime(loop)
  removeDir(root)
