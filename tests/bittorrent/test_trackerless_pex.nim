## A trackerless transfer bootstraps through a loopback DHT, retains its
## original seed, then uploads to a downloader known only via BEP 11.
import std/tempfiles
import cps/runtime
import cps/bittorrent/[network_route, sha1]
import cps/bittorrent/peer as wire
import cps/io/buffered

const
  Loopback = "127.0.0.1"
  # A documentation address exercises the ordinary public PEX admission
  # path. It is never dialled. Only the local CONNECT fixture sees it.
  Referral = "203.0.113.37"
  ReferralPort = 42137'u16
  SeedPex = 37'u8
  PieceLen = 16384

var
  seedPort, recoveryPort, tunnelPort {.threadvar.}: int

proc getLocalIpv6(): string = ""  # Never probe external routing.

proc run(p: PeerConn): CpsVoidFuture =
  # Test-local transport selection after the production PEX filters,
  # queue and dial scheduler. Preserve the advertised address and port.
  doAssert p.route.bindAddress == Loopback
  case p.source
  of srcDht:
    doAssert p.ip == Loopback and p.port.int in [seedPort, recoveryPort]
  of srcPex:
    doAssert p.ip == Referral and p.port == ReferralPort
    p.route = NetworkRoute(bindAddress: Loopback, proxyKind: pkHttpConnect,
                           proxyHost: Loopback, proxyPort: tunnelPort)
  else:
    raise newException(AssertionDefect, "Unexpected discovery source: " & $p.source)
  wire.run(p)

include cps/bittorrent/client

type
  Root = ref object
    socket: UdpSocket
    advertisedSeed, recovering: bool
    downloads, seeds, recoveryLookups: int
  Endpoint = ref object
    socket: TcpStream
    stream: AsyncStream
    reader: BufferedReader
    remotePex: uint8

proc testId(n: uint8): NodeId =
  result[0] = n
  result[^1] = 77

proc metainfo(data: string): TorrentMetainfo =
  var digest: string
  for value in sha1(data): digest.add(char(value))
  parseTorrent("d4:infod6:lengthi16384e4:name8:clip.dat12:piece lengthi16384e6:pieces20:" &
               digest & "ee")

proc serve(node: Root, tc: TorrentClient): CpsVoidFuture {.cps.} =
  let id = testId(99)
  while true:
    let packet = await node.socket.recvFrom(4096)
    doAssert packet.address == Loopback
    let query = decodeDhtMessage(packet.data)
    doAssert query.isQuery
    let tx = query.transactionId
    var reply: string
    var done = false
    case query.queryType
    of "ping":
      reply = encodePingResponse(tx, id)
    of "find_node":
      reply = encodeFindNodeResponse(tx, id, @[])
    of "get_peers":
      doAssert query.infoHash == tc.metainfo.info.infoHash
      if tc.state == csSeeding and tc.connectedPeerCount < 2:
        # A trackerless seed still announces seed=1, but must welcome
        # other seeds until it has peers to exchange addresses with.
        doAssert not query.noSeed
      # Never offer the PEX downloader, even on a repeated lookup.
      var values: seq[CompactPeer]
      if node.recovering:
        # Discovery can resume without republishing the same port and
        # seed state. The original announcement is still current.
        inc node.recoveryLookups
        values.add((Loopback, recoveryPort.uint16))
        done = true
      elif not node.advertisedSeed:
        node.advertisedSeed = true
        values.add((Loopback, seedPort.uint16))
      reply = encodeGetPeersResponse(tx, id, "lease", values)
    of "announce_peer":
      doAssert query.infoHash == tc.metainfo.info.infoHash and query.token == "lease"
      doAssert not query.impliedPort and query.announcePort == tc.config.listenPort
      if query.seed:
        inc node.seeds
      else:
        inc node.downloads
      reply = encodePingResponse(tx, id)
    else:
      doAssert false, "Unexpected query: " & query.queryType
    doAssert node.socket.trySendToAddr(reply, Loopback, packet.port)
    if done: return

proc readFrame(p: Endpoint): CpsFuture[PeerMessage] {.cps.} =
  while true:
    let header = await p.reader.readExact(4)
    let size = readUint32BE(header, 0).int
    doAssert size <= 65536
    if size == 0: continue
    let body = await p.reader.readExact(size)
    let msg = decodeMessage(body)
    if msg.id == msgExtended and msg.extId == ExtHandshakeId:
      var reg = newExtensionRegistry()
      reg.decodeExtHandshake(msg.extPayload)
      p.remotePex = reg.remoteId(UtPexName)
    return msg

proc acceptPeer(listener: TcpListener, tc: TorrentClient, id: uint8): CpsFuture[Endpoint] {.cps.} =
  let sock = await listener.accept()
  doAssert sock.peerEndpoint().ip == Loopback
  let stream = sock.AsyncStream
  let reader = newBufferedReader(stream, 65536)
  let tunnel = listener.localPort == tunnelPort
  let port = if tunnel: ReferralPort else: listener.localPort.uint16
  if tunnel:
    # Terminate CONNECT locally. Never resolve or forward its target.
    let target = Referral & ":" & $ReferralPort
    let request = await reader.readLine()
    let host = await reader.readLine()
    let blank = await reader.readLine()
    doAssert request == "CONNECT " & target & " HTTP/1.1"
    doAssert host == "Host: " & target and blank.len == 0
    await stream.write("HTTP/1.1 200 Connection established\r\n\r\n")
  let header = await reader.readExact(HandshakeLength)
  let hs = decodeHandshake(header)
  doAssert hs.supportsExtensions and hs.infoHash == tc.metainfo.info.infoHash
  let seed = id == SeedPex
  let hello = "d1:md6:ut_pexi" & $id & "ee1:pi" & $port & "ee"
  let availability = bitfieldMsg(@[(if seed: 0x80'u8 else: 0'u8)])
  await stream.write(encodeHandshake(hs.infoHash, testId(id)) & encodeMessage(availability) &
    encodeMessage(extendedMsg(ExtHandshakeId, hello)) &
    encodeMessage(if seed: unchokeMsg() else: interestedMsg()))
  return Endpoint(socket: sock, stream: stream, reader: reader)

proc supply(p: Endpoint, data: string): CpsVoidFuture {.cps.} =
  var requested, verified = false
  while not verified or p.remotePex == 0:
    let msg = await p.readFrame()
    case msg.id
    of msgRequest:
      doAssert not requested and msg.reqIndex == 0 and msg.reqBegin == 0
      doAssert msg.reqLength.int == data.len
      requested = true
      await p.stream.write(encodeMessage(pieceMsg(0, 0, data)))
    of msgHave:
      doAssert requested and msg.pieceIndex == 0
      verified = true
    else: discard
  doAssert p.remotePex != SeedPex

proc download(p: Endpoint, data: string): CpsVoidFuture {.cps.} =
  var available, unchoked, requested = false
  while true:
    let msg = await p.readFrame()
    case msg.id
    of msgHaveAll: available = true
    of msgBitfield: available = hasPiece(msg.bitfield, 0)
    of msgUnchoke: unchoked = true
    of msgRejectRequest: doAssert false, "Upload rejected"
    of msgPiece:
      doAssert requested and msg.blockIndex == 0 and msg.blockBegin == 0
      doAssert msg.blockData == data
      return
    else: discard
    if available and unchoked and not requested:
      requested = true
      await p.stream.write(encodeMessage(requestMsg(0, 0, PieceLen.uint32)))

proc receiveUpdate(p: Endpoint): CpsVoidFuture {.cps.} =
  while true:
    let msg = await p.readFrame()
    if msg.id == msgExtended and msg.extId == SeedPex:
      let update = decodePexMessage(msg.extPayload)
      doAssert update.added == @[(Referral, ReferralPort)]
      doAssert update.addedFlags == @[uint8(pexOutgoing)]
      doAssert update.added6.len == 0 and update.dropped.len == 0
      return

proc session(dir: string): CpsVoidFuture {.cps.} =
  var data = newString(PieceLen)
  for i in 0 ..< data.len: data[i] = char((i * 13 + 19) mod 256)
  let node = Root(socket: newUdpSocket())
  node.socket.bindAddr(Loopback, 0)
  let seedListener = tcpListen(Loopback, 0)
  let tunnel = tcpListen(Loopback, 0)
  let recovery = tcpListen(Loopback, 0)
  seedPort = seedListener.localPort
  tunnelPort = tunnel.localPort
  recoveryPort = recovery.localPort
  let route = NetworkRoute(bindAddress: Loopback)
  let service = newDhtService(route = route,
    bootstrapNodes = @[DhtNode(ip: Loopback, port: node.socket.localPort.uint16)])
  let tc = newTorrentClient(metainfo(data), ClientConfig(downloadDir: dir,
    enableDht: true, sharedDht: service, route: route, enablePex: true,
    maxPeers: 3, encryptionMode: emPreferPlaintext))
  doAssert tc.trackerTiers.len == 0 and tc.dhtEnabled
  let serving = node.serve(tc)
  let running = tc.start()
  var seed, downloader, fresh: Endpoint
  try:
    seed = await seedListener.acceptPeer(tc, SeedPex)
    doAssert tc.state == csDownloading
    # Peer admission can precede the end of the DHT round. Hold the
    # only piece until the initial downloader announce so both roles
    # are exercised even when the handshake finishes in a few ms.
    while node.downloads == 0:
      if serving.finished: serving.read()
      if running.finished: running.read()
      doAssert not running.finished and not serving.finished
      await cpsSleep(10)
    await seed.supply(data)
    # Wait through the next real discovery round. A torrent must still
    # announce as a seed, without losing the connection that supplied it.
    while node.seeds == 0:
      if serving.finished: serving.read()
      if running.finished: running.read()
      doAssert not running.finished and not serving.finished
      await cpsSleep(10)
    doAssert node.downloads >= 1 and tc.dhtActive
    doAssert tc.state == csSeeding and tc.pieceMgr.isComplete
    let original = tc.peers[peerKey(Loopback, seedPort.uint16)]
    doAssert original.state == psActive and original.source == srcDht
    doAssert tc.peerIsSeed(original) and original.extensions.remoteId(UtPexName) == SeedPex
    doAssert tc.connectedPeerCount == 1 and tc.pexPeersReceived == 0
    # The seed introduces exactly one new peer using our negotiated ID.
    let added = encodePexMessage([(Referral, ReferralPort)], [uint8(pexOutgoing)], [])
    await seed.stream.write(encodeMessage(extendedMsg(seed.remotePex, added)))
    downloader = await tunnel.acceptPeer(tc, 41)
    await downloader.download(data)
    let introduced = tc.peers[peerKey(Referral, ReferralPort)]
    doAssert introduced.source == srcPex and introduced.state == psActive
    doAssert tc.pexPeersReceived == 1 and tc.connectedPeerCount == 2
    # Negotiating the new contact triggers the first nonempty batch.
    await seed.receiveUpdate()
    doAssert original.state == psActive and tc.trackerRuntime.len == 0
    # Remote closures are outside our control. With no PEX link left,
    # wait for automatic DHT rediscovery and serve a second downloader.
    seed.socket.close()
    downloader.socket.close()
    while tc.connectedPeerCount != 0: await cpsSleep(5)
    node.recovering = true
    fresh = await recovery.acceptPeer(tc, 43)
    await fresh.download(data)
    await serving
    doAssert node.seeds == 1 and node.recoveryLookups == 1
    doAssert tc.peers[peerKey(Loopback, recoveryPort.uint16)].source == srcDht
    doAssert tc.state == csSeeding and tc.pexPeersReceived == 1
  finally:
    for p in [seed, downloader, fresh]:
      if p != nil: p.socket.close()
    tc.stop()
    await running
    node.socket.close()
    seedListener.close()
    tunnel.close()
    recovery.close()
  doAssert tc.state == csStopped and service.dhtSock.closed
  doAssert readFile(dir / "clip.dat" / "clip.dat") == data

proc main() =
  let dir = createTempDir("cps-trackerless-pex-", "")
  defer: removeDir(dir)
  let task = withTimeout(session(dir), 20_000)
  runCps(task)
  task.read()
  echo "PASS: trackerless DHT download, seed-to-seed PEX, upload and DHT recovery"

main()
