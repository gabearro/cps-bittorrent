## Real loopback transfers, metadata previews, hash requests and retry paths.
## No trackers, discovery, external network traffic, user files or gateways.
include cps/bittorrent/client
import std/[tempfiles, options]
include v2_fixture

proc checked(future: CpsVoidFuture) =
  let timed = withTimeout(future, 9000)
  runCps(timed)
  timed.read()

proc offlineConfig(root: string, listener: TcpListener = nil): ClientConfig =
  ClientConfig(downloadDir: root, sharedListener: listener, maxPeers: 4,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableDiskPipeline: true, diskQueueBytes: 2 * V2Size, diskHashWorkers: 2,
    maxRacersPerBlock: 1)

proc prepareSeed(root: string, info: TorrentInfo) =
  let sm = newStorageManager(info, root / info.name)
  sm.openFiles()
  try:
    for pi in 0 ..< info.pieceCount: sm.writePiece(pi, v2Bytes(pi))
  finally:
    sm.closeFiles()

proc fixturePeer(tc: TorrentClient, port: uint16): PeerConn =
  result = newPeerConn("127.0.0.1", port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  result.connGeneration = tc.nextConnGeneration
  result.state = psActive
  result.usingV2 = true
  tc.setPeer(result.cachedAddr, result)

proc expectPreview(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture()))
  let uri = "magnet:?xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex
  var config = offlineConfig(root)
  config.metadataOnly = true
  let tc = newMagnetClient(parseMagnet(uri), config)
  tc.state = csDownloading
  let a = tc.fixturePeer(5101)
  let b = tc.fixturePeer(5102)
  a.pendingHaveAll = true
  await lock(tc.mtx)
  try:
    await tc.receiveMetainfo(meta.rawInfoDict, epochTime())
    doAssert tc.layerExchange != nil
    doAssert tc.metadataProgress() == (pieces: 2, received: 1)
    doAssert tc.storageMgr == nil and tc.pieceMgr == nil and not dirExists(root)
    let request = a.commands.tryRecv().get()
    doAssert request.id == msgHashRequest and b.commands.isEmpty
    let q = request.hashRequest
    let answer = meta.info.hashReply(q)
    await tc.handlePeerEvent(PeerEvent(kind: pekHashes, peerAddr: a.cachedAddr,
      connGeneration: a.connGeneration + 1, hashRequest: q, hashes: answer))
    doAssert not tc.metainfo.info.layersComplete and b.commands.isEmpty
    await tc.handlePeerEvent(PeerEvent(kind: pekHashReject, peerAddr: a.cachedAddr,
      connGeneration: a.connGeneration, hashRequest: q))
    doAssert b.commands.tryRecv().get().hashRequest == q
    await tc.handlePeerEvent(PeerEvent(kind: pekHashes, peerAddr: b.cachedAddr,
      connGeneration: b.connGeneration, hashRequest: q, hashes: newString(answer.len)))
    doAssert not tc.metainfo.info.layersComplete and tc.events.isEmpty
    doAssert tc.pieceMgr == nil and tc.storageMgr == nil and not dirExists(root)
    let retried = max(a.hashRetryAt, b.hashRetryAt)
    tc.refreshRequests(retried)
    doAssert a.commands.tryRecv().get().hashRequest == q
    tc.refreshRequests(retried + MetadataTimeoutSec)
    doAssert b.commands.tryRecv().get().hashRequest == q
    await tc.handlePeerEvent(PeerEvent(kind: pekHashes, peerAddr: b.cachedAddr,
      connGeneration: b.connGeneration, hashRequest: q, hashes: answer))
    doAssert tc.metainfo.info.layersComplete and tc.layerExchange == nil
    doAssert tc.metainfo.rawInfoDict == meta.rawInfoDict
    doAssert tc.metainfo.rawPieceLayers == meta.rawPieceLayers
    doAssert tc.events.tryRecv().get().kind == cekMetadataReady
    doAssert tc.state == csStopping and tc.pieceMgr == nil and tc.storageMgr == nil
    doAssert not dirExists(root)
    tc.releaseTransfers()
  finally:
    unlock(tc.mtx)

proc serveProof(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture(true)))
  let tc = newTorrentClient(meta, offlineConfig(root))
  tc.storageMgr = newStorageManager(meta.info, root)
  tc.storageMgr.openFiles()
  tc.state = csSeeding
  let p = tc.fixturePeer(5201)
  let q = HashRequest(root: meta.info.files[1].piecesRoot, index: 8, length: 2, proofLayers: 3)
  await lock(tc.mtx)
  try:
    await tc.serveHashes(p, q)
    doAssert p.commands.tryRecv().get().id == msgHashReject
    tc.storageMgr.writePiece(3, v2Bytes(3))
    tc.pieceMgr.restoreVerifiedPiece(3)
    doAssert p.amChoking
    await tc.serveHashes(p, q)
    let reply = p.commands.tryRecv().get()
    doAssert reply.id == msgHashes and reply.hashRequest == q
    let first = readHash(parseHexStr(V2LayerB))
    let proof = sha256(v2Bytes(3)).hashBytes & newString(32) &
                zeroNode(1).hashBytes & zeroNode(2).hashBytes &
                merkleParent(first, first).hashBytes
    doAssert reply.hashes == proof
    p.usingV2 = false
    await tc.serveHashes(p, q)
    doAssert p.commands.tryRecv().get().id == msgHashReject
    tc.stop()
    tc.releaseTransfers()
  finally:
    unlock(tc.mtx)

proc selection(root: string, paddedV1 = false) =
  let fixture = if paddedV1: paddedV1Fixture() else: v2Fixture(true)
  let tc = newTorrentClient(parseTorrent(encode(fixture)), offlineConfig(root))
  tc.configureFiles(@["skip", "skip", "high", "skip"])
  doAssert tc.selectedPiecesMask == @[false, false, false, false, true]
  doAssert tc.wantedBytes == V2Size - 100
  tc.configurePlayback(PlaybackWindow(active: true, fileIndex: 2, offset: 3, length: 500))
  doAssert tc.playback.first == 4 and tc.playback.past == 5
  doAssert tc.playbackWindow.readyBytes == 0
  tc.pieceMgr.restoreVerifiedPiece(4)
  doAssert tc.playbackWindow.readyBytes == 500
  tc.configureFiles(@["skip", "normal", "skip", "skip"])
  doAssert tc.wantedBytes == 2 * V2Size + 213
  tc.configurePlayback(PlaybackWindow(active: true, fileIndex: 1, length: 500))
  doAssert tc.playback.fileFirst == 1 and tc.playback.filePast == 4
  tc.configureFiles(@["skip", "stream", "stream", "skip"])
  tc.configurePlayback(PlaybackWindow())
  tc.restoreVerifiedPieces(@[false, true, true, false, true])
  doAssert tc.playbackWindow.automatic and tc.playbackWindow.offset == 2 * V2Size
  doAssert tc.playback.first == 3 and tc.playback.past == 4
  doAssert tc.playbackWindow.length == 213
  tc.stop()

proc streamMetadataPeers(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture()))
  let uri = "magnet:?xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex
  let tc = newMagnetClient(parseMagnet(uri), offlineConfig(root))
  tc.configureFiles(@["normal", "stream", "normal", "normal"])
  tc.state = csDownloading
  tc.metainfo = meta
  tc.rawInfoDict = meta.rawInfoDict
  let a = tc.fixturePeer(5450)
  let b = tc.fixturePeer(5451)
  for p in [a, b]:
    p.pendingHaveAll = true
    p.peerChoking = false
  await lock(tc.mtx)
  try:
    await tc.finishMetainfo()
    doAssert a.amInterested and b.amInterested
    doAssert a.activeRequests[0] == (1, 0) and b.activeRequests[0] == (1, BlockSize)
    doAssert a.pendingRequests + b.pendingRequests == 9
    doAssert a.outstandingBytes + b.outstandingBytes == 2 * V2Size + 213
  finally:
    unlock(tc.mtx)
    tc.stop()
    tc.releaseTransfers()

proc hashBudgets(root: string) =
  let tc = newTorrentClient(parseTorrent(encode(v2Fixture())), offlineConfig(root))
  let q = HashRequest(root: tc.metainfo.info.files[1].piecesRoot, length: HashBatchSize)
  let size = HashBatchSize * 32
  let peers = MaxQueuedUploadBytes div MaxQueuedHashBytes
  for i in 0 ..< peers:
    let p = tc.fixturePeer(uint16(5400 + i))
    for j in 0 ..< MaxQueuedHashBytes div size:
      doAssert p.canQueueHashes(size)
      doAssert p.tryQueueHashes(q, newString(size))
    doAssert not p.canQueueHashes(size) and not p.tryQueueHashes(q, newString(size))
  let spare = tc.fixturePeer(5500)
  doAssert not spare.canQueueUpload(size) and not spare.canQueueHashes(size)
  let first = tc.peers[peerKey("127.0.0.1", 5400)]
  first.closeStream()
  first.closeStream()
  doAssert first.commands.isEmpty
  doAssert spare.canQueueUpload(size) and spare.canQueueHashes(size)
  spare.commands.close()
  doAssert not spare.tryQueueHashes(q, newString(size))
  let replacement = tc.fixturePeer(5501)
  for i in 0 ..< MaxQueuedHashBytes div size:
    doAssert replacement.tryQueueHashes(q, newString(size))
  doAssert not tc.fixturePeer(5502).canQueueHashes(size)
  tc.stop()
  tc.releaseTransfers()

proc hybridPex(root: string) =
  let meta = parseTorrent(encode(v2Fixture(true)))
  var config = offlineConfig(root)
  config.enablePex = true
  let tc = newTorrentClient(meta, config)
  tc.state = csDownloading
  let v1 = tc.fixturePeer(5611)
  let v2 = tc.fixturePeer(5612)
  let v1Neighbor = tc.fixturePeer(5618)
  let v2Neighbor = tc.fixturePeer(5619)
  v1.usingV2 = false
  v1Neighbor.usingV2 = false
  v2.infoHash = tc.swarmHash(srAlternate)
  v2Neighbor.infoHash = v2.infoHash
  for peer in [v1, v2, v1Neighbor, v2Neighbor]:
    peer.source = srcTracker
    peer.wasConnected = true
  for peer in [v1, v2]:
    peer.peerSupportsExtensions = true
    peer.extensions.decodeExtHandshake("d1:md6:ut_pexi9eee")
  tc.runPexUpdate()
  for peer in [v1, v2]:
    let update = decodePexMessage(peer.commands.tryRecv().get().extPayload)
    let neighbor = if peer == v1: v1Neighbor else: v2Neighbor
    doAssert (ip: neighbor.ip, port: neighbor.port) in update.added
    for endpoint in update.added:
      doAssert endpoint.port == peer.port or endpoint.port == neighbor.port
  tc.runPexUpdate()
  doAssert v1.commands.isEmpty and v2.commands.isEmpty

  # Route new endpoints on the relay's hash. If private metadata arrives,
  # keep only the routes independently advertised by the tracker.
  let ip = "203.0.113.8"
  tc.processPexPeers(@[(ip: ip, port: 5613'u16), (ip: ip, port: 5614'u16)], @[], v2.cachedAddr)
  doAssert tc.pendingPeerKeys[peerKey(ip, 5613)] == srAlternate
  doAssert not tc.queuePeerIfNeeded(ip, 5613, srcTracker)
  doAssert tc.queuePeerIfNeeded(ip, 5615, srcTracker, swarm = srAlternate)
  doAssert not tc.queuePeerIfNeeded(ip, 5615, srcDht)
  doAssert tc.otherPeerRoutes.len == 2
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  doAssert tc.pendingPeerKeys.len == 2 and tc.pendingPeers.len == 2
  doAssert tc.pendingPeerKeys[peerKey(ip, 5613)] == srPrimary
  doAssert tc.pendingPeerKeys[peerKey(ip, 5615)] == srAlternate
  doAssert tc.otherPeerRoutes.len == 0 and tc.pexPeerFlags.len == 0
  doAssert not tc.queuePeerIfNeeded(ip, 5616, srcDht, swarm = srAlternate)
  while tc.pendingPeers.len > 0:
    doAssert tc.popPendingPeer().source == srcTracker
  tc.stop()
  tc.releaseTransfers()

proc magnetRoutes(root: string): CpsVoidFuture {.cps.} =
  # The SHA-256 digest of a v1-only dictionary does not make it hybrid.
  let legacy = parseTorrent(encode(paddedV1Fixture()))
  var config = offlineConfig(root)
  config.metadataOnly = true
  let invalid = newMagnetClient(MagnetLink(infoHash: legacy.info.infoHash,
    hasV1: true, infoHashV2: sha256(legacy.rawInfoDict)), config)
  invalid.state = csDownloading
  var rejected = false
  try:
    await invalid.receiveMetainfo(legacy.rawInfoDict, epochTime())
  except MetainfoError:
    rejected = true
  doAssert rejected and not invalid.routesKnown.finished and invalid.events.isEmpty
  invalid.stop()
  doAssert invalid.routesKnown.finished
  invalid.releaseTransfers()

  let hybrid = parseTorrent(encode(v2Fixture(true)))
  let fallback = newMagnetClient(hybrid.info.infoHash, @[], config = config)
  fallback.state = csDownloading
  await fallback.receiveMetainfo(hybrid.rawInfoDict, epochTime())
  doAssert fallback.metainfo.info.usesV1Fallback and not fallback.hasAlternate
  doAssert not fallback.queuePeerIfNeeded("203.0.113.9", 5617, srcTracker, swarm = srAlternate)
  doAssert fallback.events.tryRecv().get().kind == cekMetadataReady
  doAssert fallback.storageMgr == nil and not dirExists(root)
  fallback.releaseTransfers()

proc scarceMetadataSlot(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture(true)))
  var config = offlineConfig(root)
  config.enableLsd = true
  config.maxPeers = 1
  let tc = newMagnetClient(MagnetLink(infoHash: meta.info.infoHash,
    hasV1: true, infoHashV2: meta.info.infoHashV2), config)
  tc.state = csDownloading
  doAssert tc.queuePeerIfNeeded("127.0.0.1", 5601, srcLsd)
  let candidate = tc.nextPeer(tc.nextDial())
  let legacy = tc.fixturePeer(candidate.port)
  legacy.wasConnected = true
  legacy.usingV2 = false
  tc.connectedPeerCount = 1
  let other = LsdAnnounce(infoHash: meta.info.infoHashV2.truncated, port: 5603)
  doAssert tc.acceptsLsd(other)
  doAssert tc.queuePeerIfNeeded("127.0.0.2", 5602, srcLsd)
  doAssert tc.queuePeerIfNeeded("127.0.0.3", other.port, srcLsd, swarm = srAlternate)
  doAssert tc.nextDial() < 0 and not legacy.commands.isClosed
  legacy.connectedAt -= MetadataTimeoutSec
  tc.metadataWindow.updateMetadataSource(legacy.cachedAddr, 1, meta.rawInfoDict.len)
  doAssert tc.nextDial() < 0 and not legacy.commands.isClosed
  let start = epochTime()
  tc.requestMetadata(start)
  doAssert tc.metadataWindow.pending.len > 0
  doAssert tc.nextDial() < 0 and not legacy.commands.isClosed
  tc.refreshRequests(start + MetadataTimeoutSec)
  doAssert tc.metadataWindow.pending.len == 0 and tc.metadataWindow.sources.len == 1
  doAssert tc.nextDial() < 0 and legacy.commands.isClosed
  await tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: legacy.cachedAddr,
    connGeneration: legacy.connGeneration))
  doAssert tc.hasPeerSlot and tc.nextDial() >= 0
  let pending = tc.nextPeer(tc.nextDial())
  doAssert pending.swarm == srAlternate and pending.port == other.port
  tc.stop()
  tc.releaseTransfers()

proc scarceLayerSlot(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture(true)))
  let uri = "magnet:?xt=urn:btih:" & meta.info.infoHashHex &
            "&xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex
  var config = offlineConfig(root)
  config.metadataOnly = true
  config.maxPeers = 1
  let tc = newMagnetClient(parseMagnet(uri), config)
  tc.state = csDownloading
  let legacy = tc.fixturePeer(5621)
  legacy.wasConnected = true
  legacy.usingV2 = false
  tc.connectedPeerCount = 1
  await tc.receiveMetainfo(meta.rawInfoDict, epochTime())
  doAssert tc.layerExchange != nil and tc.pieceMgr == nil
  doAssert legacy.commands.isEmpty and not tc.hasPeerSlot
  for i in 0 ..< MaxPendingPeers:
    doAssert tc.queuePeerIfNeeded("203.0.113.7", uint16(6000 + i), srcTracker)
  doAssert tc.queuePeerIfNeeded("203.0.113.8", 5622, srcTracker, swarm = srAlternate)
  doAssert tc.pendingPeers.len == MaxPendingPeers and tc.pendingPeerKeys.len == MaxPendingPeers
  doAssert not tc.queuePeerIfNeeded("203.0.113.9", 5623, srcTracker, swarm = srAlternate)
  doAssert tc.nextDial() < 0 and legacy.commands.isClosed
  await tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: legacy.cachedAddr,
    connGeneration: legacy.connGeneration))
  doAssert tc.hasPeerSlot and tc.nextDial() >= 0
  let pending = tc.nextPeer(tc.nextDial())
  doAssert pending.swarm == srAlternate and pending.source == srcTracker
  doAssert tc.swarmHash(pending.swarm) == meta.info.infoHashV2.truncated
  doAssert not dirExists(root)
  tc.stop()
  tc.releaseTransfers()

proc legacyHandshake(tc: TorrentClient, ip: string): PeerConn =
  result = newPeerConn(ip, 5700, tc.metainfo.info.infoHashV1,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  result.connGeneration = tc.nextConnGeneration
  result.source = srcTracker
  tc.setPeer(result.cachedAddr, result)
  inc tc.halfOpenCount

proc layerSlotHandoff(root: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(v2Fixture(true)))
  var config = offlineConfig(root)
  config.metadataOnly = true
  config.maxPeers = 2
  let tc = newMagnetClient(MagnetLink(infoHash: meta.info.infoHash,
    hasV1: true, infoHashV2: meta.info.infoHashV2), config)
  tc.state = csDownloading
  await tc.receiveMetainfo(meta.rawInfoDict, epochTime())
  doAssert tc.layerExchange != nil

  # A separate port cannot use the IP during a handshake or after a
  # close until the old connection's disconnect has been processed.
  let a = tc.legacyHandshake("192.0.2.1")
  doAssert tc.queuePeerIfNeeded(a.ip, 5701, srcTracker, swarm = srAlternate)
  doAssert tc.nextDial() < 0 and tc.pendingPeers.len == 1
  a.state = psActive
  await tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: a.cachedAddr,
    connGeneration: a.connGeneration))
  doAssert tc.queuePeerIfNeeded("192.0.2.2", 5702, srcTracker, swarm = srAlternate)
  let spare = tc.nextDial()
  doAssert spare >= 0 and tc.nextPeer(spare).port == 5702 and not a.commands.isClosed
  doAssert tc.nextDial() < 0 and a.commands.isClosed
  doAssert tc.nextDial() < 0 and tc.pendingPeers.len == 1
  await tc.handlePeerEvent(PeerEvent(kind: pekDisconnected, peerAddr: a.cachedAddr,
    connGeneration: a.connGeneration))
  let freed = tc.nextDial()
  doAssert freed >= 0 and tc.nextPeer(freed).port == 5701

  # One queued layer source needs only one slot, even across wakeups.
  let b = tc.legacyHandshake("192.0.2.3")
  let c = tc.legacyHandshake("192.0.2.4")
  for peer in [b, c]:
    peer.state = psActive
    await tc.handlePeerEvent(PeerEvent(kind: pekConnected, peerAddr: peer.cachedAddr,
      connGeneration: peer.connGeneration))
  doAssert tc.queuePeerIfNeeded("192.0.2.5", 5703, srcTracker, swarm = srAlternate)
  doAssert tc.nextDial() < 0 and tc.nextDial() < 0
  doAssert b.commands.isClosed xor c.commands.isClosed
  tc.stop()
  tc.releaseTransfers()

proc loopback(root: string, hybrid, preview: bool,
              alternate: bool = false, paddedV1: bool = false,
              viaV2: bool = false, stalePrimary: bool = false,
              streaming: bool = false, rolling: bool = false): CpsVoidFuture {.cps.} =
  let meta = parseTorrent(encode(if paddedV1: paddedV1Fixture() else: v2Fixture(hybrid)))
  let source = root / "source"
  let target = root / "target"
  prepareSeed(source, meta.info)
  let seedListener = tcpListen("127.0.0.1", 0)
  let targetListener = tcpListen("127.0.0.1", 0)
  var sourceConfig = offlineConfig(source, seedListener)
  var config = offlineConfig(target, targetListener)
  if viaV2: config.maxPeers = 1
  if alternate or (viaV2 and not stalePrimary):
    sourceConfig.encryptionMode = emRequireEncrypted
    config.encryptionMode = emRequireEncrypted
  let seed = newTorrentClient(meta, sourceConfig)
  config.metadataOnly = preview
  var uri = if paddedV1: "magnet:?xt=urn:btih:" & meta.info.infoHashHex
            else: "magnet:?xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex
  if hybrid and not alternate: uri.add("&xt=urn:btih:" & meta.info.infoHashHex)
  let tc = if streaming: newTorrentClient(meta, config) else: newMagnetClient(parseMagnet(uri), config)
  if rolling: tc.configureFiles(@["normal", "stream", "normal", "normal"])
  let seeding = seed.start()
  let downloading = tc.start()
  try:
    let startedSeed = await seed.events.recv()
    let startedTarget = await tc.events.recv()
    doAssert startedSeed.kind == cekStarted and seed.state == csSeeding
    doAssert startedTarget.kind == cekStarted and tc.state == csDownloading
    if streaming:
      await tc.setStreamingWindow(1, 2 * V2Size, high(int64))
      doAssert tc.playback.first == 3 and tc.playback.past == 4
      doAssert tc.playbackWindow.length == 213 and tc.playbackWindow.readyBytes == 0
    let port = seedListener.localPort.uint16
    if viaV2:
      # Use the LAN peer source for literal loopback. Only the alternate
      # route reaches the seed, including after a stale primary handshake.
      # Match the LSD receiver's atomic batch. Enqueue wakes the dialer
      # immediately, so check the heap before releasing the client lock.
      await lock(tc.mtx)
      try:
        if stalePrimary: doAssert tc.queuePeerIfNeeded("127.0.0.1", port, srcLsd)
        let queued = tc.queuePeerIfNeeded("127.0.0.1", port, srcLsd, swarm = srAlternate)
        doAssert queued != stalePrimary and tc.pendingPeers.len == 1
      finally:
        unlock(tc.mtx)
      if stalePrimary:
        let failed = await seedListener.accept()
        let first = await readExactRaw(failed, HandshakeLength)
        doAssert decodeHandshake(first).infoHash == meta.info.infoHash
        failed.close()
    else:
      let connected = await tc.addPeer("127.0.0.1", port, srcTracker)
      doAssert connected
    let stream = await seedListener.accept()
    if viaV2:
      let key = peerKey("127.0.0.1", port)
      doAssert tc.peers[key].infoHash == meta.info.infoHashV2.truncated
      doAssert tc.metainfo.info.infoHash == meta.info.infoHash
      doAssert (key in tc.failedPeers) == stalePrimary and key notin tc.alternateFailures
    seed.handleIncomingPeer(stream, "127.0.0.1", targetListener.localPort.uint16)
    if preview:
      await downloading
      var ready = 0
      while not tc.events.isEmpty:
        if tc.events.tryRecv().get().kind == cekMetadataReady: inc ready
      doAssert ready == 1 and tc.state == csStopped
      doAssert tc.storageMgr == nil and not dirExists(target)
    else:
      while tc.state == csDownloading: await cpsSleep(5)
      doAssert tc.state == csSeeding and tc.pieceMgr.isComplete
      doAssert tc.pieceMgr.bytesRemaining == 0 and tc.pieceMgr.progress == 1
      doAssert tc.pieceMgr.downloaded == meta.info.totalLength
      if streaming:
        doAssert tc.playbackWindow.readyBytes == 213 and tc.streamHistory.mean > 0
        let tail = await tc.readPlayback(1, 2 * V2Size, 213)
        doAssert tail == v2Bytes(3)
      if rolling:
        doAssert tc.streamHistory.mean > 0 and not tc.playbackWindow.active
        doAssert tc.streamPriority.cursor == tc.streamPriority.files.len
      tc.stop()
      await downloading
      doAssert readFile(target / "demo/a") == "abc"
      doAssert readFile(target / "demo/b") == repeat('x', 2 * V2Size + 213)
      doAssert readFile(target / "demo/sub/c") == repeat('y', V2Size - 100)
      doAssert getFileSize(target / "demo/z") == 0 and not dirExists(target / "demo/.pad")
    doAssert tc.metainfo.rawInfoDict == meta.rawInfoDict
    doAssert tc.metainfo.rawPieceLayers == meta.rawPieceLayers
    if viaV2:
      doAssert tc.metainfo.info.infoHash == meta.info.infoHash
      doAssert tc.metainfo.info.alternateInfoHash == meta.info.infoHashV2.truncated
      doAssert tc.pendingPeerKeys.len == 0 and tc.otherPeerRoutes.len == 0
    if alternate:
      doAssert tc.metainfo.info.infoHash == meta.info.infoHashV2.truncated
      doAssert tc.metainfo.info.alternateInfoHash == meta.info.infoHash
    seed.stop()
    await seeding
  finally:
    tc.stop()
    seed.stop()
    seedListener.close()
    targetListener.close()

when defined(testV2Mt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
let root = createTempDir("cps-v2-loopback-", "")
try:
  checked(expectPreview(root / "preview"))
  checked(serveProof(root / "proof"))
  hashBudgets(root / "budgets")
  selection(root / "selection")
  selection(root / "selection-v1", paddedV1 = true)
  echo "PASS: v2 metadata-only retries, verified leaf proofs, playback and selection"
  checked(loopback(root / "pure", false, false))
  checked(loopback(root / "stream", false, false, streaming = true))
  echo "PASS: streaming a short v2 tail via a loopback peer, verifying it and finishing the other files"
  checked(loopback(root / "rolling", true, false, rolling = true))
  echo "PASS: standalone stream priority survives hybrid magnet metadata and finishes all selected files"
  checked(streamMetadataPeers(root / "stream-metadata"))
  echo "PASS: peers unchoked before metadata share the first streaming piece and exact tail bytes"
  checked(loopback(root / "hybrid", true, false))
  checked(loopback(root / "encrypted-alias", true, false, alternate = true))
  checked(loopback(root / "preview-transfer", true, true))
  echo "PASS: pure v2 and hybrid magnet downloads and file-free preview over loopback"
  hybridPex(root / "pex")
  checked(magnetRoutes(root / "routes"))
  echo "PASS: swarm-specific peer exchange, private gating and magnet route validation"
  checked(scarceMetadataSlot(root / "scarce-metadata"))
  checked(scarceLayerSlot(root / "scarce"))
  checked(layerSlotHandoff(root / "handoff"))
  checked(loopback(root / "alternate-only", true, false, viaV2 = true))
  checked(loopback(root / "retry", true, true, viaV2 = true, stalePrimary = true))
  echo "PASS: alternate-only MSE transfer, stale primary retry, and a single slot for hash layers"
  checked(loopback(root / "padded-v1", false, false, paddedV1 = true))
  echo "PASS: v1 magnet download and seeding with repeated synthetic padding paths"
finally:
  when defined(testV2Mt): shutdownMtRuntime(loop)
  removeDir(root)
