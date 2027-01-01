## Drive real BEP 9 events and outgoing extension commands without sockets.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/[options, tempfiles]

proc sampleInfo(fullPieces = 0): string =
  let padding = fullPieces * MetadataBlockSize
  "d7:comment" & $padding & ":" & repeat('x', padding) &
    "6:lengthi8e4:name4:demo12:piece lengthi4e6:pieces40:" & repeat('p', 40) & "e"

proc magnet(info, root: string): TorrentClient =
  var config = defaultConfig()
  config.downloadDir = root
  result = newMagnetClient(sha1mod.sha1(info), @[], "", config)
  result.state = csDownloading

proc folderInfo(name, file: string): string =
  "d5:filesld6:lengthi8e4:pathl" & $file.len & ":" & file & "eee4:name" &
    $name.len & ":" & name & "12:piece lengthi4e6:pieces40:" & repeat('x', 40) & "e"

proc fileClient(root, name: string, registry: DownloadDestinations): TorrentClient =
  let config = ClientConfig(downloadDir: root, sharedDestinations: registry,
    sharedListener: TcpListener(), sharedNatMgr: NatManager(protocol: npNone))
  newTorrentClient(parseTorrent("d4:info" & folderInfo(name, "existing.bin") & "e"), config)

proc expectStorageFailure(tc: TorrentClient) =
  let started = tc.start()
  let timed = withTimeout(started, 3000)
  runCps(timed)
  doAssert started.hasError and tc.state == csStopped
  let error = tc.events.tryRecv().get()
  doAssert error.kind == cekError and error.errMsg.len > 0
  doAssert tc.events.tryRecv().get().kind == cekStopped

proc send(tc: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peerKey(peer.ip, peer.port)
  evt.connGeneration = peer.connGeneration
  runCps(lock(tc.mtx))
  try:
    let handling = tc.handlePeerEvent(evt)
    runCps(handling)
    handling.read()
  finally:
    unlock(tc.mtx)

proc startDial(tc: TorrentClient, ip: string, port: uint16): PeerConn =
  result = newPeerConn(ip, port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  result.connGeneration = tc.nextConnGeneration
  tc.setPeer(result.cachedAddr, result)
  inc tc.halfOpenCount

proc connect(tc: TorrentClient, port: uint16): PeerConn =
  result = tc.startDial("127.0.0.1", port)
  result.state = psActive
  tc.send(result, PeerEvent(kind: pekConnected))
  if tc.pieceMgr == nil:
    doAssert result.commands.len == 0
  else:
    doAssert result.commands.tryRecv().get().id == msgBitfield

proc announce(tc: TorrentClient, peer: PeerConn, size: int, enabled = true) =
  var registry = newExtensionRegistry()
  discard registry.registerExtension(UtPexName)
  if enabled: discard registry.registerExtension(UtMetadataName)
  let handshake = decode(encodeExtHandshake(registry, size, peer.port))
  if not enabled:
    handshake["m"][UtMetadataName] = bInt(0)
  peer.extensions.decodeExtHandshake(encode(handshake))
  tc.send(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))

proc message(tc: TorrentClient, peer: PeerConn, payload: string) =
  tc.send(peer, PeerEvent(kind: pekExtMessage, extName: UtMetadataName, extPayload: payload))

proc take(peer: PeerConn, kind = mtRequest): auto =
  let command = peer.commands.tryRecv().get()
  doAssert command.id == msgExtended and command.extId == 2
  let reply = decodeMetadataMsg(command.extPayload)
  doAssert reply.msgType == kind
  reply

proc checkBounds(tc: TorrentClient) =
  let window = tc.metadataWindow
  if window == nil: return
  doAssert window.pending.len + window.alternatesActive <= MetadataRequestLimit
  var seen: HashSet[int]
  for req in window.pending:
    doAssert not seen.containsOrIncl(req.piece)
    doAssert not tc.metadataExchange.received[req.piece]
  var count = 0
  for source in window.sources:
    doAssert source.inFlight in 0 .. MetadataPerPeer
    count += source.inFlight
  doAssert count == window.pending.len + window.alternatesActive

discard getEventLoop()
let root = createTempDir("cps-metadata-", "")
try:
  block privateTransition:
    let info = sampleInfo()[0 .. ^2] & "7:privatei1ee"
    let tc = magnet(info, root)
    let originalId = tc.peerId
    let tracker = tc.connect(5750)
    tracker.source = srcTracker
    tracker.peerSupportsExtensions = true
    let incoming = tc.connect(5751)
    incoming.source = srcIncoming
    let supplier = tc.connect(5752)
    supplier.source = srcPex
    let pending = newPeerConn("127.0.0.1", 5753, tc.metainfo.info.infoHash,
                              tc.peerId, tc.peerEvents, tc.localExtensions)
    pending.source = srcHolepunch
    inc tc.nextConnGeneration
    pending.connGeneration = tc.nextConnGeneration
    tc.setPeer(pending.cachedAddr, pending)
    inc tc.halfOpenCount
    let ip = "203.0.113.8"
    doAssert tc.queuePeerIfNeeded(ip, 5754, srcTracker)
    for source in [srcPex, srcDht, srcLsd, srcHolepunch]:
      doAssert tc.queuePeerIfNeeded(ip, uint16(5800 + ord(source)), source)
    tc.pexPeerFlags[supplier.cachedAddr] = uint8(pexHolepunch)
    tc.hp.recordRelay(supplier.cachedAddr, tracker.cachedAddr)
    var remote = newExtensionRegistry()
    remote.decodeExtHandshake(encodeExtHandshake(tracker.extensions))
    doAssert remote.supportsExtension(UtHolepunchName) and remote.supportsExtension(UtPexName)

    tc.announce(supplier, info.len)
    doAssert supplier.take().piece == 0
    tc.message(supplier, encodeMetadataData(0, info.len, info))
    doAssert tc.isPrivate and tc.peerId == originalId and tc.rawInfoDict == info
    doAssert tc.pendingPeers.len == 1 and tc.pendingPeerKeys.len == 1
    doAssert tc.popPendingPeer().source == srcTracker
    doAssert tc.pendingPeerKeys.len == 0 and tc.pexPeerFlags.len == 0
    doAssert not tc.hp.hasRelay(supplier.cachedAddr)
    doAssert tc.connectedPeerCount == 2 and tc.halfOpenCount == 0
    doAssert supplier.commands.isClosed and pending.commands.isClosed
    doAssert tc.peers.len == 2 and tc.peers[tracker.cachedAddr] == tracker
    doAssert tc.peers[incoming.cachedAddr] == incoming
    doAssert not tc.peerEvents.isClosed
    for source in [srcPex, srcDht, srcLsd, srcHolepunch]:
      doAssert not tc.queuePeerIfNeeded(ip, 5755, source)
      doAssert not runCps(tc.addPeer("127.0.0.1", 5756, source, bypassBackoff = true))
    let withdrawal = tracker.commands.tryRecv().get()
    doAssert withdrawal.id == msgExtended and withdrawal.extId == ExtHandshakeId
    remote.decodeExtHandshake(withdrawal.extPayload)
    doAssert not remote.supportsExtension(UtPexName) and not remote.supportsExtension(UtHolepunchName)
    doAssert remote.supportsExtension(UtMetadataName) and remote.supportsExtension(ExtUploadOnly)
    doAssert remote.supportsExtension(ExtLtDontHave)
    let replacement = tc.connect(pending.port)
    replacement.source = srcTracker
    tc.send(pending, PeerEvent(kind: pekDisconnected))
    doAssert tc.peers[replacement.cachedAddr] == replacement and tc.connectedPeerCount == 3
    tc.releaseTransfers()
    tc.releaseNetwork()
    echo "PASS: private metadata retires discovery peers, preserves tracker slots and withdraws extensions"

  block bounded:
    let info = sampleInfo(2 * MetadataRequestLimit)
    let tc = magnet(info, root)
    var peers: seq[PeerConn]
    for i in 0 ..< 6:
      let p = tc.connect(uint16(5800 + i))
      tc.announce(p, info.len)
      tc.announce(p, info.len)
      tc.checkBounds()
      peers.add(p)
    doAssert tc.metadataWindow.pending.len == MetadataRequestLimit
    var requested: HashSet[int]
    var served: HashSet[uint16]
    while tc.metadataWindow != nil:
      let before = requested.len
      for p in peers:
        if tc.metadataWindow == nil: break
        if p.commands.len == 0: continue
        let piece = p.take().piece
        doAssert not requested.containsOrIncl(piece)
        served.incl(p.port)
        tc.message(p, encodeMetadataData(piece, info.len, info.getMetadataPiece(piece)))
        tc.checkBounds()
      doAssert requested.len > before, "metadata window stalled"
    doAssert served.len == peers.len
    doAssert requested.len == 2 * MetadataRequestLimit + 1
    doAssert tc.rawInfoDict == info and tc.pieceMgr != nil
    doAssert tc.metainfo.rawInfoDict == info and tc.metainfo.info.pieces == repeat('p', 40)
    doAssert tc.pieceMgr.info.pieces == tc.metainfo.info.pieces
    tc.storageMgr.closeFiles()
    echo "PASS: bounded requests, every peer participates, one request per metadata piece"

  block handoff:
    let info = sampleInfo(2)
    let tc = magnet(info, root)
    let a = tc.connect(5810)
    let b = tc.connect(5811)
    let c = tc.connect(5812)
    tc.announce(a, info.len)
    tc.announce(b, info.len)
    for i in 0 .. 2: doAssert a.take().piece == i
    doAssert b.commands.len == 0
    tc.message(b, encodeMetadataReject(1))
    doAssert b.commands.len == 0
    tc.message(a, encodeMetadataReject(1))
    doAssert b.take().piece == 1
    tc.message(a, encodeMetadataData(1, info.len, info.getMetadataPiece(1)))
    doAssert tc.metadataExchange.receivedCount == 0
    tc.send(a, PeerEvent(kind: pekDisconnected))
    doAssert toHashSet([b.take().piece, b.take().piece]) == toHashSet([0, 2])
    tc.announce(c, info.len)
    b.extensions.decodeExtHandshake("d1:md6:ut_pexi5eee")
    tc.send(b, PeerEvent(kind: pekExtHandshake, extRegistry: b.extensions))
    doAssert c.commands.len == 0 and b.extensions.remoteId(UtMetadataName) == 2
    tc.announce(b, info.len, enabled = false)
    doAssert c.commands.len == 3
    tc.checkBounds()
    tc.releaseTransfers()
    doAssert tc.metadataWindow == nil
    echo "PASS: rejects, disconnects and disabled extensions release only their own requests"

  block alternateWake:
    let info = sampleInfo()[0 .. ^2] & "7:privatei1ee"
    let tc = magnet(info, root)
    let original = tc.connect(5813)
    original.source = srcPex
    let helper = tc.connect(5814)
    helper.source = srcTracker
    let wait = tc.waitForRefresh()
    let wake = tc.requestWake
    tc.announce(original, info.len)
    doAssert original.take().piece == 0 and not wake.finished
    let window = tc.metadataWindow
    let at = window.pending[0].sentAt + MetadataAlternateSec
    tc.announce(helper, info.len)
    doAssert wake.finished and window.wakeAt == at
    runCps(wait)
    tc.refreshRequests(at - 0.1)
    doAssert helper.commands.len == 0
    tc.refreshRequests(at)
    doAssert helper.take().piece == 0 and window.alternatesActive == 1
    tc.checkBounds()
    tc.refreshRequests(at + MetadataAlternateSec)
    doAssert helper.commands.len == 0 and original.commands.len == 0
    tc.message(helper, encodeMetadataData(0, info.len, info))
    doAssert tc.rawInfoDict == info and tc.isPrivate and tc.metadataWindow == nil
    doAssert original.commands.isClosed and window.pending.len == 0
    doAssert window.alternatesActive == 0 and window.sources[0].retryAt == 0
    tc.releaseTransfers()
    echo "PASS: a new provider wakes BEP 9, wins a bounded backup and enforces private discovery"

  block originalWins:
    let info = sampleInfo()
    for failure in 0 .. 4:
      let tc = magnet(info, root)
      let a = tc.connect(5815)
      let b = tc.connect(5816)
      let c = tc.connect(5817)
      tc.announce(a, info.len)
      tc.announce(b, info.len)
      tc.announce(c, info.len + 1)
      let window = tc.metadataWindow
      let at = window.pending[0].sentAt + MetadataAlternateSec
      tc.refreshRequests(at)
      doAssert a.take().piece == 0 and b.take().piece == 0
      tc.message(c, encodeMetadataData(0, info.len, info))
      doAssert window.alternatesActive == 1
      case failure
      of 0: tc.message(b, encodeMetadataReject(0))
      of 1: tc.message(b, encodeMetadataData(0, info.len, repeat('z', info.len)))
      of 2: tc.send(b, PeerEvent(kind: pekDisconnected))
      of 3: tc.announce(b, info.len, enabled = false)
      else: discard
      tc.refreshRequests(at + MetadataAlternateSec)
      doAssert c.commands.len == 0 and window.alternatesSent == 1
      tc.checkBounds()
      tc.message(a, encodeMetadataData(0, info.len, info))
      doAssert tc.rawInfoDict == info and window.pending.len == 0
      doAssert window.sources[0].retryAt == 0 and window.alternatesActive == 0
      tc.message(b, encodeMetadataReject(0))
      doAssert tc.rawInfoDict == info
      tc.releaseTransfers()
    echo "PASS: slow originals survive corrupt, unsolicited, disabled and disconnected alternates"

  block alternateBounds:
    for pieces in [4, MetadataRequestLimit - 1]:
      let info = sampleInfo(pieces - 1)
      let tc = magnet(info, root)
      var peers: seq[PeerConn]
      for i in 0 .. 5:
        peers.add(tc.connect(uint16(5900 + i)))
        tc.announce(peers[^1], info.len)
      let window = tc.metadataWindow
      let first = window.pending[0].source
      let sent = window.pending[^1].sentAt
      tc.refreshRequests(sent + MetadataAlternateSec)
      tc.checkBounds()
      doAssert window.alternatesActive == min(MetadataAlternateLimit, MetadataRequestLimit - pieces)
      let backup = window.pending[0].alternate
      doAssert backup != nil
      tc.refreshRequests(sent + MetadataTimeoutSec)
      tc.checkBounds()
      doAssert first.inFlight == 0 and first.retryAt > sent + MetadataTimeoutSec
      doAssert window.pending[0].source == backup and backup.retryAt == 0
      doAssert window.alternatesActive == 0 and window.alternatesSent <= MetadataAlternateLimit
      tc.releaseTransfers()
    echo "PASS: alternate ownership honors request caps and independent timeout deadlines"

  block timeoutHandoff:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let a = tc.connect(5820)
    tc.announce(a, info.len)
    doAssert a.take().piece == 0
    let expiry = tc.metadataWindow.pending[0].sentAt + MetadataTimeoutSec
    tc.refreshRequests(expiry - 0.1)
    doAssert tc.metadataWindow.pending.len == 1
    tc.refreshRequests(expiry)
    doAssert tc.metadataWindow.pending.len == 0
    tc.refreshRequests(expiry + RequestRetrySec - 0.1)
    doAssert a.commands.len == 0
    tc.refreshRequests(expiry + RequestRetrySec)
    doAssert a.take().piece == 0
    let b = tc.connect(5821)
    tc.announce(b, info.len)
    tc.refreshRequests(expiry + RequestRetrySec + MetadataTimeoutSec)
    doAssert b.take().piece == 0 and a.commands.len == 0
    echo "PASS: timeouts retry a lone peer and immediately hand off to a ready alternative"

  block cooldown:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let a = tc.connect(5830)
    tc.announce(a, info.len)
    doAssert a.take().piece == 0
    for i in 0 ..< 10:
      tc.message(a, encodeMetadataReject(0))
      tc.announce(a, info.len)
      doAssert a.commands.len == 0
    tc.refreshRequests(tc.metadataWindow.sources[0].retryAt)
    doAssert a.take().piece == 0
    tc.message(a, encodeMetadataData(0, info.len, repeat('z', info.len)))
    doAssert a.commands.len == 0 and tc.metadataExchange.receivedCount == 0
    tc.refreshRequests(tc.metadataWindow.sources[0].retryAt)
    doAssert a.take().piece == 0
    tc.message(a, encodeMetadataData(0, info.len, info))
    doAssert tc.rawInfoDict == info
    tc.storageMgr.closeFiles()
    echo "PASS: repeated rejects and a hash mismatch back off and recover without a new peer"

  block validation:
    let info = sampleInfo(1)
    let tail = info.getMetadataPiece(1)
    let tc = magnet(info, root)
    let a = tc.connect(5840)
    tc.announce(a, info.len)
    doAssert a.take().piece == 0 and a.take().piece == 1
    tc.message(a, encodeMetadataData(0, info.len, info.getMetadataPiece(0)))
    var owner = a
    for i, bad in [encodeMetadataData(1, info.len, tail[0 .. ^2]),
                   encodeMetadataData(1, info.len, tail & "!"),
                   encodeMetadataData(1, info.len - 1, tail)]:
      let other = tc.connect(uint16(5841 + i))
      tc.announce(other, info.len)
      tc.message(owner, bad)
      doAssert tc.metadataExchange.receivedCount == 1
      doAssert other.take().piece == 1 and other.commands.len == 0
      owner = other
    tc.message(owner, encodeMetadataData(1, info.len, tail))
    doAssert tc.rawInfoDict == info
    tc.storageMgr.closeFiles()
    echo "PASS: invalid final pieces are reassigned without repeating good pieces"

  block retrySize:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let a = tc.connect(5850)
    let b = tc.connect(5851)
    tc.announce(a, high(int))
    tc.announce(b, info.len, enabled = false)
    doAssert tc.metadataExchange.totalSize == 0
    tc.announce(a, info.len + 1)
    tc.announce(b, info.len)
    doAssert a.take().piece == 0 and b.commands.len == 0
    tc.message(a, encodeMetadataData(0, info.len + 1, info & "x"))
    doAssert b.take().piece == 0
    tc.message(b, encodeMetadataData(0, info.len, info))
    doAssert tc.rawInfoDict == info
    tc.storageMgr.closeFiles()
    echo "PASS: wrong initial metadata size and failed hash yield to another source"

  block oldGeneration:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let old = tc.connect(5852)
    tc.announce(old, info.len)
    doAssert old.take().piece == 0
    tc.send(old, PeerEvent(kind: pekDisconnected))
    let replacement = tc.connect(old.port)
    tc.announce(replacement, info.len)
    doAssert replacement.take().piece == 0
    tc.message(old, encodeMetadataReject(0))
    tc.message(old, encodeMetadataData(0, info.len, info))
    tc.send(old, PeerEvent(kind: pekDisconnected))
    doAssert tc.metadataWindow.pending.len == 1
    tc.message(replacement, encodeMetadataData(0, info.len, info))
    doAssert tc.rawInfoDict == info
    tc.storageMgr.closeFiles()
    echo "PASS: stale transport events leave a replacement peer's reservation intact"

  block advertise:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let a = tc.connect(5853)
    let b = tc.connect(5854)
    tc.announce(a, 0)
    tc.announce(b, info.len)
    doAssert b.take().piece == 0
    tc.message(b, encodeMetadataData(0, info.len, info))
    doAssert a.commands.tryRecv().get().id == msgBitfield
    let update = a.commands.tryRecv().get()
    doAssert update.id == msgExtended and update.extId == ExtHandshakeId
    var reg = newExtensionRegistry()
    reg.decodeExtHandshake(update.extPayload)
    doAssert reg.metadataSize == info.len and reg.supportsExtension(UtMetadataName)
    tc.announce(a, 0)
    doAssert a.commands.len == 0
    doAssert b.commands.tryRecv().get().id == msgBitfield and b.commands.len == 0
    tc.storageMgr.closeFiles()
    echo "PASS: waiting magnets learn about verified metadata exactly once"

  block serving:
    let info = sampleInfo()
    let tc = magnet(info, root)
    let p = tc.connect(5860)
    tc.announce(p, 0)
    tc.message(p, encodeMetadataRequest(0))
    doAssert p.take(mtReject).piece == 0
    tc.rawInfoDict = info
    for invalid in [-1, 1, high(int)]:
      tc.message(p, encodeMetadataRequest(invalid))
      doAssert p.take(mtReject).piece == invalid
    tc.message(p, encodeMetadataRequest(0))
    let reply = p.take(mtData)
    doAssert reply.totalSize == info.len and reply.data == info
    echo "PASS: serving rejects unavailable metadata and invalid piece numbers"

  block metadataHandoff:
    let tc = magnet(sampleInfo(), root)
    tc.config.maxPeers = 2
    let a = tc.startDial("192.0.2.1", 5800)
    doAssert tc.queuePeerIfNeeded(a.ip, 5801, srcTracker)
    doAssert tc.nextDial() < 0 and tc.pendingPeers.len == 1
    a.state = psActive
    tc.send(a, PeerEvent(kind: pekConnected))
    doAssert tc.nextDial() < 0 and not a.commands.isClosed
    a.connectedAt -= MetadataTimeoutSec + 1
    doAssert tc.queuePeerIfNeeded("192.0.2.2", 5802, srcTracker)
    let free = tc.nextDial()
    doAssert free >= 0 and tc.nextPeer(free).port == 5802
    doAssert not a.commands.isClosed and tc.pendingPeers.len == 1

    let b = tc.startDial("192.0.2.2", 5802)
    b.state = psActive
    tc.send(b, PeerEvent(kind: pekConnected))
    b.connectedAt -= MetadataTimeoutSec + 1
    doAssert tc.nextDial() < 0 and a.commands.isClosed
    doAssert tc.nextDial() < 0 and not b.commands.isClosed
    tc.send(a, PeerEvent(kind: pekDisconnected))
    let released = tc.nextDial()
    doAssert released >= 0 and tc.nextPeer(released).port == 5801
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
    echo "PASS: magnet keeps occupied routes queued, uses a free host and retires only one peer"

  block earlyBlocks:
    let info = sampleInfo()
    for fast in [false, true]:
      let tc = magnet(info, root)
      let p = tc.connect(5861)
      p.peerSupportsFastExt = fast
      tc.announce(p, 0)
      for granted in [false, true]:
        if granted:
          tc.send(p, PeerEvent(kind: pekInterested))
          doAssert p.commands.tryRecv().get().id == msgUnchoke
        doAssert p.amChoking != granted
        tc.send(p, PeerEvent(kind: pekRequest,
          reqIndex: 1, reqBegin: 0, reqLength: 4))
        if fast:
          let reply = p.commands.tryRecv().get()
          doAssert reply.id == msgRejectRequest
          doAssert reply.reqIndex == 1 and reply.reqBegin == 0 and reply.reqLength == 4
        doAssert p.commands.len == 0 and tc.storageMgr == nil
      doAssert p.timeline.requested == 2 and p.timeline.declined == 2
      tc.stop()
      tc.releaseNetwork()
      tc.releaseTransfers()
    echo "PASS: requests before metadata get an explicit Fast rejection even after a grant"

  block lateConflict:
    let registry = newDownloadDestinations()
    let folder = root / "shared"
    let owner = fileClient(root, "shared", registry)
    owner.prepareStorage(owner.metainfo.info)
    owner.storageMgr.openFiles()
    owner.state = csDownloading
    owner.storageMgr.writePiece(0, "keep")
    let info = folderInfo("shared", "other.bin")
    let late = magnet(info, root & "/./dummy/..")
    late.config.sharedDestinations = registry
    doAssert late.metainfo.info.name != owner.metainfo.info.name
    doAssert late.metainfo.info.infoHash != owner.metainfo.info.infoHash
    let source = late.connect(5870)
    late.announce(source, info.len)
    doAssert source.take().piece == 0
    var blocked = false
    try:
      late.message(source, encodeMetadataData(0, info.len, info))
    except StorageError as err:
      blocked = "overlaps" in err.msg
    doAssert blocked and late.storageMgr == nil
    late.releaseTransfers()
    doAssert not fileExists(folder / "other.bin")
    doAssert readFile(folder / "existing.bin").startsWith("keep")
    owner.stop()
    doAssert owner.state == csStopping
    # Detaching the owner from a GUI table must not release its handles.
    let duringStop = fileClient(root, "shared", registry)
    duringStop.expectStorageFailure()
    doAssert duringStop.storageMgr == nil and registry.roots.len == 1
    owner.releaseTransfers()
    let retry = magnet(info, root)
    retry.config.sharedDestinations = registry
    let uploader = retry.connect(5871)
    retry.announce(uploader, info.len)
    retry.message(uploader, encodeMetadataData(0, info.len, info))
    doAssert fileExists(folder / "other.bin")
    owner.releaseTransfers()
    doAssert registry.roots.len == 1
    retry.releaseTransfers()
    doAssert registry.roots.len == 0
    echo "PASS: late magnet conflicts preserve live files and reserve through shutdown"

  block overlappingRoots:
    let group = newDownloadDestinations()
    let owner = fileClient(root / "tree", "Café", group)
    owner.prepareStorage(owner.metainfo.info)
    for (base, name) in [(root, "tree"), (root / "tree" / "Café", "child")]:
      let nested = fileClient(base, name, group)
      nested.expectStorageFailure()
      doAssert nested.storageMgr == nil
    when defined(macosx):
      for name in ["CAFÉ", "CAFE\u0301"]:
        let alias = fileClient(root / "TREE", name, group)
        alias.expectStorageFailure()
        doAssert alias.storageMgr == nil
    let sibling = fileClient(root / "tree", "Café-2", group)
    sibling.prepareStorage(sibling.metainfo.info)
    doAssert group.roots.len == 2
    for other in [DownloadDestinations(nil), newDownloadDestinations()]:
      let independent = fileClient(root / "tree", "Café", other)
      independent.prepareStorage(independent.metainfo.info)
      independent.releaseTransfers()
    sibling.releaseTransfers()
    owner.releaseTransfers()
    doAssert group.roots.len == 0
    echo "PASS: only overlapping path components in the same registry conflict"

  block relocationReservation:
    let group = newDownloadDestinations()
    let path = root / "moving"
    let previous = group.reserveDestination(path)
    let waiting = fileClient(path, "child", group)
    waiting.expectStorageFailure()
    doAssert waiting.storageMgr == nil and group.roots.len == 1
    previous.releaseDestination()
    let current = group.reserveDestination(path)
    previous.releaseDestination()
    doAssert group.roots.len == 1
    fileClient(path, "child", group).expectStorageFailure()
    current.releaseDestination()
    let active = fileClient(path, "child", group)
    active.prepareStorage(active.metainfo.info)
    doAssert group.roots.len == 1
    active.releaseTransfers()
    doAssert group.roots.len == 0
    echo "PASS: a stale relocation handle cannot release a new folder owner"

  block failedOpen:
    let group = newDownloadDestinations()
    writeFile(root / "blocked", "keep")
    let tc = fileClient(root, "blocked", group)
    tc.expectStorageFailure()
    doAssert tc.storageMgr != nil and group.roots.len == 0
    doAssert readFile(root / "blocked") == "keep"
    removeFile(root / "blocked")
    let retry = fileClient(root, "blocked", group)
    retry.prepareStorage(retry.metainfo.info)
    retry.storageMgr.openFiles()
    retry.releaseTransfers()
    doAssert group.roots.len == 0
    echo "PASS: failed storage initialization releases only its own reservation"
finally:
  removeDir(root)
