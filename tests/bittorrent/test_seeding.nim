## Exercise peer wire queues and the picker without starting transports.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
from std/options import get
import std/tempfiles
import cps/bittorrent/sha1

proc fixture(cfg = ClientConfig(), private = false, urls: seq[string] = @[]): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 16, pieceLength: 4, isPrivate: private,
    pieces: repeat('x', 80), files: @[FileEntry(path: "a", length: 8),
                                     FileEntry(path: "b", length: 8)])
  var meta = TorrentMetainfo(info: info)
  if urls.len > 0:
    meta.announce = urls[0]
    meta.announceList = @[urls]
  result = newTorrentClient(meta, cfg)
  result.state = csDownloading

proc deliver(tc: TorrentClient, peer: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = peer.cachedAddr
  evt.connGeneration = peer.connGeneration
  runCps(lock(tc.mtx))
  try:
    let task = tc.handlePeerEvent(evt)
    runCps(task)
    task.read()
  finally:
    unlock(tc.mtx)

proc connect(tc: TorrentClient, port: uint16, fast = false): PeerConn =
  result = newPeerConn("127.0.0.1", port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  result.state = psActive
  result.peerSupportsExtensions = true
  result.peerSupportsFastExt = fast
  tc.setPeer(result.cachedAddr, result)
  tc.deliver(result, PeerEvent(kind: pekConnected))

proc pop(peer: PeerConn): PeerMessage =
  doAssert peer.commands.len > 0
  peer.commands.tryRecv().get()

proc seed(tc: TorrentClient) =
  for i in 0 ..< tc.pieceMgr.totalPieces: tc.pieceMgr.restoreVerifiedPiece(i)
  tc.state = csSeeding

block observations:
  let tc = fixture()
  let p = tc.connect(6301)
  let q = tc.connect(6302)
  doAssert tc.seedStats.sampled and tc.seedStats.connected == 2
  doAssert tc.seedStats.knownPeers == 0 and tc.seedStats.usefulPeers == 0
  p.remotePeerId[0] = 1
  q.remotePeerId = p.remotePeerId
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(q, PeerEvent(kind: pekBitfield, bitfield: @[0xf0'u8]))
  doAssert tc.seedStats.knownPeers == 2 and tc.seedStats.observedCopies == 1
  doAssert tc.seedStats.usefulPeers == 2 and tc.seedStats.readyPeers == 0
  q.remotePeerId[0] = 2
  doAssert tc.seedStats.observedCopies == 2
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.readyPeers == 1
  tc.deliver(q, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
    extPayload: encodeLtDonthave(1)))
  doAssert tc.seedStats.observedCopies == 1
  tc.deliver(q, PeerEvent(kind: pekHaveNone))
  doAssert tc.seedStats.usefulPeers == 1 and tc.seedStats.knownPeers == 2
  p.remotePeerId = tc.peerId
  doAssert tc.seedStats.observedCopies == 0
  p.remotePeerId = default(array[20, byte])
  doAssert tc.seedStats.observedCopies == 0
  p.remotePeerId[0] = 3
  tc.deliver(p, PeerEvent(kind: pekDisconnected))
  doAssert tc.seedStats.observedCopies == 0 and tc.seedStats.readyPeers == 0
  tc.state = csStopping
  doAssert not tc.seedStats.sampled
  echo "PASS: live copies exclude our client, duplicate IDs, unknown IDs, withdrawals and departures"

block usefulSelection:
  let tc = fixture()
  tc.replaceFileSelection(@["skip", "normal"])
  let p = tc.connect(6303, true)
  tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: @[0xc0'u8]))
  doAssert tc.seedStats.knownPeers == 1 and tc.seedStats.usefulPeers == 0
  tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: 2))
  doAssert tc.seedStats.usefulPeers == 1 and tc.seedStats.readyPeers == 0
  doAssert tc.setDownloadStandby(true) and tc.inDownloadStandby
  tc.deliver(p, PeerEvent(kind: pekAllowedFast, haveIndex: 0))
  doAssert tc.seedStats.readyPeers == 0
  tc.deliver(p, PeerEvent(kind: pekAllowedFast, haveIndex: 2))
  doAssert p.pendingRequests == 0 and tc.seedStats.readyPeers == 1
  doAssert tc.setDownloadStandby(false) and not tc.inDownloadStandby
  doAssert p.pendingRequests == 1 and tc.seedStats.readyPeers == 1
  tc.deliver(p, PeerEvent(kind: pekRejectRequest, reqIndex: 2, reqLength: 4))
  doAssert p.pendingRequests == 0 and tc.seedStats.readyPeers == 0
  echo "PASS: useful and ready sources respect file selection, choking, allowed-fast and retries"

block standbyMetadata:
  let root = createTempDir("cps-standby-", "")
  defer: removeDir(root)
  for private in [false, true]:
    let raw = "d6:lengthi16e4:name4:demo12:piece lengthi4e6:pieces80:" &
      repeat('x', 80) & (if private: "7:privatei1ee" else: "e")
    let tc = newMagnetClient(sha1(raw), @[], config = ClientConfig(
      downloadDir: root / $private, maxPeers: 4, enableDht: true, enablePex: true,
      enableTrackerExchange: true, enableHolepunch: true, enableWebSeed: true))
    tc.metainfo.urlList = @["https://mirror.invalid/example"]
    doAssert tc.setDownloadStandby(true) and not tc.seedStats.sampled
    tc.state = csDownloading
    let tracker = tc.connect(6317, true)
    let public = tc.connect(6318, true)
    tracker.source = srcTracker
    public.source = srcDht
    for p in [tracker, public]:
      p.remotePeerId[0] = byte(p.port mod 256)
      tc.deliver(p, PeerEvent(kind: pekHaveAll))
      tc.deliver(p, PeerEvent(kind: pekUnchoke))
      doAssert p.pendingHaveAll and p.pendingRequests == 0
    doAssert not tc.seedStats.sampled
    let ready = tc.receiveMetainfo(raw, epochTime())
    runCps(ready)
    ready.read()
    doAssert tc.isPrivate == private and tc.metadataExchange == nil
    let expected = if private: 1 else: 2
    doAssert tc.inDownloadStandby and tc.seedStats.connected == expected
    doAssert tc.seedStats.observedCopies == expected and tc.seedStats.readyPeers == expected
    doAssert tracker.amInterested and not tracker.pendingHaveAll
    doAssert tracker.pendingRequests + public.pendingRequests == 0
    doAssert tc.reserveWebPiece() == -1 and tc.seedStats.usableWebSeed == (not private)
    if private:
      doAssert public.cachedAddr notin tc.peers
      doAssert not (tc.config.enableDht or tc.config.enablePex or
        tc.config.enableTrackerExchange or tc.config.enableHolepunch)
      for ext in [UtPexName, ExtLtTrackers, UtHolepunchName]:
        doAssert tracker.extensions.localId(ext) == 0
      tc.deliver(public, PeerEvent(kind: pekHaveAll))
      tc.deliver(public, PeerEvent(kind: pekUnchoke))
      doAssert tc.seedStats.readyPeers == 1 and tc.seedStats.observedCopies == 1
    else:
      tc.webSeeds[0].recordFailure("busy")
      doAssert not tc.seedStats.usableWebSeed
      tc.webSeeds[0].recordSuccess()
      tc.config.disableUrlSeeds = true
      doAssert not tc.seedStats.usableWebSeed
      let http = newWebSeed("https://mirror.invalid/http", wskHttpSeed)
      tc.webSeeds.add(http)
      doAssert tc.seedStats.usableWebSeed
      http.recordFailure("busy", 3600)
      doAssert not tc.seedStats.usableWebSeed
      tc.config.disableUrlSeeds = false
    tc.webSeedWake = newAsyncEvent()
    doAssert tc.setDownloadStandby(false)
    doAssert tc.webSeedWake.isSet()
    doAssert tracker.pendingRequests + public.pendingRequests > 0
    if private: doAssert public.pendingRequests == 0
    tc.stop()
    doAssert not tc.setDownloadStandby(true) and not tc.seedStats.sampled
    tc.releaseTransfers()
  echo "PASS: standby installs authenticated magnet metadata, purges private discovery and resumes eligible peers"

block standbyRetry:
  let tc = fixture()
  let p = tc.connect(6319, true)
  tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: 4))
  doAssert not p.availabilityKnown and tc.seedStats.knownPeers == 0
  tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: 1))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert p.pendingRequests == 1
  tc.deliver(p, PeerEvent(kind: pekRejectRequest, reqIndex: 1, reqLength: 4))
  let retry = p.requestRetryAt
  doAssert retry > 0 and p.pendingRequests == 0
  for i in 0 ..< 20: tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert p.requestRetryAt == retry and p.pendingRequests == 0
  doAssert tc.setDownloadStandby(true)
  tc.refreshRequests(retry - 0.1)
  doAssert tc.seedStats.readyPeers == 0 and tc.seedStats.usefulPeers == 1
  tc.refreshRequests(retry + 0.1)
  doAssert tc.seedStats.readyPeers == 1 and p.pendingRequests == 0
  tc.deliver(p, PeerEvent(kind: pekChoke))
  doAssert tc.seedStats.readyPeers == 0
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.readyPeers == 1 and p.pendingRequests == 0
  doAssert tc.setDownloadStandby(false) and p.pendingRequests == 1
  tc.refreshRequests(p.requestProgressAt + StaleRequestTimeoutSec + 1)
  doAssert p.pendingRequests == 0 and p.requestRetryAt > 0
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert p.pendingRequests == 0 and tc.setDownloadStandby(true)
  tc.deliver(p, PeerEvent(kind: pekDisconnected))
  tc.refreshRequests(p.requestRetryAt + 1)
  doAssert tc.seedStats.usefulPeers == 0 and tc.seedStats.readyPeers == 0
  doAssert tc.setDownloadStandby(false) and tc.pieceRequests(1).requestCount == 0
  echo "PASS: duplicate unchokes respect reject and timeout backoff while standby observes renewed grants"

block staggeredSilence:
  let tc = fixture(ClientConfig(maxPeers: 3))
  let p = tc.connect(6410)
  let q = tc.connect(6411)
  tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: @[0xc0'u8]))
  tc.deliver(q, PeerEvent(kind: pekBitfield, bitfield: @[0x30'u8]))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  let base = epochTime()
  var deadline: MonoTime
  var parkedAt = 0
  for seconds in 0 .. 225:
    let now = base + seconds.float
    let before = [p.pendingRequests, q.pendingRequests]
    if seconds == 15: tc.deliver(q, PeerEvent(kind: pekUnchoke))
    tc.refreshRequests(now)
    for i, peer in [p, q]:
      if before[i] == 0 and peer.pendingRequests > 0:
        # queueBlock normally captures the current wall time on refill.
        peer.requestProgressAt = peer.requestClock(now)
    let stats = tc.seedStats(now)
    doAssert stats.readyPeers > 0 and not tc.setDownloadStandby(true, 0)
    if seconds < 180: continue
    doAssert stats.retryPeers == stats.readyPeers
    let owners = tc.pieceMgr.raceTracker.raced.len
    if tc.tryYieldStalledDownload(0):
      parkedAt = seconds
      doAssert owners == 0 and p.pendingRequests == 0 and q.pendingRequests == 0
      break
    if seconds == 180: deadline = tc.stallUntil
    doAssert deadline.ticks > 0 and tc.stallUntil == deadline
    doAssert owners > 0 and tc.pieceMgr.raceTracker.raced.len == owners
    doAssert tc.requestTarget(p) == 0 and tc.requestTarget(q) == 0
  doAssert parkedAt in 181 .. 225 and tc.inDownloadStandby
  tc.refreshRequests(base + 240)
  for round in 0 ..< 20: tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.readyPeers == 0 and tc.seedStats.retryPeers == 2
  doAssert not tc.tryYieldStalledDownload(1) and tc.tryYieldStalledDownload(0)
  let newcomer = tc.connect(6412)
  tc.deliver(newcomer, PeerEvent(kind: pekHaveAll))
  tc.deliver(newcomer, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.readyPeers == 1 and tc.seedStats.retryPeers == 2
  doAssert newcomer.pendingRequests == 0 and tc.setDownloadStandby(false)
  doAssert tc.stallUntil.ticks == 0 and tc.pieceMgr.raceTracker.raced.len > 0
  echo "PASS: staggered silent grants release a slot at +", parkedAt - 180,
    " s without cancelling a live block, and only a fresh source signals readiness"

block quietRetry:
  let tc = fixture(ClientConfig(maxPeers: 2))
  let p = tc.connect(6418)
  tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: 0))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  let base = epochTime()
  for turn in 0 .. 2:
    let now = base + turn.float * 40
    p.requestProgressAt = p.requestClock(now)
    tc.refreshRequests(now + 31)
    doAssert p.pendingRequests == 0 and p.requestRetryAt > 0
    # A single silent grant can enter normal standby during its cooldown.
    if turn == 2: doAssert tc.setDownloadStandby(true, 0)
    tc.refreshRequests(p.requestRetryAt + 1)
  doAssert tc.seedStats.retryPeers == 1 and tc.seedStats.readyPeers == 0
  let q = tc.connect(6419)
  tc.deliver(q, PeerEvent(kind: pekHave, haveIndex: 0))
  tc.deliver(q, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.retryPeers == 1 and tc.seedStats.readyPeers == 1
  doAssert tc.setDownloadStandby(false)
  doAssert p.pendingRequests == 0 and q.pendingRequests == 1
  echo "PASS: a new source gets the only request before the older silent grant"

proc silentFixture(): tuple[tc: TorrentClient, p: PeerConn] =
  let info = TorrentInfo(name: "silent", totalLength: 2 * BlockSize,
    pieceLength: 2 * BlockSize, pieces: repeat('x', 20),
    files: @[FileEntry(path: "silent", length: 2 * BlockSize)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = csDownloading
  let p = tc.connect(6413)
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  let start = epochTime()
  for turn in 1 .. 2:
    p.requestProgressAt = p.requestClock(start + float(turn - 1) * 40)
    tc.refreshRequests(start + float(turn - 1) * 40 + 31)
    doAssert p.pendingRequests == 0 and p.requestRetryAt > 0
    tc.refreshRequests(p.requestRetryAt + 1)
    doAssert p.pendingRequests == 2
    if turn == 1:
      doAssert tc.seedStats.retryPeers == 0 and not tc.tryYieldStalledDownload(0)
      doAssert tc.stallUntil.ticks == 0
  doAssert tc.seedStats.retryPeers == 1
  (tc, p)

block protectWork:
  let (tc, p) = silentFixture()
  doAssert not tc.tryYieldStalledDownload(-1) and not tc.tryYieldStalledDownload(1)
  tc.webSeedPiece = 1
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks == 0
  tc.webSeedPiece = 0
  tc.disk = newDiskQueue(0, 0)
  tc.disk.pendingPressure[false] = true
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks == 0
  tc.disk = nil
  let limiter = tc.bandwidthLimiter
  tc.bandwidthLimiter = newBandwidthLimiter(downloadBps = 1024)
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks == 0
  tc.bandwidthLimiter = limiter
  p.inboxBlocks = 1
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks == 0
  p.inboxBlocks = 0
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks > 0
  tc.deliver(p, PeerEvent(kind: pekBlock, blockData: newString(BlockSize)))
  doAssert tc.payloadBytesReceived == BlockSize and tc.stallUntil.ticks == 0
  doAssert tc.seedStats.retryPeers == 0 and tc.requestTarget(p) > 0
  doAssert not tc.tryYieldStalledDownload(0) and p.pendingRequests == 1
  echo "PASS: one slow pipeline, local limits, disk work, HTTP reads, inbox blocks and payload recovery prevent a yield"

block boundedDrain:
  let (tc, p) = silentFixture()
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks > 0
  tc.stallUntil = getMonoTime() - initDuration(seconds = 1)
  tc.refreshRequests(epochTime())
  doAssert tc.stallUntil.ticks == 0 and tc.requestTarget(p) > 0
  doAssert not tc.tryYieldStalledDownload(0) and tc.stallUntil.ticks == 0
  doAssert p.pendingRequests == 2 and tc.seedStats.retryPeers == 0
  let (other, source) = silentFixture()
  doAssert not other.tryYieldStalledDownload(0) and other.stallUntil.ticks > 0
  other.deliver(source, PeerEvent(kind: pekUnchoke))
  doAssert other.stallUntil.ticks > 0 and source.pendingRequests == 2
  other.deliver(source, PeerEvent(kind: pekChoke))
  other.deliver(source, PeerEvent(kind: pekUnchoke))
  doAssert other.stallUntil.ticks == 0 and source.pendingRequests == 2
  doAssert other.seedStats.retryPeers == 0
  echo "PASS: expiry and genuine new grants abort a pending yield while duplicate grants leave it intact"

block reconnectInventory:
  let tc = fixture()
  let old = tc.connect(6320)
  old.connGeneration = 1
  old.remotePeerId[0] = 4
  tc.deliver(old, PeerEvent(kind: pekHaveAll))
  tc.deliver(old, PeerEvent(kind: pekDisconnected))
  let p = newPeerConn("127.0.0.1", old.port, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  p.state = psActive
  p.connGeneration = 2
  p.remotePeerId = old.remotePeerId
  tc.setPeer(p.cachedAddr, p)
  tc.utpReconnectState[p.cachedAddr] = UtpReconnectSnapshot(remotePeerId: old.remotePeerId,
    peerBitfield: @[0xf0'u8])
  tc.deliver(p, PeerEvent(kind: pekConnected))
  doAssert p.pieceInventory.have == 4 and tc.seedStats.observedCopies == 0
  tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: 1))
  doAssert tc.seedStats.observedCopies == 0
  for kind in [pekHaveAll, pekUnchoke, pekInterested, pekDisconnected]:
    tc.deliver(old, PeerEvent(kind: kind))
  doAssert tc.seedStats.connected == 1 and tc.seedStats.observedCopies == 0
  doAssert tc.seedStats.interested == 0 and tc.seedStats.readyPeers == 0
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(p, PeerEvent(kind: pekInterested))
  doAssert tc.seedStats.observedCopies == 1 and tc.seedStats.interested == 1
  p.commands.close()
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  doAssert tc.seedStats.observedCopies == 0 and tc.seedStats.interested == 0
  doAssert tc.seedStats.readyPeers == 0 and tc.setDownloadStandby(true)
  tc.deliver(p, PeerEvent(kind: pekDisconnected))
  doAssert tc.seedStats.connected == 0
  echo "PASS: replacement sockets discard stale events and require fresh evidence before counting a full copy"

block standbyChurn:
  # Reuse one endpoint across many generations. Each recovery must admit
  # exactly one owner even if the previous socket is still draining events.
  let tc = fixture()
  var old: PeerConn
  for i in 0 ..< 128:
    let pi = (i div 2 mod 4).uint32
    let p = tc.connect(6322, true)
    p.connGeneration = uint32(i + 1)
    doAssert tc.setDownloadStandby(true)
    tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: pi))
    tc.deliver(p, PeerEvent(kind: pekHave, haveIndex: pi))
    if i mod 2 == 0: tc.deliver(p, PeerEvent(kind: pekUnchoke))
    else: tc.deliver(p, PeerEvent(kind: pekAllowedFast, haveIndex: pi))
    tc.refreshRequests(epochTime())
    doAssert tc.seedStats.readyPeers == 1 and p.pendingRequests == 0
    doAssert tc.availability[pi] == 1 and tc.setDownloadStandby(false)
    if old != nil:
      tc.deliver(old, PeerEvent(kind: pekRejectRequest, reqIndex: pi, reqLength: 4))
      tc.deliver(old, PeerEvent(kind: pekDisconnected))
    doAssert not tc.setDownloadStandby(true)
    doAssert p.pendingRequests == 1 and tc.pieceRequests(pi.int).requestCount == 1
    case i div 8 mod 4
    of 0: tc.deliver(p, PeerEvent(kind: pekHaveNone))
    of 1: tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave,
      extPayload: encodeLtDonthave(pi.int)))
    of 2: tc.deliver(p, PeerEvent(kind: pekRejectRequest, reqIndex: pi, reqLength: 4))
    else: discard
    tc.deliver(p, PeerEvent(kind: pekDisconnected))
    doAssert tc.seedStats.connected == 0 and tc.seedStats.readyPeers == 0
    doAssert tc.pieceRequests(pi.int).requestCount == 0 and tc.availability[pi] == 0
    old = p
  echo "PASS: 128 standby cycles release every request and ignore late rejects and disconnects"

block scarceHints:
  let tc = fixture()
  tc.seed()
  let fast = tc.connect(6304, true)
  let ordinary = tc.connect(6305)
  for p in [fast, ordinary]:
    while p.commands.len > 0: discard p.pop()
  tc.deliver(fast, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
  tc.deliver(ordinary, PeerEvent(kind: pekBitfield, bitfield: @[0x40'u8]))
  tc.deliver(ordinary, PeerEvent(kind: pekInterested))
  tc.deliver(fast, PeerEvent(kind: pekInterested))
  let msg = fast.pop()
  doAssert msg.id == msgSuggestPiece and msg.fastPieceIndex == 2
  doAssert ordinary.commands.len == 0 and fast.commands.len == 0
  doAssert fast.uploadHistory.suggestedAt > 0
  # 32.05 - 2.05 rounds just below 30. Use a fixed monotonic clock so
  # this catches boundary errors independent of the test host's uptime.
  let first = 2.05
  fast.uploadHistory.suggestedAt = first
  tc.suggestScarcePiece(fast, first + 29.999999)
  doAssert fast.commands.len == 0
  tc.suggestScarcePiece(fast, first + 30)
  doAssert fast.pop.fastPieceIndex == 3
  fast.amChoking = true
  tc.suggestScarcePiece(fast, first + 60)
  fast.amChoking = false
  fast.superSeedHidden = true
  tc.suggestScarcePiece(fast, first + 60)
  doAssert fast.commands.len == 0
  doAssert tc.seedStats.contribution == 0
  echo "PASS: scarce Fast suggestions honor the peer inventory, cooldown, grant and super-seed rules"

block suggestionCoverage:
  const count = 2 * SuggestionScan
  let info = TorrentInfo(name: "demo", totalLength: count * 4, pieceLength: 4,
    pieces: repeat('x', count * 20), files: @[FileEntry(path: "a", length: count * 4)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.seed()
  let peers = [tc.connect(6323, true), tc.connect(6324, true)]
  for i, p in peers:
    var bf = newBitfield(count)
    for pi in 0 ..< SuggestionScan: setPiece(bf, i * SuggestionScan + pi)
    tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: bf))
    while p.commands.len > 0: discard p.pop()
    p.peerInterested = true
    tc.suggestScarcePiece(p, 100)
    doAssert p.commands.len == 0
  # A single shared cursor would repeat those fruitless scans forever.
  for i, p in peers:
    tc.suggestScarcePiece(p, 130)
    let msg = p.pop()
    doAssert msg.id == msgSuggestPiece and msg.fastPieceIndex.int == (1 - i) * SuggestionScan
  tc.suggestionBudget = 1
  tc.suggestionWindow = 160
  for p in peers: tc.suggestScarcePiece(p, 160)
  doAssert tc.suggestionBudget == 0 and peers[1].uploadHistory.suggestedAt == 130
  tc.suggestionWindow = 6.01
  peers[1].uploadHistory.suggestedAt = 0
  tc.suggestScarcePiece(peers[1], tc.suggestionWindow + 9.999999)
  doAssert tc.suggestionBudget == 0 and peers[1].uploadHistory.suggestedAt == 0
  tc.suggestScarcePiece(peers[1], tc.suggestionWindow + 10)
  doAssert tc.suggestionBudget == MaxUploadSlots - 1
  echo "PASS: bounded Fast searches rotate independently and stay within the shared scan budget"

block scarceRanks:
  for policy in [uspReciprocal, uspFastest, uspRoundRobin]:
    let tc = fixture(ClientConfig(uploadSlots: 1, uploadPolicy: policy))
    tc.seed()
    let common = tc.connect(6306)
    let rare = tc.connect(6307)
    for p in [common, rare]:
      tc.deliver(p, PeerEvent(kind: pekHaveNone))
      tc.deliver(p, PeerEvent(kind: pekInterested))
    for port in [6308'u16, 6309'u16]:
      tc.deliver(tc.connect(port), PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
    doAssert tc.seedStats.interested == 2 and tc.seedStats.waiting == 1
    doAssert tc.seedStats.slotLimit == 1 and tc.seedStats.granted == 1
    # Both peers have successfully received data. Compete for the next
    # regular slot with two pending reads, one not advertised elsewhere.
    rare.peerSupportsFastExt = true
    rare.outboundAllowedFast.add(3)
    tc.disk = newDiskQueue(0, 0)
    tc.disk.uploads.addLast(DiskUpload(peer: common, index: 0, length: 4, requestedAt: 98))
    tc.disk.uploads.addLast(DiskUpload(peer: rare, index: 3, length: 4))
    common.bytesUploaded = 1040
    rare.bytesUploaded = 1000
    let stats = tc.seedStats
    doAssert stats.pending == 2 and stats.diskReads == 2 and not stats.diskPressure
    doAssert stats.contribution == 0
    tc.disk.reading = newCpsFuture[DiskRead]()
    doAssert tc.seedStats(100).diskPressure
    tc.disk.reading.complete(DiskRead(data: "data"))
    tc.disk.reading = nil
    tc.refreshUnchokes(100)
    doAssert (not rare.amChoking) == (policy == uspReciprocal)
    doAssert tc.unchokedPeerCount == 1
    common.bytesUploaded += 2000
    rare.bytesUploaded += 1000
    tc.refreshUnchokes(110)
    if policy != uspRoundRobin: doAssert not common.amChoking
  echo "PASS: scarce requests win near ties without overriding explicit policies or much faster receivers"

block adaptiveScarcity:
  let tc = fixture()
  tc.seed()
  var recipients: seq[PeerConn]
  for i in 0 .. 4:
    let p = tc.connect(uint16(6310 + i))
    recipients.add(p)
    tc.deliver(p, PeerEvent(kind: pekHaveNone))
    tc.deliver(p, PeerEvent(kind: pekInterested))
    if i < 4:
      p.bytesUploaded = 1040 - i * 10
      discard p.sendPieceBlock((if i == 3: 3'u32 else: 0'u32), 0, "data")
  for port in [6315'u16, 6316'u16]:
    tc.deliver(tc.connect(port), PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
  let rare = recipients[3]
  doAssert tc.seedStats.pending == 4 and tc.servingScarce(rare, false)
  tc.refreshUnchokes(100)
  doAssert tc.unchokedPeerCount == 4 and rare.lastUploadGrant == tc.uploadRound
  doAssert tc.optimisticPeerKey != rare.cachedAddr and tc.optimisticPeerKey.len > 0
  doAssert rare.cancelUpload(3, 0, 4)
  doAssert not tc.servingScarce(rare, false) and tc.seedStats.pending == 3
  doAssert tc.seedStats.contribution == 0
  echo "PASS: adaptive grants preserve a separate optimistic slot and drop cancelled demand"

block cancelledRead:
  let tc = fixture()
  tc.seed()
  let p = tc.connect(6321)
  tc.disk = newDiskQueue(0, 0)
  tc.disk.uploads.addLast(DiskUpload(peer: p, index: 3, length: 4, requestedAt: 98))
  tc.disk.reading = newCpsFuture[DiskRead]()
  doAssert tc.seedStats(100).diskPressure and tc.seedStats.pending == 1
  tc.deliver(p, PeerEvent(kind: pekCancel, reqIndex: 3, reqLength: 4))
  let cancelled = tc.seedStats(100)
  doAssert tc.disk.uploads.len == 1 and tc.disk.uploads.peekFirst().cancelled
  doAssert cancelled.diskReads == 0 and not cancelled.diskPressure and cancelled.pending == 0
  doAssert not tc.servingScarce(p, false)
  tc.disk.uploads.addLast(DiskUpload(peer: p, index: 2, length: 4, requestedAt: 100))
  doAssert tc.seedStats(100).diskReads == 1 and tc.seedStats.pending == 1
  doAssert tc.servingScarce(p, false) and tc.pendingReadPiece(p) == 2
  tc.deliver(p, PeerEvent(kind: pekDisconnected))
  doAssert tc.seedStats.diskReads == 0 and tc.seedStats.pending == 0
  tc.disk.reading.complete(DiskRead(data: "data"))
  tc.disk.reading = nil
  echo "PASS: cancelled disk reads and disconnected receivers clear live demand before I/O completion"

block seedDialOrder:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8))
  # No external address is known, so BEP 40 ties fall back to insertion order.
  let flags = uint8(pexSeedOnly) or uint8(pexUtp)
  doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcPex, flags)
  doAssert tc.queuePeerIfNeeded("203.0.113.2", 6881, srcPex, flags)
  doAssert tc.queuePeerIfNeeded("203.0.113.3", 6881, srcDht)
  doAssert tc.queuePeerIfNeeded("203.0.113.4", 6881, srcPex, uint8(pexUtp))
  doAssert tc.nextDial() == 0 and tc.pendingPeers[0].ip == "203.0.113.1"
  tc.seed()
  doAssert tc.wantsSeedContacts(srPrimary) and tc.nextDial() == 0
  for i in 1 .. SeedPexTarget:
    let contact = tc.connect(uint16(6100 + i))
    contact.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions))
    doAssert contact.usablePex
    if i < SeedPexTarget: doAssert tc.nextDial() == 0
  doAssert not tc.wantsSeedContacts(srPrimary)
  doAssert tc.queuePeerIfNeeded("203.0.113.5", 6881, srcManual)
  doAssert tc.nextPeer(tc.nextDial()).source == srcManual
  doAssert tc.nextPeer(tc.nextDial()).ip == "203.0.113.4"
  doAssert tc.nextPeer(tc.nextDial()).ip == "203.0.113.3"
  doAssert tc.nextPeer(tc.nextDial()).ip == "203.0.113.1"
  doAssert tc.nextPeer(tc.nextDial()).ip == "203.0.113.2"
  doAssert tc.nextDial() == -1 and tc.pendingPeerKeys.len == 0
  echo "PASS: seeding favors potential downloaders while preserving discovery and manual peers"

block seedEvidence:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8), urls = @["https://tracker.invalid"])
  tc.seed()
  doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcDht)
  doAssert tc.queuePeerIfNeeded("203.0.113.2", 6881, srcTracker)
  doAssert tc.queuePeerIfNeeded("203.0.113.3", 6881, srcPex)
  doAssert not tc.queuePeerIfNeeded("203.0.113.2", 6881, srcPex, flagsPresent = true)
  let promoted = tc.nextPeer(tc.nextDial())
  doAssert promoted.source == srcTracker and promoted.downloaderHint
  doAssert tc.nextPeer(tc.nextDial()).source == srcDht # absent flags are unknown
  let p = tc.connect(6033)
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  doAssert p.markedSeedAt > 0
  tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: ExtLtDontHave, extPayload: encodeLtDonthave(2)))
  doAssert p.markedSeedAt == 0 and not tc.peerIsSeed(p)
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: @[0x80'u8]))
  doAssert p.markedSeedAt == 0
  tc.updateUploadOnly(p, true)
  tc.deliver(p, PeerEvent(kind: pekHaveNone))
  doAssert p.markedSeedAt > 0
  tc.updateUploadOnly(p, false)
  doAssert p.markedSeedAt == 0
  tc.rememberRetiredSeed(p, 1000)
  doAssert tc.deferKnownSeed(p.cachedAddr, 1059, freshHint = true)
  doAssert tc.deferKnownSeed(p.cachedAddr, 1100)
  doAssert not tc.deferKnownSeed(p.cachedAddr, 1100, freshHint = true)
  echo "PASS: an explicit incomplete report promotes an existing contact and withdrawals clear stale marks"

proc seedDialDelay(tc: TorrentClient, candidate: PendingPeer, now: MonoTime): int =
  tc.seedDialPlan(candidate, now).waitMs

block seedBudget:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 50))
  tc.seed()
  let now = getMonoTime()
  let hint = PendingPeer(source: srcPex, downloaderHint: true)
  let ordinary = PendingPeer(source: srcTracker)
  let manual = PendingPeer(source: srcManual)
  doAssert tc.seedDialDelay(ordinary, now) == 0
  tc.connectedPeerCount = 15
  for i in 0 ..< SeedBurst[sdkExplore]:
    doAssert tc.seedDialDelay(ordinary, now) == 0
    tc.recordSeedDial(ordinary, now)
  doAssert tc.seedDialDelay(ordinary, now) == 1250
  for i in 0 ..< SeedBurst[sdkReferral]:
    doAssert tc.seedDialDelay(hint, now) == 0
    tc.recordSeedDial(hint, now)
  doAssert tc.seedDialDelay(hint, now) == 400
  doAssert tc.seedDialDelay(hint, now + initDuration(milliseconds = 400)) == 0
  tc.halfOpenCount = SeedHalfOpen
  doAssert tc.seedDialDelay(ordinary, now + initDuration(seconds = 6)) > 0
  doAssert tc.seedDialDelay(hint, now + initDuration(seconds = 6)) == 0
  tc.halfOpenCount += 2
  doAssert tc.seedDialDelay(hint, now + initDuration(seconds = 6)) > 0
  doAssert tc.seedDialDelay(manual, now) == 0
  tc.state = csDownloading
  doAssert tc.seedDialDelay(ordinary, now) == 0
  echo "PASS: slow speculative seed dials separately from referrals, manual peers and downloads"

block quietSeedExploration:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 20))
  tc.seed()
  let probe = PendingPeer(source: srcDht, swarm: srPrimary)
  let contact = tc.connect(6161)
  let other = tc.connect(6162)
  for p in [contact, other]:
    p.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions))
  doAssert tc.hasSeedContacts(srPrimary, SeedPexTarget)
  var now = getMonoTime()
  for i in 0 ..< 4 * SeedBurst[sdkExplore]:
    let wait = tc.seedDialDelay(probe, now)
    if i < SeedBurst[sdkExplore]: doAssert wait == 0
    elif i < 2 * SeedBurst[sdkExplore]: doAssert wait == 1250
    else: doAssert wait == 2500
    now = now + initDuration(milliseconds = wait)
    doAssert tc.seedDialDelay(probe, now) == 0
    tc.recordSeedDial(probe, now)
  doAssert tc.seedDialDelay(probe, now) == 5000
  doAssert tc.seedDialDelay(probe, now + initDuration(milliseconds = 4999)) == 1
  doAssert tc.seedDialDelay(probe, now + initDuration(seconds = 5)) == 0
  doAssert tc.seedDialDelay(PendingPeer(source: srcPex, roster: prBacklog), now) == 5000
  var reserved = probe
  reserved.key = "203.0.113.12:6881"
  tc.rendezvousSlots.add((reserved.key, "203.0.113.12", default(RelayRef), epochTime(), false))
  let plan = tc.seedDialPlan(reserved, now)
  doAssert plan.waitMs == 0 and not plan.probe
  tc.releaseRendezvous(reserved.key)
  doAssert tc.seedDialPlan(reserved, now).probe
  # Neither a fresh referral nor an independent route waits behind blind dials.
  for p in [PendingPeer(source: srcPex, recentReferral: true),
            PendingPeer(source: srcPex, downloaderHint: true),
            PendingPeer(source: srcPex, roster: prSample),
            PendingPeer(source: srcDht, swarm: srAlternate),
            PendingPeer(source: srcManual), PendingPeer(source: srcLsd),
            PendingPeer(source: srcDht, tcpOnly: true), PendingPeer(source: srcMagnet)]:
    doAssert tc.seedDialDelay(p, now) == 0
  doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcTracker)
  doAssert tc.queuePeerIfNeeded("203.0.113.2", 6881, srcPex, flagsPresent = true)
  doAssert tc.nextPeer(tc.preferredSeedDial(now)).downloaderHint
  other.slotDraining = true
  doAssert tc.seedDialDelay(probe, now) == 0
  other.slotDraining = false
  tc.state = csDownloading
  doAssert tc.seedDialDelay(probe, now) == 0
  tc.state = csSeeding
  let credits = tc.nextSeedDial
  let wake = newCpsVoidFuture()
  tc.dialWake = wake
  tc.deliver(contact, PeerEvent(kind: pekInterested))
  doAssert wake.finished and tc.seedDialDelay(probe, now) == 0 and tc.nextSeedDial == credits
  tc.recordSeedDial(probe, now)
  tc.deliver(contact, PeerEvent(kind: pekInterested))
  doAssert tc.seedExploration[srPrimary].probes == 1
  tc.recordSeedDial(probe, now + initDuration(minutes = 1))
  doAssert tc.seedExploration[srPrimary].probes == 1
  for isolated in [fixture(ClientConfig(enablePex: true), private = true),
                   fixture(ClientConfig(enablePex: false))]:
    isolated.seed()
    doAssert not isolated.seedDialPlan(probe, now).probe
    isolated.recordSeedDial(probe, now)
    doAssert isolated.seedExploration[srPrimary].probes == 0
  echo "PASS: quiet seeds pace only blind probes while healthy PEX and live referrals keep discovery open"

block renewedReferral:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8))
  tc.seed()
  for i in 1 .. 45:
    doAssert tc.queuePeerIfNeeded("203.0.113." & $i, 6881, srcTracker)
  let wake = newCpsVoidFuture()
  tc.dialWake = wake
  # A single unclassified update accelerates a pending contact without
  # treating it as a new peer, changing its authorization or inventing flags.
  tc.processPexPeers(@[("203.0.113.40", 6881'u16)], @[], "")
  doAssert wake.finished and tc.pendingPeers.len == 45 and tc.pexPeersReceived == 0
  let pending = tc.nextPeer(tc.nextDial())
  doAssert pending.source == srcTracker and pending.ip == "203.0.113.40"
  doAssert pending.recentReferral and not pending.downloaderHint and pending.order == 40
  tc.processPexPeers(@[("203.0.113.30", 6881'u16)], @[uint8(pexSeedOnly)], "")
  tc.processPexPeers(@[("203.0.113.30", 6881'u16)], @[], "")
  tc.processPexPeers(@[("203.0.113.29", 6881'u16)], @[0'u8], "")
  tc.processPexPeers(@[("203.0.113.29", 6881'u16)], @[], "")
  let confirmed = tc.nextPeer(tc.nextDial())
  doAssert confirmed.ip == "203.0.113.29" and confirmed.downloaderHint
  for i in 0 ..< tc.pendingPeers.len:
    if tc.pendingPeers[i].ip == "203.0.113.30":
      doAssert tc.pendingPeers[i].seedOnlyHint and not tc.pendingPeers[i].recentReferral
  echo "PASS: small PEX deltas wake queued peers without overwriting an explicit seed flag"

block multipleRosters:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8))
  tc.seed()
  var roster: seq[CompactPeer]
  for i in 1 .. 45:
    roster.add(("203.0.113." & $i, 6881'u16))
  tc.processPexPeers(roster, @[], "")
  let now = getMonoTime()
  for i in 0 ..< SeedBurst[sdkExplore]:
    let p = tc.nextPeer(tc.preferredSeedDial(now))
    doAssert p.dialKind == sdkExplore
    tc.recordSeedDial(p, now)
  for i in 0 ..< roster.len: roster[i].ip = "198.51.100." & $(i+1)
  tc.processPexPeers(roster, @[], "")
  tc.processPexPeers(roster, @[], "")
  for expected in [1, 23, 45]:
    let p = tc.nextPeer(tc.preferredSeedDial(now))
    doAssert p.ip == "198.51.100." & $expected and p.roster == prSample
    doAssert not p.downloaderHint and tc.seedDialDelay(p, now) == 0
    tc.recordSeedDial(p, now)
  doAssert tc.seedDialDelay(tc.pendingPeers[tc.preferredSeedDial(now)], now) > 0
  tc.processPexPeers(@[("198.51.100.90", 6881'u16)], @[0'u8], "")
  let live = tc.nextPeer(tc.preferredSeedDial(now))
  doAssert live.downloaderHint and tc.seedDialDelay(live, now) == 0
  tc.recordSeedDial(live, now)
  let spareAt = now + initDuration(milliseconds = 1200)
  let borrowed = tc.nextPeer(tc.preferredSeedDial(spareAt))
  let plan = tc.seedDialPlan(borrowed, spareAt)
  doAssert borrowed.roster == prBacklog and plan.waitMs == 0 and plan.budget == sdkReferral
  tc.recordSeedDial(borrowed, spareAt, plan.budget)
  doAssert tc.spareReferralWait(spareAt) > 0
  for _ in 0 ..< 2:
    doAssert tc.seedDialDelay(live, spareAt) == 0
    tc.recordSeedDial(live, spareAt)
  doAssert tc.seedDialDelay(live, spareAt) > 0
  echo "PASS: large flagless rosters share bounded probes and leave credit for a live referral"

block depletedReferrals:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8))
  tc.seed()
  let now = getMonoTime()
  var bulk, roster: seq[CompactPeer]
  for i in 1 .. 20:
    bulk.add(("203.0.113." & $i, 6881'u16))
  tc.processPexPeers(bulk, newSeq[uint8](bulk.len), "")
  tc.processPexPeers(@[("198.51.100.55", 6881'u16)], @[0'u8], "")
  doAssert tc.nextPeer(tc.preferredSeedDial(now)).ip == "198.51.100.55"
  for _ in 0 ..< SeedBurst[sdkReferral]:
    tc.recordSeedDial(tc.nextPeer(tc.preferredSeedDial(now)), now)
  let nextReferral = tc.nextSeedDial[sdkReferral]
  for i in 1 .. 9: roster.add(("198.51.100." & $i, 6881'u16))
  tc.processPexPeers(roster, @[], "")
  tc.processPexPeers(@[("198.51.100.10", 6881'u16)], @[], "")
  tc.processPexPeers(@[("198.51.100.11", 6881'u16)], @[0'u8], "")
  for expected in [10, 11, 1, 5, 9]:
    let p = tc.nextPeer(tc.preferredSeedDial(now))
    doAssert p.ip == "198.51.100." & $expected
    let plan = tc.seedDialPlan(p, now)
    doAssert plan.waitMs == 0 and plan.budget == sdkExplore
    tc.recordSeedDial(p, now, plan.budget)
  doAssert tc.nextSeedDial[sdkReferral] == nextReferral
  doAssert tc.nextSeedDial[sdkExplore] == now + initDuration(milliseconds = 5 * SeedSpacingMs[sdkExplore])
  echo "PASS: small updates and roster samples can use available exploration credit"

block readyQueue:
  let tc = fixture(ClientConfig(enablePex: true, maxPeers: 8))
  tc.seed()
  let now = getMonoTime()
  doAssert tc.queuePeerIfNeeded("203.0.113.1", 6881, srcPex, uint8(pexSeedOnly))
  doAssert tc.queuePeerIfNeeded("203.0.113.2", 6881, srcPex, flagsPresent = true)
  doAssert tc.queuePeerIfNeeded("203.0.113.3", 6881, srcDht)
  for _ in 0 ..< SeedBurst[sdkSeed]: tc.recordSeedDial(tc.pendingPeers[0], now)
  doAssert tc.seedDialDelay(tc.pendingPeers[0], now) == 15000
  let referral = tc.preferredSeedDial(now)
  doAssert tc.pendingPeers[referral].downloaderHint
  for _ in 0 ..< SeedBurst[sdkReferral]: tc.recordSeedDial(tc.pendingPeers[referral], now)
  doAssert tc.pendingPeers[tc.preferredSeedDial(now)].source == srcDht
  doAssert tc.pendingPeers[tc.preferredSeedDial(now + initDuration(milliseconds = 400))].downloaderHint
  echo "PASS: blocked seeding budgets do not hold ready peers behind the heap head"

block optIn:
  let tc = fixture()
  tc.seed()
  let p = tc.connect(6010, true)
  doAssert p.pop.id == msgHaveAll and not p.superSeedHidden
  doAssert p.extensions.localId(ExtLtTrackers) == 0
  doAssert p.extensions.localId(ExtShareMode) == 0
  let incomplete = fixture(ClientConfig(superSeeding: true))
  incomplete.pieceMgr.restoreVerifiedPiece(0)
  let downloader = incomplete.connect(6011)
  doAssert downloader.pop.bitfield == @[0x80'u8] and not downloader.superSeedHidden
  echo "PASS: ordinary seed and incomplete download behavior is unchanged"

block distribute:
  let tc = fixture(ClientConfig(superSeeding: true))
  tc.seed()
  tc.storageMgr = StorageManager()
  let a = tc.connect(6020, true)
  let b = tc.connect(6021)
  doAssert a.pop.id == msgHaveNone and b.pop.bitfield == @[0'u8]
  let first = a.pop.pieceIndex
  let other = b.pop.pieceIndex
  doAssert first != other and a.outboundAllowedFast.len == 0
  doAssert a.pop.id == msgUnchoke and b.pop.id == msgUnchoke
  doAssert a.commands.len == 0 and b.commands.len == 0
  tc.deliver(a, PeerEvent(kind: pekRequest, reqIndex: other, reqBegin: 0, reqLength: 4))
  doAssert a.pop.id == msgRejectRequest
  let rejected = tc.peerUploadSnapshot(a)
  doAssert rejected.requested == 1 and rejected.declined == 1 and rejected.sent == 0
  doAssert rejected.pending.len == 0 and rejected.recent.len == 0
  tc.deliver(a, PeerEvent(kind: pekHave, haveIndex: first))
  tc.deliver(a, PeerEvent(kind: pekHave, haveIndex: first))
  doAssert a.commands.len == 0 and tc.availability[first] == 1
  tc.deliver(b, PeerEvent(kind: pekHave, haveIndex: first))
  let next = a.pop
  doAssert next.id == msgHave and next.pieceIndex notin [first, other]
  doAssert a.commands.len == 0 and b.commands.len == 0
  tc.deliver(b, PeerEvent(kind: pekDisconnected))
  doAssert other.int notin tc.seedClaims and tc.seedClaims.len == 1
  doAssert tc.seedClaims[next.pieceIndex.int] == a
  echo "PASS: BEP 16 authorizes one distinct piece until a second peer has it"

block lostRecipient:
  let tc = fixture(ClientConfig(superSeeding: true))
  tc.seed()
  let departed = tc.connect(6022)
  let missing = departed.superSeedOffer - 1
  tc.deliver(departed, PeerEvent(kind: pekDisconnected))
  doAssert missing notin tc.seedClaims and tc.availability[missing] == 0

  # With equal availability, a fresh piece still wins over a prior offer.
  tc.seedCursor = missing
  let holder = tc.connect(6023)
  let claimed = holder.superSeedOffer - 1
  doAssert claimed >= 0 and claimed != missing
  var inventory = newBitfield(4)
  for i in 0 ..< 4:
    if i != missing and i != claimed: setPiece(inventory, i)
  tc.deliver(holder, PeerEvent(kind: pekBitfield, bitfield: inventory))

  # The unclaimed alternatives have a copy each. An offer to a departed
  # peer is not evidence that the missing piece reached the swarm.
  let next = tc.connect(6024, true)
  doAssert next.pop.id == msgHaveNone
  let offer = next.pop
  doAssert offer.id == msgHave and offer.pieceIndex.int == missing
  doAssert tc.seedClaims[missing] == next and tc.seedClaims[claimed] == holder

  # Repeat with one known copy against two. Rarity also wins when every
  # eligible piece has at least one source.
  let other = tc.connect(6025)
  let reserved = other.superSeedOffer - 1
  doAssert reserved >= 0 and hasPiece(inventory, reserved)
  clearPiece(inventory, reserved)
  setPiece(inventory, missing)
  tc.deliver(other, PeerEvent(kind: pekBitfield, bitfield: inventory))
  tc.deliver(next, PeerEvent(kind: pekDisconnected))
  doAssert tc.availability[missing] == 1 and 2 in tc.availability
  doAssert tc.connect(6026).superSeedOffer == missing + 1
  echo "PASS: BEP 16 recovers an unrepresented piece after its recipient disconnects"

block crossedBitfield:
  let tc = fixture(ClientConfig(superSeeding: true))
  tc.seed()
  let p = tc.connect(6030)
  discard p.pop()
  let first = p.pop.pieceIndex
  discard p.pop()
  var initial = newBitfield(4)
  setPiece(initial, first.int)
  tc.deliver(p, PeerEvent(kind: pekBitfield, bitfield: initial))
  doAssert p.pop.pieceIndex != first and p.commands.len == 0
  echo "PASS: an initial bitfield crossing the first HAVE does not stall the seed"

block crossedHaveAll:
  let tc = fixture(ClientConfig(superSeeding: true))
  tc.seed()
  let full = tc.connect(6031, true)
  let offered = full.superSeedOffer
  for i in 0 ..< 3: discard tc.connect(uint16(6032 + i))
  let waiting = tc.connect(6035)
  doAssert offered > 0 and waiting.superSeedOffer == 0
  tc.deliver(full, PeerEvent(kind: pekHaveAll))
  doAssert full.superSeedOffer == 0 and waiting.superSeedOffer == offered
  doAssert tc.seedClaims[offered - 1] == waiting
  echo "PASS: an initial HAVE_ALL releases a crossed super-seed offer to a waiting peer"

block sharing:
  let tc = fixture(ClientConfig(shareMode: true, enableRacing: true))
  tc.replaceFileSelection(@["skip", "normal"])
  let source = tc.connect(6100)
  discard source.pop()
  doAssert decode(encodeExtHandshake(source.extensions)).optInt("share_mode") == 1
  tc.deliver(source, PeerEvent(kind: pekHaveAll))
  tc.deliver(source, PeerEvent(kind: pekUnchoke))
  doAssert source.pendingRequests == 0 and not source.amInterested
  let a = tc.connect(6101)
  let b = tc.connect(6102)
  let c = tc.connect(6103)
  discard c.pop()
  c.extensions.decodeExtHandshake("d1:md10:share_modei17ee10:share_modei1ee")
  tc.deliver(c, PeerEvent(kind: pekExtHandshake, extRegistry: c.extensions))
  let ack = c.pop()
  doAssert ack.id == msgExtended and ack.extId == 17 and ack.extPayload == "\1"
  tc.deliver(c, PeerEvent(kind: pekExtHandshake, extRegistry: c.extensions))
  doAssert c.commands.len == 0
  tc.deliver(a, PeerEvent(kind: pekHaveNone))
  tc.deliver(b, PeerEvent(kind: pekHaveNone))
  tc.deliver(c, PeerEvent(kind: pekHaveNone))
  doAssert tc.sharePiece == 0 and not source.amInterested
  tc.deliver(c, PeerEvent(kind: pekExtMessage, extName: ExtShareMode, extPayload: "\0"))
  doAssert tc.sharePiece in [3, 4] and source.pendingRequests == 1
  let pi = tc.sharePiece - 1
  doAssert source.activeRequests[0].pieceIdx == pi
  doAssert tc.reserveWebPiece() == -1
  discard tc.releaseRequests(source, source.cachedAddr)
  tc.pieceMgr.restoreVerifiedPiece(pi)
  tc.peerBlockBytes = 4
  tc.pieceMgr.uploaded = 11
  tc.refreshRequests(epochTime() + 2.0)
  doAssert tc.sharePiece == 0 and not source.amInterested
  tc.pieceMgr.uploaded = 12
  tc.refreshRequests(epochTime() + 4.0)
  doAssert source.pendingRequests == 1 and tc.sharePiece in [3, 4] and tc.sharePiece != pi + 1
  echo "PASS: share mode honors peer demand, file selection and actual upload credit"

block vanishedDemand:
  let tc = fixture(ClientConfig(shareMode: true, shareModeTarget: 2))
  let source = tc.connect(6120)
  let departing = tc.connect(6121)
  source.peerUploadOnly = true
  tc.deliver(source, PeerEvent(kind: pekHaveAll))
  tc.deliver(departing, PeerEvent(kind: pekHaveNone))
  tc.deliver(tc.connect(6122), PeerEvent(kind: pekHaveNone))
  doAssert tc.sharePiece > 0 and source.pendingRequests == 0 and source.amInterested
  tc.deliver(departing, PeerEvent(kind: pekDisconnected))
  tc.deliver(source, PeerEvent(kind: pekUnchoke))
  doAssert tc.sharePiece == 0 and source.pendingRequests == 0 and not source.amInterested
  echo "PASS: a choked source does not spend the budget after demand disappears"

block previousSessions:
  let tc = fixture(ClientConfig(shareMode: true, shareModeTarget: 2,
    shareModeDownloaded: 4, shareModeUploaded: 7))
  let source = tc.connect(6110)
  tc.deliver(source, PeerEvent(kind: pekHaveAll))
  tc.deliver(tc.connect(6111), PeerEvent(kind: pekHaveNone))
  tc.deliver(tc.connect(6112), PeerEvent(kind: pekHaveNone))
  doAssert tc.sharePiece == 0
  tc.pieceMgr.uploaded = 1
  tc.refreshRequests(epochTime())
  doAssert tc.sharePiece > 0
  echo "PASS: a new client does not reset the share-mode budget"

const
  publicUrl = "https://public.example/announce"
  otherUrl = "udp://second.example:6969/announce"

block trackerProvenance:
  let cfg = ClientConfig(enableTrackerExchange: true)
  let fromFile = fixture(cfg, urls = @[publicUrl])
  let magnet = newMagnetClient(default(array[20, byte]), @[publicUrl], config = cfg)
  var cached = fromFile.metainfo
  cached.trackersFromMagnet = true
  let fromCache = newTorrentClient(cached, cfg)
  let initial = ClientConfig(enableTrackerExchange: true, overrideTrackers: true)
  let editedFile = newTorrentClient(fromFile.metainfo, initial)
  let editedCache = newTorrentClient(cached, initial)
  doAssert fromFile.texPublic == @[publicUrl] and fromCache.texPublic.len == 0
  doAssert fromFile.trackerSource(publicUrl) == "Original"
  doAssert fromCache.trackerSource(publicUrl) == "Magnet"
  doAssert magnet.trackerSource(publicUrl) == "Magnet" and not magnet.trackerExchangeStats().available
  doAssert editedFile.texPublic.len == 0 and editedCache.texPublic.len == 0
  doAssert magnet.metainfo.trackersFromMagnet
  magnet.metadataExchange = nil
  magnet.configureTrackerList(embedded = false)
  for tc in [fromFile, fromCache, magnet, editedFile, editedCache]:
    doAssert tc.replaceTrackers(@[@[otherUrl]]) and tc.texPublic.len == 0
    doAssert tc.trackerSource(otherUrl) == "Manual"
    doAssert tc.restoreTrackers() and tc.trackerTiers == @[@[publicUrl]]
    if tc.metainfo.trackersFromMagnet:
      doAssert tc.trackerSource(publicUrl) == "Magnet"
      doAssert tc.texPublic.len == 0
      tc.noteAnnounce(publicUrl, teStarted, TrackerResponse(), epochTime(), 3600)
      tc.configureTrackerList()
    doAssert tc.texPublic == @[publicUrl]
    doAssert decode(encodeExtHandshake(tc.localExtensions)).optStr("tr") == trackerListHash([publicUrl])
  echo "PASS: tracker edits and cache restores preserve torrent and magnet trust decisions"

block texFormat:
  doAssert normalizedTrackerUrl("HTTP://E.X/An%6E%2FOun%63e?k=%41") == "http://e.x/Ann%2fOunce?k=A"
  doAssert trackerListHash([otherUrl, publicUrl]) == trackerListHash([publicUrl, otherUrl])
  doAssert toHex(trackerListHash([otherUrl, publicUrl])).toLowerAscii == sha1Hex(publicUrl & otherUrl)
  let payload = encodeTrackerExchange([publicUrl, otherUrl, publicUrl])
  doAssert decodeTrackerExchange(payload) == @[publicUrl, otherUrl]
  for malformed in ["", "invalid", "d5:addedi3ee", "d5:addedl999999999999999999999:ee",
                    repeat('x', MaxTexBytes + 1)]:
    doAssert decodeTrackerExchange(malformed).len == 0
  for url in ["http://127.0.0.1/announce", "udp://[::1]:8000", "http://192.168.3.2/",
              "https://user:pass@tracker.example/announce", publicUrl & "?secret=1",
              "https://x.example/personal-token/announce", "http://gateway.local/announce",
              "wss://public.example/announce", publicUrl & "\r\nheader"]:
    doAssert encodeTrackerExchange([url]).len == 0, url
  doAssert publicTrackerAddress("1.2.3.4") and publicTrackerAddress("2606:4700:4700::1111")
  for ip in ["127.0.0.1", "10.1.2.3", "::ffff:7f00:1", "fe80::1", "fc00::1"]:
    doAssert not publicTrackerAddress(ip)
  echo "PASS: bounded BEP 28 messages, normalized hash and public endpoints"

block tex:
  let cfg = ClientConfig(enableTrackerExchange: true)
  let tc = fixture(cfg, urls = @[publicUrl, publicUrl & "?secret=1"])
  doAssert tc.localExtensions.localId("lt_tex") != 0
  doAssert decode(encodeExtHandshake(tc.localExtensions)).optStr("tr") == trackerListHash([publicUrl])
  let p = tc.connect(6200)
  discard p.pop()
  p.extensions.decodeExtHandshake("d1:md6:lt_texi31eee")
  tc.deliver(p, PeerEvent(kind: pekExtHandshake, extRegistry: p.extensions))
  let message = p.pop()
  doAssert message.extId == 31 and decodeTrackerExchange(message.extPayload) == @[publicUrl]
  tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: ExtLtTrackers,
    extPayload: encodeTrackerExchange([otherUrl])))
  doAssert tc.texCandidates == @[otherUrl] and tc.texPublic == @[publicUrl]
  doAssert otherUrl notin collectTrackerUrls(tc.metainfo)
  tc.texVerified.incl(otherUrl)
  tc.updateTexList()
  tc.refreshExchange(p.lastTexSent + 1)
  doAssert p.commands.len == 0
  tc.refreshExchange(p.lastTexSent + TexInterval)
  doAssert decodeTrackerExchange(p.pop.extPayload) == @[otherUrl]
  let same = tc.connect(6201)
  discard same.pop()
  same.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions))
  tc.deliver(same, PeerEvent(kind: pekExtHandshake, extRegistry: same.extensions))
  doAssert same.commands.len == 0
  let locked = fixture(cfg, private = true, urls = @[publicUrl])
  doAssert locked.localExtensions.localId(ExtLtTrackers) == 0
  let magnet = newMagnetClient(default(array[20, byte]), @[publicUrl, otherUrl], config = cfg)
  doAssert magnet.localExtensions.localId(ExtLtTrackers) == 0
  magnet.noteAnnounce(publicUrl, teStarted, TrackerResponse(), epochTime(), 3600)
  magnet.metadataExchange = nil
  magnet.configureTrackerList(embedded = false)
  doAssert magnet.localExtensions.localId(ExtLtTrackers) != 0 and magnet.texPublic == @[publicUrl]
  doAssert magnet.replaceTrackers(@[@[otherUrl, publicUrl]]) and magnet.texPublic == @[publicUrl]
  echo "PASS: TEX negotiation, verified-only deltas, privacy and two-minute pacing"

block texHandshakeUpdates:
  let cfg = ClientConfig(enableTrackerExchange: true, superSeeding: true)
  let tc = fixture(cfg, urls = @[publicUrl])
  tc.seed()
  let peer = tc.connect(6210, true)
  doAssert peer.pop.id == msgHaveNone
  let offer = peer.pop.pieceIndex
  doAssert peer.pop.id == msgUnchoke
  peer.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions))
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  doAssert peer.commands.len == 0 # Equal tracker lists at the first handshake.
  peer.extensions.decodeExtHandshake("d1:md6:lt_texi0eee")
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  doAssert peer.extensions.trackerHash.len == 0
  let suggestion = encodeTrackerExchange([otherUrl])
  tc.deliver(peer, PeerEvent(kind: pekExtMessage, extName: ExtLtTrackers, extPayload: suggestion))
  doAssert tc.texCandidates.len == 0 and peer.commands.len == 0
  # An explicit re-enable with a different tracker list needs a new baseline.
  peer.extensions.decodeExtHandshake("d1:md6:lt_texi42ee2:tr20:" & trackerListHash([]) & "e")
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  let message = peer.pop()
  doAssert message.extId == 42 and decodeTrackerExchange(message.extPayload) == @[publicUrl]
  doAssert tc.replaceTrackers(@[])
  tc.deliver(peer, PeerEvent(kind: pekExtMessage, extName: ExtLtTrackers, extPayload: suggestion))
  doAssert tc.texCandidates.len == 0
  doAssert tc.restoreTrackers()
  tc.deliver(peer, PeerEvent(kind: pekExtMessage, extName: ExtLtTrackers, extPayload: suggestion))
  doAssert tc.texCandidates == @[otherUrl] and tc.texPublic == @[publicUrl]
  doAssert peer.superSeedHidden and peer.superSeedOffer == offer.int + 1 and peer.commands.len == 0
  # A second disable and enable still respects the prior send clock.
  peer.extensions.decodeExtHandshake("d1:md6:lt_texi0eee")
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  peer.extensions.decodeExtHandshake("d1:md6:lt_texi43eee")
  tc.deliver(peer, PeerEvent(kind: pekExtHandshake, extRegistry: peer.extensions))
  tc.refreshExchange(peer.lastTexSent + 1)
  doAssert peer.commands.len == 0
  tc.refreshExchange(peer.lastTexSent + TexInterval)
  doAssert peer.pop.extId == 43
  echo "PASS: TEX renegotiation and tracker overrides preserve the super-seed offer"

block texVisibility:
  let cfg = ClientConfig(enableTrackerExchange: true)
  let tc = fixture(cfg, urls = @[publicUrl, publicUrl & "?passkey=redacted"])
  let p = tc.connect(6220)
  discard p.pop()
  p.extensions.decodeExtHandshake("d1:md6:lt_texi31eee")
  tc.deliver(p, PeerEvent(kind: pekExtHandshake, extRegistry: p.extensions))
  let queued = p.pop()
  let initial = tc.trackerExchangeStats()
  doAssert initial.enabled and initial.available and initial.shareableUrls == 1
  doAssert initial.advertisedPeers == 1 and initial.negotiatedPeers == 1
  doAssert initial.messagesSent == 0 and initial.lastActivity == 0
  doAssert queued.texUrlCount == 1 and "redacted" notin queued.extPayload
  doAssert decodeMessage(encodeMessage(queued)[4 .. ^1]).texUrlCount == 0
  # This fixture consumes the queue directly. Simulate the writer receipt.
  p.texTraffic.didSend(p, queued.texUrlCount.int, 1000)
  let sent = tc.trackerExchangeStats()
  doAssert sent.messagesSent == 1 and sent.urlsSent == 1 and sent.recent[0].action == "sent"
  let update = bDict()
  update["added"] = bList(bStr(publicUrl), bStr(otherUrl), bStr(otherUrl),
    bStr("https://redacted@tracker.example/announce"), bStr(publicUrl & "?passkey=redacted"),
    bStr("https://tracker.example/redacted/announce"), bStr("http://127.0.0.1/announce"),
    bStr("invalid"))
  tc.receiveTex(p, encode(update), 1100)
  let received = tc.trackerExchangeStats()
  doAssert received.messagesReceived == 1 and received.urlsReceived == 8
  doAssert received.urlsAccepted == 1 and received.urlsRejected == 7
  doAssert received.lastActivity == 1100 and received.lastPeer == p.cachedAddr
  doAssert received.activeUrls == 1 and received.successfulUrls == 0 and received.shareableUrls == 1
  doAssert tc.trackerSource(otherUrl) == "Peer Exchange"
  doAssert tc.trackerContributor(otherUrl) == p.cachedAddr and not tc.trackerExchangeVerified(otherUrl)
  let individual = tc.trackerExchangePeerStats(p)
  doAssert individual.advertised and individual.negotiated
  doAssert individual.messagesSent == 1 and individual.messagesReceived == 1
  doAssert individual.urlsAccepted == 1 and individual.urlsRejected == 7
  doAssert individual.urlsSent == 1 and individual.urlsReceived == 8
  tc.noteAnnounce(otherUrl, teStarted, TrackerResponse(failureReason: "redacted"), 1101, 120)
  doAssert tc.trackerExchangeStats().recent[0].action == "failed"
  doAssert not tc.trackerExchangeVerified(otherUrl)
  tc.noteAnnounce(otherUrl, teStarted, TrackerResponse(), 1102, 120, active = false)
  doAssert not tc.trackerExchangeVerified(otherUrl)
  tc.noteAnnounce(otherUrl, teStarted, TrackerResponse(), 1103, 120)
  let confirmed = tc.trackerExchangeStats()
  doAssert tc.trackerExchangeVerified(otherUrl) and confirmed.successfulUrls == 1
  doAssert confirmed.shareableUrls == 2 and confirmed.recent[0].action == "announced"
  doAssert confirmed.recent[0].peer == p.cachedAddr and confirmed.recent[0].url == otherUrl
  doAssert "redacted" notin $confirmed and "invalid" notin $confirmed.recent
  doAssert sent.recent.len == 1 and received.successfulUrls == 0
  tc.receiveTex(p, encode(update), 1104)
  doAssert "two minutes" in tc.trackerExchangeStats().recent[0].reason
  tc.receiveTex(p, "redacted", 1300)
  doAssert tc.trackerExchangeStats().invalidMessages == 1
  doAssert tc.replaceTrackers(@[])
  tc.receiveTex(p, encode(update), 1400)
  let manual = tc.trackerExchangeStats()
  doAssert manual.activeUrls == 0 and manual.successfulUrls == 0 and manual.urlsAccepted == 1
  doAssert manual.recent[0].reason == "Manual tracker list" and "redacted" notin $manual
  doAssert tc.trackerContributor(otherUrl) == "" and not tc.trackerExchangeVerified(otherUrl)
  for i in 1 .. 64: tc.receiveTex(p, encode(update), 1400 + i.float)
  let bounded = tc.trackerExchangeStats()
  doAssert bounded.recent.len == TexActivityLimit and bounded.recent[0].time == 1464
  doAssert bounded.urlsAccepted + bounded.urlsRejected == bounded.urlsReceived
  doAssert bounded.messagesReceived == 68 and bounded.invalidMessages == 1
  doAssert confirmed.recent[0].action == "announced"
  echo "PASS: TEX receipts, bounded sanitized activity, source and announce evidence"

block texDisabledVisibility:
  let cfg = ClientConfig(enableTrackerExchange: true)
  var routed = cfg
  routed.route = NetworkRoute(proxyKind: pkSocks5, proxyHost: "127.0.0.1", proxyPort: 1080)
  for tc in [fixture(), fixture(cfg, private = true), fixture(routed)]:
    let p = tc.connect(6221)
    discard p.pop()
    p.extensions.decodeExtHandshake("d1:md6:lt_texi31eee")
    tc.deliver(p, PeerEvent(kind: pekExtHandshake, extRegistry: p.extensions))
    tc.receiveTex(p, encodeTrackerExchange([otherUrl]), 100)
    let stats = tc.trackerExchangeStats()
    doAssert not stats.available and stats.advertisedPeers == 1 and stats.negotiatedPeers == 0
    doAssert stats.messagesReceived == 0 and stats.recent.len == 0 and tc.texCandidates.len == 0
    let remote = tc.trackerExchangePeerStats(p)
    doAssert remote.advertised and not remote.negotiated
    p.extensions.decodeExtHandshake("d1:md6:lt_texi0eee")
    doAssert tc.trackerExchangeStats().advertisedPeers == 0
  echo "PASS: remote advertisement remains distinct from enabled public TEX"
