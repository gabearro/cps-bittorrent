## Exercise peer wire queues and the picker without starting transports.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
from std/options import get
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
