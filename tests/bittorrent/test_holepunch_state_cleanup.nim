## Drive pekDisconnected through the real client. An endpoint can be a
## pending target and an introducer for other endpoints at the same time.
include cps/bittorrent/client
include holepunch_fixture

proc fixture(): TorrentClient =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "demo", length: 4)], pieces: repeat('x', 20))
  localClient(TorrentMetainfo(info: info))

proc disconnect(tc: TorrentClient, peer: PeerConn, generation: uint32) =
  runCps(lock(tc.mtx))
  try:
    let task = tc.handlePeerEvent(PeerEvent(kind: pekDisconnected,
      peerAddr: peer.cachedAddr, connGeneration: generation))
    runCps(task)
    task.read()
  finally:
    unlock(tc.mtx)

const
  flags = uint8(pexUtp) or uint8(pexHolepunch)
  other = "192.0.2.3:6881"
  shared = "192.0.2.4:6999"
  exclusive = "[2001:db8::5]:6881"

discard getEventLoop()

block staleDisconnectThenRealEof:
  let tc = fixture()
  let peer = newPeerConn("2001:db8::1", 6881, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  peer.connGeneration = 2
  peer.wasConnected = true
  peer.state = psActive
  peer.bytesUploaded = 1
  tc.setPeer(peer.cachedAddr, peer)
  inc tc.connectedPeerCount
  let key = peer.cachedAddr
  let now = epochTime()
  tc.pexPeerFlags[key] = flags
  tc.pexPeerFlags[other] = uint8(pexEncryption)
  tc.hp.markInFlight(key, now)
  tc.hp.markInFlight(other, now)
  tc.hp.recordRelay(shared, key, now)
  tc.hp.recordRelay(shared, other, now)
  tc.hp.recordRelay(exclusive, key, now)
  tc.hp.recordAttempt(exclusive, key, now, peer.connGeneration)
  # An unhinted DHT rendezvous does not appear in the inverse PEX index.
  let probe = "192.0.2.6:7000"
  tc.hp.recordAttempt(probe, key, now, peer.connGeneration, unconfirmed = true)

  tc.disconnect(peer, 1)
  doAssert tc.peers[key] == peer and tc.connectedPeerCount == 1
  doAssert tc.pexPeerFlags[key] == flags and tc.hp.isInFlight(key)
  doAssert tc.hp.expectedFrom(exclusive, key, now) and tc.hp.expectedFrom(probe, key, now)
  doAssert tc.hp.hasRoute(shared, key)

  peer.state = psDisconnected
  tc.disconnect(peer, peer.connGeneration)
  doAssert key notin tc.peers and tc.connectedPeerCount == 0
  doAssert key notin tc.pexPeerFlags and tc.pexPeerFlags[other] == uint8(pexEncryption)
  doAssert not tc.hp.isInFlight(key) and not tc.hp.isExpected(key, now)
  doAssert not tc.hp.isBackedOff(key, now)
  doAssert tc.hp.isInFlight(other) and tc.hp.isBackedOff(other, now)
  doAssert not tc.hp.hasRoute(shared, key) and tc.hp.hasRoute(shared, other)
  doAssert not tc.hp.hasRelay(exclusive)
  for target in [exclusive, probe]:
    doAssert not tc.hp.isExpected(target, now) and not tc.hp.isBackedOff(target, now)
  tc.releaseTransfers()
  echo "PASS: only the current disconnect clears that peer's PEX flags, dial and pending relay work"

block failedDial:
  # Unlike an established connection or a policy cancellation, a failed
  # outgoing attempt can still receive the other half of a crossed open.
  for policy in [false, true]:
    let tc = fixture()
    let peer = newPeerConn("192.0.2.7", 6881, tc.metainfo.info.infoHash,
      tc.peerId, tc.peerEvents, tc.localExtensions)
    peer.connGeneration = 3
    peer.state = psDisconnected
    peer.source = srcHolepunch
    peer.closedByPolicy = policy
    let key = peer.cachedAddr
    tc.setPeer(key, peer)
    inc tc.halfOpenCount
    let now = epochTime()
    tc.pexPeerFlags[key] = flags
    tc.hp.recordRelay(key, other, now)
    tc.hp.markInFlight(key, now, (other, 2'u32), peer.requestedSwarm)
    tc.disconnect(peer, peer.connGeneration)
    doAssert tc.halfOpenCount == 0 and key notin tc.peers
    doAssert not tc.hp.isInFlight(key)
    doAssert tc.hp.isExpected(key, now) == not policy
    doAssert tc.hp.isBackedOff(key, now) == not policy
    doAssert tc.hp.hasRoute(key, other) and tc.pexPeerFlags[key] == flags
    tc.hp.cleanupExpired(now + DefaultExpectedSec)
    doAssert not tc.hp.isExpected(key, now + DefaultExpectedSec)
    tc.releaseTransfers()
  echo "PASS: failed outbound dial retains the incoming window unless policy closed it"
