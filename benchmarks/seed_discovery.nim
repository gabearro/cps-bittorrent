## Replay a ten-minute supply of unclassified endpoints without opening any
## sockets. Count attempted connections rather than assuming a CPU cost per
## failed SYN. A new live PEX referral arrives every 30 seconds.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client

proc replay(contacts: int, roster: bool) =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    pieces: repeat('x', 20), files: @[FileEntry(path: "demo", length: 4)])
  let tc = newTorrentClient(TorrentMetainfo(info: info),
    ClientConfig(enablePex: true, maxPeers: 20))
  tc.state = csSeeding
  for i in 0 ..< contacts:
    let peer = newPeerConn("127.0.0.1", uint16(6100 + i), tc.metainfo.info.infoHash,
      tc.peerId, tc.peerEvents, tc.localExtensions)
    peer.state = psActive
    peer.wasConnected = true
    peer.peerSupportsExtensions = true
    peer.extensions.decodeExtHandshake(encodeExtHandshake(tc.localExtensions))
    tc.setPeer(peer.cachedAddr, peer)
  tc.connectedPeerCount = contacts
  let blind = if roster: PendingPeer(source: srcPex, roster: prBacklog)
              else: PendingPeer(source: srcDht)
  let fresh = PendingPeer(source: srcPex, recentReferral: true, downloaderHint: true)
  let start = getMonoTime()
  var probes, initial, immediate: int
  var ms = 0
  var nextReferral = 15_000
  while ms < 600_000:
    let now = start + initDuration(milliseconds = ms)
    if ms == nextReferral:
      let priority = tc.seedDialPlan(fresh, now)
      if priority.waitMs == 0:
        inc immediate
        tc.recordSeedDial(fresh, now, priority.budget)
      nextReferral += 30_000
    let plan = tc.seedDialPlan(blind, now)
    if plan.waitMs > 0:
      ms = min(ms + plan.waitMs, nextReferral)
    else:
      tc.recordSeedDial(blind, now, plan.budget)
      if ms == 0: inc initial
      inc probes
      doAssert probes < 5000
  echo contacts, " PEX contacts, ", (if roster: "backlog" else: "DHT"),
    ": ", initial, " initial, ", probes, " speculative attempts, ",
    immediate, "/20 live referrals admitted immediately"
  doAssert immediate == 20

for contacts in [1, 2]:
  for roster in [false, true]: replay(contacts, roster)
