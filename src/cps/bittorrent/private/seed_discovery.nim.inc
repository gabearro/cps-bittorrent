## A trackerless public seed needs live BEP 11 contacts to discover a new
## downloader between DHT searches. BEP 33 noseed is an optional preference
## for lookup replies, independent of announcing ourselves as a seed.
const
  SeedPexTarget = 2
  KnownSeederTtlSec = 3600.0
  SeedRetryDelaySec = 60.0
  MaxRetiredSeeders = 512

proc trackerlessPex(client: TorrentClient): bool =
  if not client.config.enablePex or client.isPrivate or client.config.metadataOnly or
      client.metadataExchange != nil: return false
  # The group exists even if the embedded or edited tracker list is empty.
  # An unverified URL suggested by a peer must not suppress peer discovery.
  if client.trackers != nil:
    if client.trackers.urls.len > 0: return false
  elif client.metainfo.announce.len > 0 or client.metainfo.announceList.len > 0:
    if client.permittedTrackers(collectTrackerUrls(client.metainfo)).len > 0: return false
  for url in client.texCandidates:
    if client.trackerExchangeVerified(url): return false
  true

proc usablePex(peer: PeerConn): bool {.inline.} =
  peer != nil and peer.state == psActive and peer.wasConnected and
    not peer.slotDraining and not peer.commands.isClosed and peer.peerSupportsExtensions and
    peer.extensions.localId(UtPexName) != 0 and peer.extensions.remoteId(UtPexName) != 0

proc wantsSeedContacts(client: TorrentClient, swarm: SwarmRoute): bool =
  if client.state != csSeeding or client.config.maxPeers <= 0 or not client.trackerlessPex: return false
  # Even a one-slot client may ask for seeds when completely isolated.
  # The slot can subsequently rotate to a downloader.
  var missing = min(SeedPexTarget, max(1, client.config.maxPeers - 1))
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer.usablePex and client.swarmFor(peer.infoHash) == swarm:
      dec missing
      if missing == 0: return false
  true

proc deferKnownSeed(client: TorrentClient, key: string, now = epochTime()): bool =
  if client.state != csSeeding or client.knownSeeders.len == 0: return false
  client.knownSeeders.withValue(key, retired):
    let age = now - retired[].time
    if age >= 0 and age < SeedRetryDelaySec: return true
    if age >= 0 and age < KnownSeederTtlSec and not client.wantsSeedContacts(retired[].swarm):
      return true
    client.knownSeeders.del(key)

proc expireSeedHistory(client: TorrentClient, now: float) =
  var stale: seq[string]
  for key, retired in client.knownSeeders:
    if now < retired.time or now - retired.time >= KnownSeederTtlSec: stale.add(key)
  for key in stale: client.knownSeeders.del(key)

proc rememberRetiredSeed(client: TorrentClient, peer: PeerConn, now: float) =
  if client.knownSeeders.len >= MaxRetiredSeeders:
    var oldestKey = ""
    var oldest = Inf
    for key, retired in client.knownSeeders:
      if retired.time < oldest:
        oldest = retired.time
        oldestKey = key
    client.knownSeeders.del(oldestKey)
  client.knownSeeders[peer.cachedAddr] = (now, client.swarmFor(peer.infoHash))

proc wakeSeedDiscovery(client: TorrentClient, swarm: SwarmRoute) =
  # This is a one-shot, per-swarm wake. The DHT worker enforces its normal
  # minimum interval even when many connections close in the same batch.
  if client.dhtRefresh[swarm] != nil and not client.dhtRefresh[swarm].finished and
      client.wantsSeedContacts(swarm):
    client.dhtRefresh[swarm].complete()
