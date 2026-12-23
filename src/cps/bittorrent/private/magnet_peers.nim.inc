## BEP 9 x.pe endpoints go through the ordinary candidate queue and dial
## limits. They are hints for initial discovery, never tracker authorization.

type MagnetLookup = proc(client: TorrentClient, host: string, family: Domain):
  CpsFuture[seq[string]] {.nimcall.}

proc lookupMagnetHost(client: TorrentClient, host: string, family: Domain):
    CpsFuture[seq[string]] =
  when compiles(client.config.route):
    client.config.route.resolveRouted(host, family)
  else:
    dns.resolve(host, family = family)

proc useMagnetPeers(client: TorrentClient): bool {.inline.} =
  client.state in {csDownloading, csSeeding} and not client.isPrivate and
    not client.config.disableMagnetPeers and not client.stopSignal.finished

proc queueMagnetPeer(client: TorrentClient, ip: string, port: uint16) =
  if not client.useMagnetPeers: return
  discard client.queuePeerIfNeeded(ip, port, srcMagnet)
  if client.hasAlternate:
    # A hybrid hint need not speak the primary protocol. The queue retains
    # an alternate route without opening a second connection in parallel.
    discard client.queuePeerIfNeeded(ip, port, srcMagnet, swarm = srAlternate)

proc resolveMagnetPeers(client: TorrentClient, hints: seq[MagnetPeer],
                        family: Domain, lookup: MagnetLookup): CpsVoidFuture {.cps.} =
  for hint in hints:
    if not client.useMagnetPeers: return
    try:
      let request = lookup(client, hint.host, family)
      try:
        # The discovery signal also fires as soon as authenticated metadata
        # declares a private torrent, even if DHT was disabled from the start.
        await waitAllOrSignal([request], 5000, client.dhtStop)
      finally:
        if not request.finished: request.cancel()
      if not request.finished or request.hasError: continue
      let addresses = request.read()
      await lock(client.mtx)
      try:
        # Metadata, the IP policy or the transfer state can change during DNS.
        if not client.useMagnetPeers: return
        for i in 0 ..< min(addresses.len, 4):
          client.queueMagnetPeer(addresses[i], hint.port)
      finally:
        unlock(client.mtx)
    except CatchableError:
      # A failed hint must not prevent dialing the others.
      discard

proc startMagnetPeers(client: TorrentClient, lookup: MagnetLookup = lookupMagnetHost):
    seq[CpsVoidFuture] =
  if not client.useMagnetPeers or client.magnetPeers.len == 0: return
  var hosts: array[2, seq[MagnetPeer]]
  var lane = 0
  for hint in client.magnetPeers:
    if dns.isIpAddress(hint.host):
      client.queueMagnetPeer(hint.host, hint.port)
    else:
      # A remote proxy DNS answer cannot be checked against the local peer
      # address policy. Never perform an origin DNS lookup behind a proxy.
      when compiles(client.config.route):
        if client.config.route.isProxied: continue
      hosts[lane].add(hint)
      lane = 1 - lane
  client.magnetPeers.setLen(0)
  # Independent A and AAAA lanes keep an unresponsive family from delaying
  # the other. Bound outstanding lookups to four, irrespective of link size.
  for batch in hosts:
    if batch.len > 0:
      result.add(client.resolveMagnetPeers(batch, AF_INET, lookup))
      result.add(client.resolveMagnetPeers(batch, AF_INET6, lookup))
