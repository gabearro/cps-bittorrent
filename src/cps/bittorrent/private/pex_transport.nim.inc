## Per-source transport hints. Neither a missing flags string nor one
## introducer's withdrawal negates a different introducer's evidence.
const
  MaxPexPeerFlags = 2000
  PexTransportMask = uint8(pexUtp) or uint8(pexHolepunch)

proc refreshPexTransport(client: TorrentClient, target: string) =
  var flags: uint8
  client.pexReports.withValue(target, reports):
    flags = reports[].direct
    for report in reports[].sources: flags = flags or report.flags
    if reports[].sources.len == 0: client.pexReports.del(target)
  if flags != 0: client.pexPeerFlags[target] = flags
  else: client.pexPeerFlags.del(target)
  let peer = client.peers.getOrDefault(target)
  if peer != nil:
    if peer.handledExtHandshake:
      flags = (flags and not uint8(pexHolepunch)) or (peer.pexFlags and uint8(pexHolepunch))
    peer.pexFlags = (peer.pexFlags and not PexTransportMask) or flags
    peer.pexHasUtp = (flags and uint8(pexUtp)) != 0
    peer.pexHasHolepunch = (flags and uint8(pexHolepunch)) != 0
    if target in client.pexPeerFlags: client.pexPeerFlags[target] = flags

proc dialPexFlags(client: TorrentClient, target: string, direct: uint8): uint8 =
  # Explicit calls, e.g. a reconnect to a previously working transport,
  # remain independent of third-party reports.
  result = direct or client.pexPeerFlags.getOrDefault(target)
  if direct != 0:
    client.pexReports.withValue(target, reports):
      reports[].direct = reports[].direct or direct
    client.pexPeerFlags[target] = result

proc unlinkPexTarget(client: TorrentClient, target, via: string) =
  client.pexTargets.withValue(via, targets):
    targets[].excl(target)
    if targets[].len == 0: client.pexTargets.del(via)

proc updatePexTransport(client: TorrentClient, target, via: string, advertised: uint8) =
  # Keep positive assertions only. The inverse index bounds disconnect
  # work to this sender's own reports, including on slot replacement.
  let flags = advertised and PexTransportMask
  client.pexReports.withValue(target, reports):
    for i, report in reports[].sources:
      if report.via != via: continue
      if flags == report.flags: return
      if flags != 0:
        reports[].sources[i].flags = flags
      else:
        reports[].sources.del(i)
        client.unlinkPexTarget(target, via)
      client.refreshPexTransport(target)
      return
    if reports[].sources.len >= MaxRelaysPerTarget: return
  do:
    if client.pexReports.len >= MaxPexPeerFlags: return
  if flags == 0: return
  client.pexReports.mgetOrPut(target,
    PexTransportReports(direct: client.pexPeerFlags.getOrDefault(target))).sources.add((via, flags))
  client.pexTargets.mgetOrPut(via, initHashSet[string]()).incl(target)
  client.refreshPexTransport(target)

proc forgetPexTransport(client: TorrentClient, via: string) =
  var targets: HashSet[string]
  if not client.pexTargets.pop(via, targets): return
  for target in targets:
    client.updatePexTransport(target, via, 0)
    if client.hp.hasRoute(target, via): client.hp.removeRelay(target, via)

proc forgetPexTarget(client: TorrentClient, target: string) =
  client.pexReports.withValue(target, reports):
    for report in reports[].sources: client.unlinkPexTarget(target, report.via)
    client.pexReports.del(target)
  client.pexPeerFlags.del(target)
