## Exact-source bootstrap runs before anything advertises the info hash.
## A cached transfer keeps its manager, priorities, and storage identity.
proc readExactSource(link: ref MagnetLink, url, data: string): CpsFuture[ref TorrentMetainfo] =
  proc decode(): ref TorrentMetainfo {.gcsafe.} =
    new(result)
    result[] = parseMagnetSource(link[], url, data)
  if currentRuntime().runtimeFlavor == rfMultiThread:
    return spawnBlocking(decode)
  completedFuture(decode())

proc installExactSource(client: TorrentClient, meta: ref TorrentMetainfo) =
  if client.pieceMgr != nil:
    # Old BEP 9 cache without an xs sidecar. Retain all authenticated layout
    # state, including v2 trees, selection and any externally-set priorities.
    if meta.rawInfoDict != client.rawInfoDict: return
    client.metainfo.announce = move(meta.announce)
    client.metainfo.announceList = move(meta.announceList)
    client.metainfo.urlList = move(meta.urlList)
    client.metainfo.magnetHints = move(meta.magnetHints)
    client.hasTrackerOriginal = false
  else:
    client.metainfo = move(meta[])
    client.rawInfoDict = client.metainfo.rawInfoDict
    client.metadataWindow = nil
    client.metadataExchange = nil
    client.isPrivate = client.metainfo.info.isPrivate
    if not client.config.metadataOnly:
      client.pieceMgr = newPieceManager(client.metainfo.info, client.config.maxRacersPerBlock,
        client.config.enableOptimisticVerification, client.config.partialBytes)
      client.availability = newSeq[int](client.metainfo.info.pieceCount)
      client.buildSelectedPiecesMask()
  client.exactSourceResolved = true
  client.webSeeds = webSeedSources(client.metainfo, client.config.seedKinds)
  client.configureTrackerList(embedded = false)
  client.applyPrivateProtocolGating()
  client.routesResolved()

proc resolveExactSources(client: TorrentClient): CpsVoidFuture {.cps.} =
  let link = move(client.magnetSource)
  if link == nil or client.isPrivate or client.metadataProbe or
      client.config.route.isProxied or client.config.disableMagnetSources: return
  let started = getMonoTime()
  var i = 0
  while i < link.exactSources.len and client.state == csStarting:
    # One budget for the entire list, including DNS, TLS and redirections.
    let remaining = 8000 - int((getMonoTime() - started).inMilliseconds)
    if remaining <= 0: break
    let url = link.exactSources[i]
    inc i
    var meta: ref TorrentMetainfo
    try:
      let data = await fetchMagnetSource(url, client.config.route, client.config.peerFilter,
        client.stopSignal, remaining)
      if client.state != csStarting: return
      meta = await readExactSource(link, url, data)
    except CatchableError:
      # An unavailable mirror or wrong hash never replaces authenticated
      # cached data. No URL, passkey or exception detail escapes this path.
      continue
    if client.state != csStarting: return
    client.installExactSource(meta)
    return
