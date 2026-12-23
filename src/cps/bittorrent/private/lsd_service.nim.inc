## Shared BEP 14 subscriptions and announcements. All mutations run on
## the client's executor. The reactor only appends raw datagrams.

const LsdSendIntervalMs = 60_000 div LsdMaxAnnounceRate

proc lsdNow(): int64 {.inline.} = getMonoTime().ticks div 1_000_000

proc lsdMaySend(client: TorrentClient): bool {.inline.} =
  client.lsdReceiveActive and client.state in {csDownloading, csSeeding} and
    not client.config.metadataOnly and client.metadataExchange == nil and client.config.listenPort != 0

proc wakeLsd(dispatcher: LsdDispatcher) =
  let wake = dispatcher.wake
  if wake != nil and not wake.finished: wake.complete()

proc registerLsd(client: TorrentClient): bool =
  let dispatcher = client.config.sharedLsd
  if dispatcher == nil or not client.lsdReceiveActive: return false
  if dispatcher.inbox.isClosed or dispatcher.socket.closed:
    client.lsdLastError = "Shared LSD socket is closed"
    return false
  if client.config.sharedLsdSock != nil and client.config.sharedLsdSock != dispatcher.socket:
    client.lsdLastError = "Shared LSD socket does not match dispatcher"
    return false
  client.config.sharedLsdSock = dispatcher.socket
  client.lsdCookie = dispatcher.cookie
  client.lsdLoopback = dispatcher.loopback
  let hashes = [client.swarmHash(srPrimary), client.swarmHash(srAlternate)]
  if client.lsdRegistered and client.lsdHashes == hashes: return true
  client.unregisterLsd()
  client.lsdHashes = hashes
  for hash in hashes: dispatcher.byHash[hash] = client
  client.lsdRegistered = true
  true

proc lsdResult(client: TorrentClient, now: int64, problem: string) =
  client.lsdLastError = problem
  if problem.len == 0:
    inc client.lsdAnnounceCount
    client.lsdRetryMs = 0
    client.lsdDue = now + LsdAnnounceInterval * 1000
  else:
    client.lsdRetryMs = clamp(client.lsdRetryMs * 2, 1_000, LsdSendIntervalMs)
    client.lsdDue = now + client.lsdRetryMs

iterator publishers(dispatcher: LsdDispatcher): TorrentClient =
  for hash, client in dispatcher.byHash:
    # One send per transfer even for hybrids. Recheck at send time so
    # a stop or private metadata transition invalidates queued work.
    if hash == client.swarmHash(srPrimary) and client.lsdSock == dispatcher.socket and
        client.lsdMaySend:
      yield client

proc nextLsdDelay(dispatcher: LsdDispatcher, now: int64): int =
  # Respect the client-wide rate even when a new torrent is starting.
  if dispatcher.nextSend > now: return int(dispatcher.nextSend - now)
  result = -1
  for client in dispatcher.publishers:
    if client.lsdDue <= now: return 0
    let remaining = int(client.lsdDue - now)
    if result < 0 or remaining < result: result = remaining

proc announceDue(dispatcher: LsdDispatcher, now: int64): int =
  if dispatcher.inbox.isClosed or now < dispatcher.nextSend: return
  var due: seq[TorrentClient]
  for client in dispatcher.publishers:
    if client.lsdDue <= now: due.add(client)
  if due.len == 0: return
  due.sort(proc(a, b: TorrentClient): int = cmp(a.lsdDue, b.lsdDue))
  let port = due[0].config.listenPort
  var hashes: seq[NodeId]
  var selected: seq[TorrentClient]
  for client in due:
    if client.config.listenPort != port: continue
    let count = if client.hasAlternate: 2 else: 1
    if hashes.len + count > LsdBatchHashes: continue
    hashes.add(client.swarmHash(srPrimary))
    if client.hasAlternate: hashes.add(client.swarmHash(srAlternate))
    selected.add(client)
    if hashes.len == LsdBatchHashes: break
  var problem = ""
  try:
    let data = encodeLsdBatch(hashes, port, dispatcher.cookie, dispatcher.groupPort)
    if not dispatcher.socket.trySendToAddr(data, LsdMulticastAddr, dispatcher.groupPort):
      problem = "LSD send buffer is full"
  except CatchableError as err:
    problem = err.msg
  for client in selected: client.lsdResult(now, problem)
  if problem.len == 0:
    dispatcher.nextSend = now + LsdSendIntervalMs
    result = selected.len
  else:
    dispatcher.nextSend = now + selected[0].lsdRetryMs

proc lsdAnnounceLoop(dispatcher: LsdDispatcher): CpsVoidFuture {.cps.} =
  while not dispatcher.inbox.isClosed:
    let delay = dispatcher.nextLsdDelay(lsdNow())
    if delay == 0:
      # Coalesce simultaneous starts without resetting the window on
      # every new registration or waiting for the first periodic tick.
      await cpsSleep(100)
      discard dispatcher.announceDue(lsdNow())
    else:
      dispatcher.wake = newCpsVoidFuture()
      dispatcher.wake.ensureShared()
      if delay < 0: await dispatcher.wake
      else: await sleepOrSignal(delay, dispatcher.wake)
      dispatcher.wake = nil
