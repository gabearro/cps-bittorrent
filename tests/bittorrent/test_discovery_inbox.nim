## Run the real DHT/LSD collectors without opening sockets. Delivery through
## the event-loop callback exercises reactor -> worker wakeups in MT mode.
include cps/bittorrent/client

proc clientFixture(): TorrentClient =
  result = newMagnetClient(default(NodeId), @[], "")
  result.state = csDownloading
  result.config.enableLsd = true

proc deliver(inbox: var DatagramInbox, data: string): bool =
  var source: Sockaddr_storage
  let sa = cast[ptr Sockaddr_in](addr source)
  sa.sin_family = typeof(sa.sin_family)(toInt(AF_INET))
  sa.sin_port = htons(6881)
  let ip = cast[ptr array[4, byte]](addr sa.sin_addr)
  ip[] = [192'u8, 168, 1, 23]
  inbox.pushDatagram(data.toOpenArrayByte(0, data.high), source, sizeof(Sockaddr_in).SockLen)

proc checkBounds() =
  let tc = clientFixture()
  doAssert not tc.dhtInbox.deliver(repeat('x', MaxDiscoveryDatagram + 1))
  for i in 0 ..< DhtInboxLimit:
    var payload = $i
    doAssert tc.dhtInbox.deliver(payload)
    payload[0] = 'x' # The reactor reuses the buffer after each callback.
  doAssert not tc.dhtInbox.deliver("excess")
  doAssert tc.dhtInbox.count.load() == DhtInboxLimit
  let batch = tc.dhtInbox.drainDatagrams()
  doAssert batch.len == DhtInboxLimit
  for i, item in batch: doAssert item.data == $i
  doAssert tc.dhtInbox.count.load() == 0 and not tc.dhtInbox.ready.isSet
  for i in 0 ..< LsdInboxLimit: doAssert tc.lsdInbox.deliver($i)
  doAssert not tc.lsdInbox.deliver("excess")
  tc.stop()
  doAssert tc.lsdInbox.count.load() == 0
  doAssert not tc.lsdInbox.deliver("late") and not tc.dhtInbox.deliver("late")
  echo "PASS: bounded FIFO datagrams, copied payloads and late callback rejection"

proc checked(future: CpsVoidFuture) =
  let bounded = withTimeout(future, 5000)
  runCps(bounded)
  bounded.read()

proc checkIdle(): CpsVoidFuture {.cps.} =
  let tc = clientFixture()
  let dhtRun = tc.dhtRecvDrainLoop()
  let lsdRun = tc.lsdRecvDrainLoop()
  if not defined(testDiscoveryMt):
    let loop = getEventLoop()
    let before = loop.getStats()
    await cpsSleep(200)
    let timers = loop.getStats().totalTimersFired - before.totalTimersFired
    # The current tick's measurement timer may still be awaiting accounting.
    doAssert timers <= 1, "unexpected idle timers including test timer: " & $timers
  doAssert not dhtRun.finished and not lsdRun.finished
  tc.stop()
  await dhtRun
  await lsdRun
  echo "PASS: idle collectors park and both wake on stop"

proc armReplies(tc: TorrentClient, count: int): seq[CpsFuture[DhtMessage]] =
  for i in 0 ..< count:
    let response = newCpsFuture[DhtMessage]()
    response.pinFutureRuntime()
    tc.dhtRegisterPending(dhtPendingKey($i, "192.168.1.23", 6881), response)
    result.add(response)

proc deliverReplies(tc: TorrentClient, count: int) =
  var id: NodeId
  id[0] = 9
  for i in 0 ..< count:
    doAssert tc.dhtInbox.deliver(encodePingResponse($i, id))

proc scheduleReplies(tc: TorrentClient, count: int) =
  getEventLoop().scheduleCallback(proc() = tc.deliverReplies(count))

proc drainReplies(tc: TorrentClient): CpsVoidFuture {.cps.} =
  # The first wake is queued before the consumer starts.
  let initial = tc.armReplies(DhtBatchSize * 2 + 1)
  doAssert tc.dhtInbox.deliver("invalid packet")
  doAssert tc.dhtInbox.deliver(encodePingQuery("qq", default(NodeId)))
  tc.deliverReplies(initial.len)
  let consumer = tc.dhtRecvDrainLoop()
  await waitAll(initial)
  doAssert tc.dhtPendingQueries.len == 0
  # Alternate single datagrams and multi-slice bursts while re-arming.
  var round = 0
  while round < 40:
    let count = if round mod 2 == 0: 1 else: DhtBatchSize * 2 + 1
    let expected = tc.armReplies(count)
    tc.scheduleReplies(count)
    await waitAll(expected)
    doAssert tc.dhtPendingQueries.len == 0
    inc round
  tc.stop()
  await consumer
  doAssert tc.dhtInbox.count.load() == 0
  echo "PASS: reactor deliveries wake a parked collector across 40 alternating bursts"

proc privateSignal(tc: TorrentClient): CpsVoidFuture {.cps.} =
  let dhtRun = tc.dhtRecvDrainLoop()
  let lsdRun = tc.lsdRecvDrainLoop()
  await lock(tc.mtx)
  let announcement = encodeLsdAnnounce(tc.metainfo.info.infoHash, 6200)
  doAssert tc.lsdInbox.deliver(announcement)
  doAssert tc.lsdInbox.deliver(announcement)
  unlock(tc.mtx)
  while true:
    await lock(tc.mtx)
    if tc.lsdPeersDiscovered > 0: break
    unlock(tc.mtx)
    await cpsYield()
  doAssert tc.lsdPeersDiscovered == 1
  doAssert peerKey("192.168.1.23", 6200) in tc.pendingPeerKeys
  tc.isPrivate = true
  tc.applyPrivateProtocolGating()
  unlock(tc.mtx)
  await dhtRun
  await lsdRun
  doAssert not tc.lsdInbox.deliver(announcement)
  tc.stop()
  echo "PASS: LSD receives local peers once, private metadata stops both collectors"

proc startDelivery(tc: TorrentClient, started, finished: CpsVoidFuture) =
  getEventLoop().scheduleCallback(proc() =
    discard tc.dhtInbox.deliver("packet")
    started.complete()
    for i in 0 ..< 5000:
      discard tc.dhtInbox.deliver("packet")
    finished.complete()
  )

proc closingRace(tc: TorrentClient): CpsVoidFuture {.cps.} =
  let started = newCpsVoidFuture()
  let finished = newCpsVoidFuture()
  started.ensureShared()
  finished.ensureShared()
  tc.startDelivery(started, finished)
  await started
  tc.stop()
  await finished
  doAssert tc.dhtInbox.isClosed and tc.dhtInbox.count.load() == 0
  doAssert tc.dhtInbox.drainDatagrams().len == 0
  doAssert not tc.dhtInbox.deliver("after shutdown")
  echo "PASS: shutdown seals the queue against racing reactor callbacks"

proc runTests(): CpsVoidFuture {.cps.} =
  # Construct and retire the client graph on its owning worker under ARC/ORC.
  # Reactor callbacks only publish packets into the synchronized inboxes.
  await cpsYield()
  checkBounds()
  await checkIdle()
  await drainReplies(clientFixture())
  await privateSignal(clientFixture())
  await closingRace(clientFixture())

when defined(testDiscoveryMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  checked(runTests())
finally:
  when defined(testDiscoveryMt): shutdownMtRuntime(loop)
