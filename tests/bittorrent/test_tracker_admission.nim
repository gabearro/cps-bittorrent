## Reproduce a Swell library starting 23 torrents, each allowing eight
## announces and four scrapes. Hold the close worker to simulate pressure
## without using real trackers, firewall rules or timing-sensitive linger.
when defined(macosx):
  include cps/bittorrent/tracker
  import cps/mt/mtruntime
  import cps/io/timeouts
  import std/atomics
  from std/os import sleep

  const
    TorrentCount = 23
    Address = "127.0.0.1"
  var workerBusy, resumeWorker, expired: Atomic[bool]

  proc checkIdle(budget: TrackerBudget) =
    for pool in [budget.announces, budget.scrapes]:
      doAssert pool.used == 0 and pool.active.len == 0
      doAssert pool.fresh.turns.len == 0 and pool.fresh.waiting.len == 0
      doAssert pool.retries.turns.len == 0 and pool.retries.waiting.len == 0
    doAssert getEventLoop().socketReleaseLoad().credits == 0

  proc admissions(): CpsVoidFuture {.cps.} =
    let server = newUdpSocket()
    server.bindAddr(Address, 0)
    defer: server.close()
    let url = "udp://" & Address & ":" & $server.localPort & "/announce"
    var announces: seq[CpsFuture[TrackerResponse]]
    var scrapes: seq[CpsFuture[ScrapeInfo]]
    for i in 1..TorrentCount:
      var params = AnnounceParams(port: 6881, event: teStarted)
      params.infoHash[0] = byte(i)
      for j in 0..<8:
        announces.add(announce(url, params))
      for j in 0..<4:
        scrapes.add(scrape(url, params.infoHash))
    var hashes = initHashSet[byte]()
    var connects, started, stats = 0
    let expected = TorrentCount + TrackerExtras + TrackerScrapes
    while started + stats < expected:
      let packet = await server.recvFrom(512)
      doAssert packet.address == Address
      let action = readUint32BE(packet.data, 8)
      if action == UdpConnectAction:
        inc connects
        var reply = packet.data[8..15]
        reply.writeUint64BE(123'u64)
        await server.sendToAddr(reply, packet.address, packet.port)
      elif action == UdpAnnounceAction:
        inc started
        hashes.incl(byte(packet.data[16]))
      else:
        doAssert action == UdpScrapeAction
        inc stats
    doAssert connects == expected
    doAssert hashes.len == TorrentCount and stats == TrackerScrapes
    let extra = server.recvFrom(512)
    await cpsSleep(40)
    doAssert not extra.finished
    echo "PASS: ", announces.len + scrapes.len, " requests, ", connects,
      " initial sockets, ", hashes.len, " swarms reached before any announce returned"

    # Cancel queued work before active requests. No cancelled request
    # should consume a newly available socket or strand a permit.
    for i in countdown(announces.high, 0): announces[i].cancel()
    for i in countdown(scrapes.high, 0): scrapes[i].cancel()
    await cpsSleep(45)
    doAssert not expired.load()
    doAssert not extra.finished
    let budget = trackerBudget()
    checkIdle(budget)
    let pending = getEventLoop().socketReleaseLoad().pending
    doAssert pending == expected and pending >= TrackerCloseBacklog
    let queued = announce(url, AnnounceParams(event: teStopped))
    await cpsSleep(50)
    doAssert not queued.finished and not extra.finished
    queued.cancel()
    await cpsSleep(10)
    checkIdle(budget)
    doAssert not extra.finished
    echo "PASS: cancellation reclaimed permits, shutdown request yielded to ", pending, " pending releases"

    let recovered = announce(url, AnnounceParams(port: 6881, event: teStarted))
    await cpsSleep(20)
    doAssert not extra.finished
    resumeWorker.store(true)
    let request = await extra
    var reply = request.data[8..15]
    reply.writeUint64BE(345'u64)
    await server.sendToAddr(reply, request.address, request.port)
    let announcePacket = await server.recvFrom(512)
    doAssert readUint32BE(announcePacket.data, 8) == UdpAnnounceAction
    doAssert readUint32BE(announcePacket.data, 80) == 2'u32
    var ok = announcePacket.data[8..15]
    ok.writeUint32BE(120'u32)
    ok.writeUint32BE(3'u32)
    ok.writeUint32BE(1'u32)
    await server.sendToAddr(ok, announcePacket.address, announcePacket.port)
    let response = await recovered
    doAssert response.interval == 120
    checkIdle(budget)
    echo "PASS: physical close recovery resumed the waiting announcement"

  proc healthyBurst(): CpsVoidFuture {.cps.} =
    const
      Swarms = 23
      Total = Swarms * (8 + 4)
      Host = "127.0.0.1"
    let server = newUdpSocket()
    server.bindAddr(Host, 0)
    defer: server.close()
    let url = "udp://" & Host & ":" & $server.localPort
    let budget = trackerBudget()
    let started = getMonoTime()
    var announces: seq[CpsFuture[TrackerResponse]]
    var scrapes: seq[CpsFuture[ScrapeInfo]]
    for swarm in 1..Swarms:
      var params = AnnounceParams(event: teStarted)
      for j in 0..<20: params.infoHash[j] = byte(swarm + 7*j)
      for lane in 0..<8:
        params.port = uint16(6881 + lane)
        announces.add(announce(url, params))
      for lane in 0..<4:
        scrapes.add(scrape(url, params.infoHash))

    # Reply to each BEP 15 CONNECT with its own single-use ID and verify
    # the subsequent request comes from the same ephemeral UDP port.
    var ports: array[Total + 1, int]
    var seen: array[Swarms + 1, array[8, bool]]
    var counts: array[Swarms + 1, int]
    var issued, replied: int
    while replied < Total:
      let packet = await server.recvFrom(512)
      let data = packet.data
      doAssert packet.address == Host and data.len >= 16
      let action = readUint32BE(data, 8)
      var reply = data[8..15]
      if action == UdpConnectAction:
        doAssert data.len == 16 and readUint64BE(data, 0) == UdpProtocolId
        inc issued
        doAssert issued <= Total
        ports[issued] = packet.port
        reply.writeUint64BE(uint64(issued))
      else:
        let id = readUint64BE(data, 0)
        doAssert id >= 1 and id <= uint64(issued) and ports[int(id)] == packet.port
        ports[int(id)] = 0
        doAssert data.len >= 36
        let swarm = ord(data[16])
        doAssert swarm in 1..Swarms
        for j in 0..<20: doAssert ord(data[16+j]) == swarm + 7*j
        if action == UdpAnnounceAction:
          doAssert data.len == 98 and readUint32BE(data, 80) == 2'u32
          let lane = int(readUint16BE(data, 96)) - 6881
          doAssert lane in 0..<8 and not seen[swarm][lane]
          seen[swarm][lane] = true
          reply.writeUint32BE(120'u32)
          reply.writeUint32BE(uint32(10 + lane))
          reply.writeUint32BE(uint32(swarm))
        else:
          doAssert action == UdpScrapeAction and data.len == 36
          inc counts[swarm]
          doAssert counts[swarm] <= 4
          reply.writeUint32BE(uint32(swarm))
          reply.writeUint32BE(uint32(300 + swarm))
          reply.writeUint32BE(uint32(200 + swarm))
        inc replied
      await server.sendToAddr(reply, packet.address, packet.port)

    doAssert issued == Total
    for i in 0..<announces.len:
      let announcement = await announces[i]
      doAssert announcement.failureReason.len == 0 and announcement.interval == 120
      doAssert announcement.complete == 1 + i div 8 and announcement.incomplete == 10 + i mod 8
    for i in 0..<scrapes.len:
      let stats = await scrapes[i]
      let expected = 1 + i div 4
      doAssert counts[expected] == 4 and stats.complete == expected
      doAssert stats.downloaded == 300 + expected and stats.incomplete == 200 + expected
    checkIdle(budget)
    echo "PASS: ", Swarms, " healthy swarms, ", announces.len, " announces and ",
      scrapes.len, " scrapes completed in ", (getMonoTime() - started).inMilliseconds, " ms"

  proc answerLastRoute(server: UdpSocket) =
    server.onRecv(512, proc(data: string, sa: Sockaddr_storage, length: SockLen) =
      let (ip, port) = parseSenderAddress(RawDatagram(srcAddr: sa, addrLen: length))
      doAssert ip == Address and data.len >= 16
      var reply = data[8..15]
      if readUint32BE(data, 8) == UdpConnectAction:
        reply.writeUint64BE(uint64(port))
      else:
        doAssert readUint32BE(data, 8) == UdpAnnounceAction and data.len == 98
        doAssert readUint64BE(data, 0) == uint64(port)
        reply.writeUint32BE(120'u32)
        reply.writeUint32BE(0'u32)
        reply.writeUint32BE(uint32(ord(data[16])))
      doAssert server.trySendToAddr(reply, ip, port))

  proc healthyLastRoute(): CpsVoidFuture {.cps.} =
    # A shared list of dead trackers must not keep the last, working
    # tracker queued behind a full connect timeout in every swarm.
    let budget = trackerBudget()
    let owner = getEventLoop()
    let initial = owner.userIoHandleCount()
    var sockets: seq[UdpSocket]
    var urls: seq[string]
    for i in 0..<8:
      let sock = newUdpSocket()
      sock.bindAddr(Address, 0)
      sockets.add(sock)
      urls.add("udp://" & Address & ":" & $sock.localPort)
    answerLastRoute(sockets[^1])

    var silent, healthy: seq[CpsFuture[TrackerResponse]]
    let started = getMonoTime()
    for swarm in 1..TorrentCount:
      var params = AnnounceParams(port: 6881, event: teStarted)
      params.infoHash[0] = byte(swarm)
      for i in 0..<7: silent.add(announce(urls[i], params))
      healthy.add(announce(urls[^1], params))
    await waitAllOrTimeout(healthy, 12_000)
    let elapsed = (getMonoTime() - started).inMilliseconds
    var reached = 0
    for i, request in healthy:
      if request.finished and not request.hasError and request.read().complete == i + 1:
        inc reached
      elif not request.finished: request.cancel()
    for request in silent:
      if not request.finished: request.cancel()
    for socket in sockets: socket.close()
    # Cancelling the public view schedules cleanup on the owning reactor.
    let deadline = getMonoTime() + initDuration(seconds = 1)
    while budget.announces.used != 0 or owner.socketReleaseLoad().credits != 0:
      doAssert getMonoTime() < deadline
      await cpsSleep(2)
    checkIdle(budget)
    doAssert owner.userIoHandleCount() == initial
    doAssert reached == TorrentCount, "healthy last route reached " & $reached &
      "/" & $TorrentCount & " swarms in " & $elapsed & " ms"
    echo "PASS: ", reached, " swarms reached the eighth tracker after seven silent routes in ", elapsed, " ms"

  proc delayedReplies(): CpsVoidFuture {.cps.} =
    # With one permit per operation, a waiting announce must not cause
    # a duplicate after CONNECT. A cancelled scrape must not preempt a
    # slow CONNECT. Deliver both replies after the probe interval.
    let budget = trackerBudget()
    budget.announces.limit = 1
    budget.scrapes.limit = 1
    let a = newUdpSocket()
    let b = newUdpSocket()
    a.bindAddr(Address, 0)
    b.bindAddr(Address, 0)
    let url = "udp://" & Address & ":" & $a.localPort
    let other = "udp://" & Address & ":" & $b.localPort
    let params = AnnounceParams(port: 6881, event: teStarted)
    let first = announce(url, params)
    let hello = await a.recvFrom(512)
    var ack = hello.data[8..15]
    ack.writeUint64BE(7'u64)
    await a.sendToAddr(ack, Address, hello.port)
    let sent = await a.recvFrom(512)
    doAssert readUint32BE(sent.data, 8) == UdpAnnounceAction
    let second = announce(url, params)
    let slow = scrape(other, params.infoHash)
    let pending = await b.recvFrom(512)
    let cancelled = scrape(other, params.infoHash)
    while not budget.scrapes.canPassSlot(params.infoHash): await cpsSleep(1)
    cancelled.cancel()
    await cpsSleep(TrackerProbeMs + 150)
    doAssert budget.announces.canPassSlot(params.infoHash) and not budget.scrapes.canPassSlot(params.infoHash)
    doAssert not first.finished and not second.finished and not slow.finished
    var reply = sent.data[8..15]
    for n in [120'u32, 1'u32, 2'u32]: reply.writeUint32BE(n)
    await a.sendToAddr(reply, Address, sent.port)
    var connect = pending.data[8..15]
    connect.writeUint64BE(8'u64)
    await b.sendToAddr(connect, Address, pending.port)
    let request = await b.recvFrom(512)
    doAssert readUint32BE(request.data, 8) == UdpScrapeAction
    var stats = request.data[8..15]
    for n in [4'u32, 5'u32, 6'u32]: stats.writeUint32BE(n)
    await b.sendToAddr(stats, Address, request.port)
    let response = await first
    let counts = await slow
    doAssert response.complete == 2 and counts.complete == 4
    second.cancel()
    while budget.announces.used > 0: await cpsSleep(1)
    a.close()
    b.close()
    checkIdle(budget)
    echo "PASS: delayed responses survive contention and cancelled waiters"

  proc retryScrape(): CpsVoidFuture {.cps.} =
    # The first attempt yields to a new route and is retried once the
    # slot is free. Check the original caller gets the retry's result.
    let budget = trackerBudget()
    budget.scrapes.limit = 1
    let server = newUdpSocket()
    server.bindAddr(Address, 0)
    let url = "udp://" & Address & ":" & $server.localPort
    var one, two: TrackerHash
    one[0] = 1
    two[0] = 2
    let first = scrape(url, one)
    discard await server.recvFrom(512)
    let second = scrape(url, two)
    for expected in [2, 1]:
      let hello = await server.recvFrom(512)
      doAssert readUint32BE(hello.data, 8) == UdpConnectAction
      var ack = hello.data[8..15]
      ack.writeUint64BE(9'u64)
      await server.sendToAddr(ack, Address, hello.port)
      let request = await server.recvFrom(512)
      doAssert readUint32BE(request.data, 8) == UdpScrapeAction
      doAssert int(request.data[16]) == expected
      var stats = request.data[8..15]
      for i in 0..2: stats.writeUint32BE(uint32(expected + i))
      await server.sendToAddr(stats, Address, request.port)
    let later = await second
    let earlier = await first
    doAssert later.complete == 2 and earlier.complete == 1
    server.close()
    checkIdle(budget)
    echo "PASS: untried scrape precedes retry and both replies reach the correct caller"

  proc secondWave(): CpsVoidFuture {.cps.} =
    # Add a new swarm once the silent tracker gets its second turn.
    # It must not be stranded for the entire admission timeout.
    let budget = trackerBudget()
    budget.announces.limit = 1
    let slow = newUdpSocket()
    let fast = newUdpSocket()
    slow.bindAddr(Address, 0)
    fast.bindAddr(Address, 0)
    answerLastRoute(fast)
    let url = "udp://" & Address & ":" & $fast.localPort
    var params = AnnounceParams(port: 6881, event: teStarted)
    let stalled = announce("udp://" & Address & ":" & $slow.localPort, params)
    for i in 1..2:
      let hello = await slow.recvFrom(512)
      doAssert readUint32BE(hello.data, 8) == UdpConnectAction
      params.infoHash[0] = byte(i)
      let reply = await announce(url, params)
      doAssert reply.complete == i
    await waitAll([stalled])
    doAssert stalled.hasError and "timed out" in stalled.getError().msg
    slow.close()
    fast.close()
    checkIdle(budget)
    echo "PASS: new swarms keep making progress through a wave of silent retries"

  proc promotion() =
    # With all extra routes in use, finishing the only active announce
    # for B must promote its next route even though A is still waiting.
    let pool = TrackerPool(limit: 3, extras: 1)
    var a, b: TrackerHash
    b[0] = 1
    doAssert pool.joinQueue(a) == nil and pool.joinQueue(a) == nil
    doAssert pool.joinQueue(b) == nil
    let cancelled = pool.joinQueue(a)
    let extra = pool.joinQueue(a)
    doAssert not pool.canPassSlot(b)
    doAssert pool.canPassSlot(a)
    let next = pool.joinQueue(b)
    doAssert pool.canPassSlot(b)
    cancelled.cancel()
    pool.finishTracker(b)
    doAssert next.finished and not next.hasError and not extra.finished
    pool.finishTracker(a)
    doAssert extra.finished and not extra.hasError
    pool.finishTracker(b)
    pool.finishTracker(a)
    pool.finishTracker(a)
    doAssert pool.used == 0 and pool.active.len == 0
    doAssert pool.fresh.turns.len == 0 and pool.fresh.waiting.len == 0
    doAssert pool.retries.turns.len == 0 and pool.retries.waiting.len == 0
    echo "PASS: a queued secondary route can replace its swarm's first route"

  proc cancelHandoffs(): CpsVoidFuture {.cps.} =
    # Transfer the only slot in the same turn that cancellation arrives.
    # Either the waiter or its caller must release it, exactly once.
    let pool = TrackerPool(limit: 1)
    var a, b: TrackerHash
    b[0] = 1
    for i in 0..<32:
      doAssert pool.joinQueue(a) == nil
      let stop = newCpsVoidFuture()
      let next = admitTracker(pool, b, stop)
      while pool.fresh.turns.len == 0: await cpsSleep(1)
      if (i and 1) == 0: stop.complete()
      pool.finishTracker(a)
      if (i and 1) != 0: stop.complete()
      await waitAll([next])
      if not next.hasError: pool.finishTracker(b)
      doAssert pool.used == 0 and pool.active.len == 0
      doAssert pool.fresh.turns.len == 0 and pool.fresh.waiting.len == 0
      doAssert pool.retries.turns.len == 0 and pool.retries.waiting.len == 0
    echo "PASS: cancellation on either side of slot handoff releases capacity once"

  proc cancelDirectUdp(): CpsVoidFuture {.cps.} =
    # Cancel between the BEP 15 connect request and its successful reply.
    # An abandoned continuation must not strand the endpoint or complete
    # a parent signal that belongs to other requests.
    let server = newUdpSocket()
    server.bindAddr(Address, 0)
    defer: server.close()
    let owner = getEventLoop()
    let initial = owner.userIoHandleCount()
    let url = "udp://" & Address & ":" & $server.localPort & "/announce"
    let params = AnnounceParams(port: 6881, event: teStarted)
    let parent = newCpsVoidFuture()
    for i in 0..<4:
      var action: CpsFuture[TrackerResponse]
      var stats: CpsFuture[ScrapeInfo]
      if (i and 1) == 0: action = udpAnnounce(url, params, parent)
      else: stats = udpScrape(url, params.infoHash, parent)
      let packet = await server.recvFrom(512)
      doAssert readUint32BE(packet.data, 8) == UdpConnectAction
      doAssert owner.socketReleaseLoad().credits == 1
      if action != nil: action.cancel()
      else: stats.cancel()
      var reply = packet.data[8..15]
      reply.writeUint64BE(123'u64)
      await server.sendToAddr(reply, packet.address, packet.port)
      let deadline = getMonoTime() + initDuration(seconds = 1)
      while owner.socketReleaseLoad().credits != 0:
        doAssert getMonoTime() < deadline
        await cpsSleep(1)
      doAssert owner.userIoHandleCount() == initial
      doAssert not parent.finished
    parent.complete()
    let stopped = udpAnnounce(url, params, parent)
    await waitAll([stopped])
    doAssert stopped.hasError and owner.socketReleaseLoad().credits == 0
    echo "PASS: direct UDP cancellations reclaim socket credits and preserve the parent signal"

  proc failingAddresses(): CpsVoidFuture {.cps.} =
    # Invalid numeric addresses fail locally in sendToAddr. A single
    # admitted request must not fill the close queue with fresh retries.
    let owner = getEventLoop()
    let stop = newCpsVoidFuture()
    var addresses: seq[string]
    for i in 0..<300: addresses.add("127.0.0.999")
    let request = connectAddresses(completedFuture(addresses), nil, 1, true, stop)
    let deadline = getMonoTime() + initDuration(seconds = 2)
    while owner.socketReleaseLoad().pending < TrackerCloseBacklog and not request.finished:
      doAssert getMonoTime() < deadline
      await cpsSleep(2)
    await cpsSleep(25)
    doAssert owner.socketReleaseLoad() == (TrackerCloseBacklog, 0, 256)
    doAssert not request.finished
    stop.complete()
    await waitAll([request])
    doAssert request.hasError and "cancelled" in request.getError().msg
    doAssert owner.socketReleaseLoad() == (TrackerCloseBacklog, 0, 256)
    let limit = getMonoTime() + initDuration(milliseconds = 25)
    let stalled = waitSocketCapacity(owner, nil, true, limit)
    await waitAll([stalled])
    doAssert stalled.hasError and "timed out" in stalled.getError().msg
    doAssert owner.socketReleaseLoad().credits == 0
    echo "PASS: hard failures and timeouts cannot consume the remaining close capacity"

  proc heldWorker(body: proc(): CpsVoidFuture) =
    workerBusy.store(false)
    resumeWorker.store(false)
    expired.store(false)
    let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
    try:
      let hold = spawnBlocking(proc() {.gcsafe.} =
        workerBusy.store(true)
        for i in 0..<7000:
          if resumeWorker.load(): return
          sleep(1)
        expired.store(true))
      for k in 0..<1500:
        if workerBusy.load(): break
        sleep(1)
      doAssert workerBusy.load()
      let handoffs = withTimeout(cancelHandoffs(), 2000)
      runCps(handoffs)
      handoffs.read()
      let wave = withTimeout(body(), 5000)
      runCps(wave)
      wave.read()
      resumeWorker.store(true)
      runCps(hold)
      doAssert not expired.load()
      let healthy = withTimeout(healthyBurst(), 3000)
      runCps(healthy)
      healthy.read()
      let direct = withTimeout(cancelDirectUdp(), 2500)
      runCps(direct)
      direct.read()
    finally:
      resumeWorker.store(true)
      shutdownMtRuntime(loop)

  block trackerReplyOwnership:
    let stop = newCpsVoidFuture()
    var source = newCpsFuture[TrackerResponse]()
    let view = forwardCancellation(source, stop)
    source.complete(TrackerResponse(interval: 91,
      peers: @[TrackerPeer(ip: "192.0.2.1", port: 6881)]))
    var copy = view.read()
    copy.peers[0].ip[0] = 'x'
    copy.peers[0].port = 1
    doAssert source.readBorrowed().peers[0].ip == "192.0.2.1"
    source = nil
    doAssert view.read().peers[0].port == 6881 and not stop.finished

    let late = newCpsFuture[TrackerResponse]()
    let cancelled = forwardCancellation(late, stop)
    cancelled.cancel()
    doAssert stop.finished and not late.finished
    late.complete(TrackerResponse(interval: 42))
    doAssert cancelled.isCancelled and late.read().interval == 42
    echo "PASS: tracker replies remain independently readable and cancellation signals the transport"

  promotion()
  heldWorker(admissions)
  heldWorker(failingAddresses)

  block silentTrackers:
    let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
    try:
      let last = withTimeout(healthyLastRoute(), 14_000)
      runCps(last)
      last.read()
      let slow = withTimeout(delayedReplies(), 5000)
      runCps(slow)
      slow.read()
      let retry = withTimeout(retryScrape(), 5000)
      runCps(retry)
      retry.read()
      let another = withTimeout(secondWave(), 7000)
      runCps(another)
      another.read()
    finally:
      shutdownMtRuntime(loop)

  block singleThreadWake:
    let owner = getEventLoop()
    owner.enableCrossThreadWake()
    try:
      doAssert trackerOwner() == nil and trackerBudget() == nil
      let noCredit = acquireTrackerSocket(nil)
      doAssert runCps(noCredit) == nil
    finally:
      owner.disableCrossThreadWake()
    echo "PASS: a single-threaded loop with cross-thread wakeups skips the MT budget"
