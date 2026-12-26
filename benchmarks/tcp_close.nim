## Exercise actual client heartbeats across a deliberately slow TCP close.
## This benchmark alone forces blocking linger on a disposable loopback socket.
## Compare the raw runtime close with the peer close on the same socket type.
## Add -d:testTrackerPressure to hold the close worker and cancel 276
## simultaneous requests immediately before measuring peer teardown.
when not defined(macosx):
  {.error: "Run the TCP close benchmark on macOS.".}

include cps/bittorrent/client
import std/importutils
privateAccess(PeerConn)

when defined(testTrackerPressure):
  from std/os import sleep
  import std/atomics
  const TransferCount = 23
  var busy, unblock: Atomic[bool]

  proc retireWave(): CpsVoidFuture {.cps.} =
    let server = newUdpSocket()
    server.bindAddr("127.0.0.1", 0)
    let url = "udp://127.0.0.1:" & $server.localPort & "/announce"
    var packets = 0
    server.onRecv(512, proc(data: string, sa: Sockaddr_storage, length: SockLen) =
      doAssert data.len == 16
      inc packets)
    var requests: seq[CpsFuture[TrackerResponse]]
    var stats: seq[CpsFuture[ScrapeInfo]]
    for n in 1..TransferCount:
      var params = AnnounceParams(port: 6881, event: teStarted)
      params.infoHash[0] = byte(n)
      for i in 0..<8: requests.add(announce(url, params))
      for i in 0..<4: stats.add(scrape(url, params.infoHash))
    await cpsSleep(250)
    echo "started=", requests.len + stats.len, " connect_packets=", packets
    for i in countdown(requests.high, 0): requests[i].cancel()
    for i in countdown(stats.high, 0): stats[i].cancel()
    await cpsSleep(100)
    server.close()
    doAssert busy.load() and not unblock.load()
else:
  const TransferCount = 22
  proc retireWave(): CpsVoidFuture = completedVoidFuture()

proc releaseWorker() =
  when defined(testTrackerPressure): unblock.store(true)

var lingerSeconds {.importc: "SO_LINGER_SEC", header: "<sys/socket.h>".}: cint

proc tryWrite(tcp: TcpStream, buf: string): int =
  posix.send(tcp.fd, unsafeAddr buf[0], buf.len, 0)

proc fillSendBuffer(tcp: TcpStream): CpsVoidFuture {.cps.} =
  var size = 16_384.cint
  doAssert posix.setsockopt(tcp.fd, posix.SOL_SOCKET, posix.SO_SNDBUF,
      addr size, posix.SockLen(sizeof(size))) == 0
  # The close path drains inbound data. Shut down reads locally.
  doAssert posix.shutdown(tcp.fd, posix.SHUT_RD) == 0
  let eof = await AsyncStream(tcp).read(1)
  doAssert eof.len == 0
  let buf = repeat('a', 32_768)
  var blocked = false
  var filled = false
  for i in 0 ..< 512:
    let n = tryWrite(tcp, buf)
    if n < 0:
      doAssert posix.errno == posix.EAGAIN or posix.errno == posix.EWOULDBLOCK
      if blocked:
        filled = true
        break
      blocked = true
      await cpsSleep(40)
    else:
      blocked = false
  doAssert filled
  var linger = posix.TLinger(l_onoff: 1, l_linger: 1)
  doAssert posix.setsockopt(tcp.fd, posix.SOL_SOCKET, lingerSeconds,
      addr linger, posix.SockLen(sizeof(linger))) == 0
  tcp.fd.setBlocking(true)

proc trial(direct: bool, wrapped: bool): CpsVoidFuture {.cps.} =
  await cpsSleep(1)
  let listener = tcpListen("127.0.0.1", 0)
  let dial = tcpConnect("127.0.0.1", listener.localPort,
                        deferRelease = defined(testTrackerPressure))
  let remote = await listener.accept()
  let tcp = await dial
  await fillSendBuffer(tcp)
  await retireWave()
  let p = newPeerConn("127.0.0.1", listener.localPort.uint16,
                      default(array[20, byte]), default(array[20, byte]),
                      newAsyncChannel[PeerEvent]())
  p.state = psActive
  p.stream = tcp
  if wrapped:
    p.stream = newPrefixedStream(newMseStream(p.stream, default(Rc4State), default(Rc4State)), "")
  let info = TorrentInfo(name: "test", totalLength: 4, pieceLength: 4,
      files: @[FileEntry(path: "test", length: 4)], pieces: repeat('x', 20), isPrivate: true)
  var clients: seq[TorrentClient]
  var timers: seq[CpsVoidFuture]
  for i in 0 ..< TransferCount:
    let tc = newTorrentClient(TorrentMetainfo(info: info), ClientConfig(listenPort: 0))
    tc.state = csSeeding
    clients.add(tc)
    timers.add(tc.progressLoop())
  # Close just before the second scheduled reading at 1.5 s. Keep the
  # receiver open but idle long enough for the one-second linger to expire.
  await cpsSleep(1460)
  let start = getMonoTime()
  if direct: p.stream.close()
  else: p.closeStream()
  let elapsed = (getMonoTime() - start).inMicroseconds
  releaseWorker()
  doAssert tcp.closed
  if elapsed < 1_450_000: await cpsSleep(int(1450 - elapsed div 1000))
  AsyncStream(remote).close()
  listener.close()
  for tc in clients: tc.state = csStopped
  var j = 0
  while j < timers.len:
    await timers[j]
    inc j
  var longest: float
  var intervals, closeToTarget: int
  for tc in clients:
    var last: MonoTime
    while true:
      let item = tc.events.tryRecv()
      if not item.isSome: break
      let evt = item.unsafeGet()
      if evt.kind != cekProgress or evt.progressDueAt.ticks == 0: continue
      if last.ticks != 0:
        let ms = (evt.progressSampledAt - last).inNanoseconds.float / 1e6
        inc intervals
        if abs(ms - 1000) <= 50: inc closeToTarget
        longest = max(longest, ms)
      last = evt.progressSampledAt
  doAssert intervals > 0
  let path = if direct: "stream" else: "peer"
  echo "close=", path, " wrapped=", wrapped, " blocked_us=", elapsed,
       " longest_ms=", longest, " intervals=", intervals, " within50=", closeToTarget

when defined(testTrackerPressure):
  let mt = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
  try:
    let held = spawnBlocking(proc() {.gcsafe.} =
      busy.store(true)
      for i in 0..<8000:
        if unblock.load(): return
        sleep(1)
      doAssert false, "deadline exceeded"
    )
    for i in 0..<1500:
      if busy.load(): break
      sleep(1)
    doAssert busy.load()
    let task = withTimeout(trial(false, false), 10_000)
    runCps(task)
    task.read()
    runCps(held)
  finally:
    unblock.store(true)
    shutdownMtRuntime(mt)
else:
  let mt = initMtRuntime(numWorkers = 1, numBlockingThreads = 0)
  try:
    for wrapped in [false, true]:
      for direct in [true, false]:
        let task = withTimeout(trial(direct, wrapped), 10_000)
        runCps(task)
        task.read()
  finally:
    shutdownMtRuntime(mt)
