## Exercise actual client heartbeats across a deliberately slow TCP close.
## This benchmark alone forces blocking linger on a disposable loopback socket.
## Compare the raw runtime close with the peer close on the same socket type.
when not defined(macosx):
  {.error: "Run the TCP close benchmark on macOS.".}

include cps/bittorrent/client
import std/importutils
privateAccess(PeerConn)

const TransferCount = 22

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
  let dial = tcpConnect("127.0.0.1", listener.localPort)
  let remote = await listener.accept()
  let tcp = await dial
  await fillSendBuffer(tcp)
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

let mt = initMtRuntime(numWorkers = 1, numBlockingThreads = 0)
try:
  for wrapped in [false, true]:
    for direct in [true, false]:
      let task = withTimeout(trial(direct, wrapped), 10_000)
      runCps(task)
      task.read()
finally:
  shutdownMtRuntime(mt)
