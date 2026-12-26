## Real TCP peers. Closing the carrier must still wake the reader, deliver
## previously queued data, send EOF and allow the same peer to reconnect.
include cps/bittorrent/peer
when defined(testPeerCloseMt) and not defined(macosx):
  import cps/mt/mtruntime
when defined(testPeerCloseMt) and defined(macosx):
  import std/os
  var drainPool: Atomic[bool]

when defined(macosx):
  proc observeClose(tcp: TcpStream): ref int =
    let seen = new(int)
    seen[] = -1
    let normal = tcp.closeProc
    tcp.closeProc = proc(s: AsyncStream) =
      doAssert posix.fcntl(TcpStream(s).fd, posix.F_GETFD) >= 0
      seen[] = deferredPeerCloses.load(moRelaxed)
      normal(s)
    seen

  proc reserveAll(fd: cint): seq[cint] =
    # A bad descriptor cannot consume a slot. All spare descriptors must be
    # close-on-exec and independent of the stream's original handle.
    for i in 0 .. MaxDeferredPeerCloses:
      doAssert holdSocket(-1) < 0
    for i in 0 ..< MaxDeferredPeerCloses:
      let copy = holdSocket(fd)
      doAssert copy >= 0 and copy != fd
      let flags = posix.fcntl(copy, posix.F_GETFD)
      doAssert flags >= 0 and (flags and posix.FD_CLOEXEC) != 0
      result.add(copy)
    doAssert holdSocket(fd) < 0

  proc checkReleased(held: seq[cint]): CpsVoidFuture {.cps.} =
    for fd in held: releaseSocket(fd)
    while deferredPeerCloses.load(moRelaxed) != 0: await cpsSleep(1)
    for fd in held: doAssert posix.fcntl(fd, posix.F_GETFD) < 0

proc closeAndCheck(peer: PeerConn, tcp: TcpStream, i: int): CpsVoidFuture =
  when defined(macosx):
    # Exercise the normal inline fallback with every slot already held.
    var held: seq[cint]
    when defined(testPeerCloseMt):
      if i == 0: held = reserveAll(cint(tcp.fd))
    let countAtClose = observeClose(tcp)
  peer.closeCarrier(aborting = i mod 3 == 0)
  peer.closeCarrier(aborting = true)
  when defined(macosx):
    when defined(testPeerCloseMt):
      doAssert countAtClose[] == (if i == 0: MaxDeferredPeerCloses else: 1)
    else:
      doAssert countAtClose[] == 0
    checkReleased(held)
  else:
    completedVoidFuture()

proc exercise(): CpsVoidFuture {.cps.} =
  let server = tcpListen("127.0.0.1", 0)
  let peer = newPeerConn("127.0.0.1", server.localPort.uint16,
                         default(array[20, byte]), default(array[20, byte]),
                         newAsyncChannel[PeerEvent]())
  for i in 0 ..< 12:
    let dial = tcpConnect("127.0.0.1", server.localPort)
    let remote = await server.accept()
    let tcp = await dial
    let raw = AsyncStream(tcp)
    if i mod 2 == 0:
      peer.stream = raw
    else:
      let encrypted = newMseStream(raw, default(Rc4State), default(Rc4State))
      peer.stream = newPrefixedStream(encrypted, "")
    let outer = peer.stream
    let pending = raw.read(16)
    doAssert not pending.finished
    let message = "frame " & $i
    await raw.write(message)
    let cleanup = closeAndCheck(peer, tcp, i)
    doAssert peer.stream == nil and outer.closed and raw.closed
    doAssert pending.finished and pending.hasError
    await cleanup
    let reader = newBufferedReader(AsyncStream(remote), 1024)
    let data = await reader.readExact(message.len)
    doAssert data == message
    let eof = await AsyncStream(remote).read(1)
    doAssert eof.len == 0
    AsyncStream(remote).close()
  server.close()

discard getEventLoop()
when defined(testPeerCloseMt):
  let workers = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
let check = withTimeout(exercise(), 10000)
runCps(check)
check.read()
when defined(testPeerCloseMt):
  when defined(macosx):
    # Queue a final release behind an occupied worker and start shutdown
    # without awaiting that release. The bridge can unload after the join.
    let server = tcpListen("127.0.0.1", 0)
    let held = holdSocket(cint(server.fd))
    doAssert held >= 0
    server.close()
    let gate = spawnBlocking(proc() {.gcsafe.} =
      while not drainPool.load(moAcquire): os.sleep(1))
    releaseSocket(held)
    doAssert deferredPeerCloses.load(moRelaxed) == 1
    drainPool.store(true, moRelease)
  shutdownMtRuntime(workers)
  when defined(macosx):
    doAssert gate.finished and not gate.hasError
    doAssert deferredPeerCloses.load(moRelaxed) == 0
    doAssert posix.fcntl(held, posix.F_GETFD) < 0
echo "PASS: TCP peer teardown, pending reads, queued data, EOF and reconnects"
