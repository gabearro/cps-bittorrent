## Isolate the ordered piece writer from the disk pipeline. Both ends run
## in this process, using loopback only. Time includes queuing and checking
## the payload, and excludes handshake setup. Arguments are transport, MiB
## and an optional initial receiver pause in milliseconds.
##
##   nim c -d:release -d:cpsWebTorrent --threads:on --mm:atomicArc benchmarks/peer_upload.nim
##   benchmarks/peer_upload tcp 64
##   benchmarks/peer_upload utp 64 100
##   benchmarks/peer_upload web 64
include cps/bittorrent/peer
import std/[monotimes, os, strutils]
import ./transfer_metrics

const
  Host = "127.0.0.1"
  Window = MaxQueuedUploads
  BlocksPerMiB = 1024 * 1024 div BlockSize

proc transfer(output, input: AsyncStream, transport: TransportKind,
              mib, pauseMs: int): CpsVoidFuture {.cps.} =
  let peer = newPeerConn(Host, 6110, default(array[20, byte]),
    default(array[20, byte]), newAsyncChannel[PeerEvent]())
  peer.state = psActive
  peer.transport = transport
  peer.stream = output
  peer.uploadBudget = newUploadBudget()
  let reader = newBufferedReader(input, 65536)
  let count = mib * BlocksPerMiB
  var patterns: seq[string]
  for i in 0 ..< Window: patterns.add(repeat(char(i + 32), BlockSize))
  var sent = 0
  let cpu = cpuTime()
  let started = getMonoTime()
  while sent < min(count, Window):
    peer.sendPieceBlock(sent.uint32, 0, patterns[sent]).read()
    inc sent
  let writer = peer.writeLoop()
  var first, initially: int64
  if pauseMs > 0:
    await cpsSleep(pauseMs)
    initially = peer.bytesUploaded
  for i in 0 ..< count:
    let data = await reader.readExact(BlockSize + 13)
    if i == 0: first = (getMonoTime() - started).inMicroseconds
    doAssert data.len == BlockSize + 13 and readUint32BE(data, 0) == BlockSize + 9
    doAssert data[4].int == 7 and readUint32BE(data, 5) == i.uint32 and readUint32BE(data, 9) == 0
    doAssert equalMem(unsafeAddr data[13], unsafeAddr patterns[i mod Window][0], BlockSize)
    if (i + 1) mod (Window div 4) == 0:
      while sent < min(count, i + 1 + Window):
        doAssert peer.canQueueUpload(BlockSize)
        peer.sendPieceBlock(sent.uint32, 0, patterns[sent mod Window]).read()
        inc sent
  while peer.bytesUploaded < count * BlockSize: await cpsYield()
  let us = (getMonoTime() - started).inMicroseconds
  let cpuMs = int((cpuTime() - cpu) * 1000)
  doAssert peer.bytesUploaded == count * BlockSize and peer.uploadStatus().sent == count
  doAssert peer.uploadBudget.queuedBytes == 0
  echo "type=", transport, " MiB=", mib, " us=", us, " cpu_ms=", cpuMs,
    " first_us=", first, " initial=", initially, " MiBps=",
    formatFloat(mib.float * 1e6 / us.float, ffDecimal, 2), transferMetrics()
  peer.closeStream()
  await waitAll([writer])
  doAssert not writer.hasError
  input.close()

proc measure(kind: string, mib, pauseMs: int): CpsVoidFuture {.cps.} =
  if kind == "tcp":
    let listener = tcpListen(Host, 0)
    let accepting = listener.accept()
    let sender = await tcpConnect(Host, listener.localPort)
    let receiver = await accepting
    await transfer(sender, receiver, ptTcp, mib, pauseMs)
    listener.close()
  elif kind == "utp":
    let route = NetworkRoute(bindAddress: Host)
    let incoming = newUtpManager(route = route)
    let outgoing = newUtpManager(route = route)
    incoming.start()
    outgoing.start()
    let connecting = incoming.utpAccept()
    let source = await outgoing.utpConnect(Host, incoming.port)
    let sink = await connecting
    await transfer(source, sink, ptUtp, mib, pauseMs)
    incoming.close()
    outgoing.close()
  else:
    when defined(cpsWebTorrent):
      let a = newWebRtcStream(true, bindIp = Host, timeoutMs = 15000)
      let b = newWebRtcStream(false, bindIp = Host, timeoutMs = 15000)
      let offer = await a.localDescription()
      b.setRemoteDescription(offer)
      let answer = await b.localDescription()
      a.setRemoteDescription(answer)
      await a.waitOpen()
      await b.waitOpen()
      await transfer(a, b, ptWebRtc, mib, pauseMs)

if paramCount() notin 2 .. 3 or paramStr(1) notin ["tcp", "utp", "web"]:
  quit("usage: peer_upload tcp|utp|web MiB [pause_ms]", 1)
when not defined(cpsWebTorrent):
  if paramStr(1) == "web": quit("Compile with -d:cpsWebTorrent to use WebRTC", 1)
let sizeMiB = parseInt(paramStr(2))
let pause = if paramCount() == 3: parseInt(paramStr(3)) else: 0
doAssert sizeMiB in 1 .. 1024 and pause in 0 .. 5000
let task = withTimeout(measure(paramStr(1), sizeMiB, pause), 120000)
runCps(task)
task.read()
