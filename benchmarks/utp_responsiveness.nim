## Measure reactor responsiveness during consecutive small writes.
## Run nim c -r -d:release benchmarks/utp_responsiveness.nim
## An optional argument simulates a slow DATA send in milliseconds (default 2).
## Only the benchmark overload introduces delay. Packets use real loopback UDP.
import std/[monotimes, os, strutils, times]
import cps/io/[udp, timeouts]
import cps/bittorrent/utp

let delay = if paramCount() == 0: 2 else: parseInt(paramStr(1))
if delay notin 0 .. 10: quit("Use a delay from 0 to 10 ms", 2)

proc trySendToAddr(sock: UdpSocket, data: string, ip: string, port: int): bool =
  if delay > 0 and decodeHeader(data).packetType == StData: sleep(delay)
  udp.trySendToAddr(sock, data, ip, port)

include cps/bittorrent/utp_stream

proc exercise(): CpsVoidFuture {.cps.} =
  let route = NetworkRoute(bindAddress: "127.0.0.1")
  let source = newUtpManager(route = route)
  let sink = newUtpManager(route = route)
  sink.start()
  source.start()
  let accept = sink.utpAccept()
  let writer = await source.utpConnect("127.0.0.1", sink.port)
  let reader = await accept
  # One full peer queue of small messages fits the initial send window.
  # An immediate write completion may resume the next write inline.
  var stream = ""
  var timerMs = -1'i64
  let started = getMonoTime()
  getEventLoop().registerTimer(1, proc() =
    timerMs = (getMonoTime() - started).inMilliseconds)
  var inlineWrites = 0
  for i in 0 ..< 64:
    let data = "frame-" & $i
    stream.add(data)
    let writing = writer.write(data)
    if writing.finished: inc inlineWrites
    await writing
  var received = ""
  while received.len < stream.len:
    let chunk = await reader.read(stream.len - received.len)
    doAssert chunk.len > 0
    received.add(chunk)
  doAssert stream == received
  if timerMs < 0: await cpsSleep(2)
  echo "delay_ms=", delay, " writes=64 inline=", inlineWrites,
       " timer_ms=", timerMs, " elapsed_ms=", (getMonoTime() - started).inMilliseconds,
       " verified_bytes=", received.len
  writer.close()
  reader.close()
  source.close()
  sink.close()

let work = withTimeout(exercise(), 15000)
runCps(work)
work.read()
