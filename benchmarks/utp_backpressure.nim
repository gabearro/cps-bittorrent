## Run from the package root:
##   nim c -r -d:release --mm:atomicArc --threads:on benchmarks/utp_backpressure.nim
##
## Private IPv4 loopback only. One 8 MiB write, default 1 MiB receive
## budget, a deliberate 500 ms pause, then 4 KiB reads. Time includes
## the pause and all transport work from write submission through receipt.

import std/[monotimes, times]
import cps/[runtime, eventloop, transform]
import cps/io/[streams, timeouts, udp]
import cps/bittorrent/utp_stream

proc localManager(): UtpManager =
  result = newUtpManager()
  result.udpSock.close()
  result.udpSock = newUdpSocket()
  result.udpSock.bindAddr("127.0.0.1", 0)
  result.port = result.udpSock.localPort()
  result.start()

proc measure(): CpsFuture[bool] {.cps.} =
  let server = localManager()
  let client = localManager()
  let accept = server.utpAccept()
  let output = await client.utpConnect("127.0.0.1", server.port)
  let input = await accept
  var data = newString(8 * 1024 * 1024)
  var i = 0
  while i < data.len:
    data[i] = char((i * 17 + i div 257) mod 256)
    inc i
  var received = newStringOfCap(data.len)
  let started = getMonoTime()
  let sent = output.write(data)
  await cpsSleep(500)
  let blocked = not sent.finished
  while received.len < data.len:
    let part = await input.read(4096)
    doAssert part.len > 0
    received.add(part)
  await sent
  let elapsed = (getMonoTime() - started).inMilliseconds
  doAssert received == data
  output.close()
  input.close()
  client.close()
  server.close()
  echo "bytes=", received.len, " blocked_at_500ms=", blocked, " elapsed_ms=", elapsed
  return true

doAssert runCps(withTimeout(measure(), 30_000))
