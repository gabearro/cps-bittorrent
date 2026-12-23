## Measure queue-to-stream time, ordered bytes and actual write calls.
## No external sockets. Compare release builds with identical ARC settings.
include cps/bittorrent/peer
import std/[algorithm, monotimes]
when defined(benchPeerMt):
  import cps/mt/mtruntime

type Recorder = ref object of AsyncStream
  wire: string
  written: int64
  writes: int

proc record(s: AsyncStream, data: string): CpsVoidFuture =
  let output = Recorder(s)
  inc output.writes
  output.wire.add(data)
  completedVoidFuture()

proc measure(count: int): CpsVoidFuture {.cps.} =
  let peer = newPeerConn("127.0.0.1", 6110, default(array[20, byte]),
    default(array[20, byte]), newAsyncChannel[PeerEvent]())
  let output = Recorder(writeProc: record)
  peer.state = psActive
  peer.stream = output
  peer.torrentWireUploaded = addr output.written
  var messages: seq[PeerMessage]
  var expected = ""
  for i in 0 ..< count:
    let msg = case i mod 4
              of 0, 1: requestMsg(i.uint32, 0, BlockSize.uint32)
              of 2: cancelMsg(i.uint32, 0, BlockSize.uint32)
              else: haveMsg(i.uint32)
    expected.add(encodeMessage(msg))
    messages.add(msg)
  let writer = peer.writeLoop()
  var times: seq[int64]
  var writes = 0
  for run in 0 ..< 11:
    let start = getMonoTime()
    for burst in 0 ..< 2048:
      for msg in messages: doAssert peer.commands.trySend(msg)
      while output.written < expected.len: await cpsYield()
      doAssert output.wire == expected and output.written == expected.len
      output.wire.setLen(0)
      output.written = 0
    let ns = (getMonoTime() - start).inNanoseconds
    if run > 1: times.add(ns)
    writes = output.writes
    output.writes = 0
  times.sort()
  echo "burst=", count, "  writes/burst=", writes.float / 2048.0,
    "  median ns/frame=", times[times.len div 2] div (2048 * count)
  peer.closeStream()
  discard peer.commands.trySend(chokeMsg())
  await waitAll([writer])
  doAssert not writer.hasError

when defined(benchPeerMt):
  let loop = initMtRuntime(numWorkers = 1, numBlockingThreads = 0)
try:
  for count in [1, 8, 32, 64]:
    let task = withTimeout(measure(count), 30000)
    runCps(task)
    task.read()
finally:
  when defined(benchPeerMt): shutdownMtRuntime(loop)
