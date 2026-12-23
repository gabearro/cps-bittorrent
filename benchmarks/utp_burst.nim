## Run from the package root:
##   nim c -r -d:release --mm:atomicArc --threads:on benchmarks/utp_burst.nim
##
## Two loopback writers send distinct 8 MiB payloads in 16 KiB writes to
## one receiving manager. Report the other reader's progress when the first
## finishes. Timings cover both ends, including payload validation.
##
## Optional arguments: START_KIB PACKETS [CLOCK_US]. 1024 3 drops three
## consecutive first transmissions on writer A after 1 MiB. 8188 3 targets
## the tail. Repairs still use real loopback UDP. repair_us measures from
## the first drop until the last missing datagram is sent again. Use
## 0 0 120000000 for a receiver clock two minutes ahead with no loss.
import std/[monotimes, os, times]
from std/posix import SO_RCVBUF
import cps/io/[udp, timeouts]
import cps/bittorrent/utp

# Count successful sends in this benchmark only. The local four-argument
# overload forwards to the real UDP socket and leaves the adapter unchanged.
var firstSenderFd: int
var seen: array[2, set[uint16]]
var dataSends, stateSends, repeats, failed: int
var startByte, dropCount, payloadA, dropped, sackFrames: int
var clockUs: int32
var lost: set[uint16]
var firstDrop: MonoTime
var repairUs: int64

proc trySendToAddr(sock: UdpSocket, data: string, ip: string, port: int): bool =
  let hdr = decodeHeader(data)
  let index = if sock.fd.int == firstSenderFd: 0 else: 1
  if dropped < dropCount and index == 0 and hdr.packetType == StData and
      hdr.seqNr notin seen[0]:
    let offset = payloadA
    payloadA += data.len - UtpHeaderSize
    if offset >= startByte:
      if dropped == 0: firstDrop = getMonoTime()
      lost.incl(hdr.seqNr)
      seen[0].incl(hdr.seqNr)
      inc dropped
      return true  # A sender cannot tell which datagrams the path will lose.
  if clockUs != 0 and hdr.packetType == StState:
    # This is a one-way transfer. The receiver's timestamps and delay
    # echoes use the same shifted time origin. Preserve extension bytes.
    let offset = cast[uint32](clockUs)
    var shifted = hdr
    shifted.timestamp += offset
    shifted.timestampDiff += offset
    let packet = encodeHeader(shifted) & data.substr(UtpHeaderSize)
    result = udp.trySendToAddr(sock, packet, ip, port)
  else:
    result = udp.trySendToAddr(sock, data, ip, port)
  if not result:
    inc failed
    return
  case hdr.packetType
  of StData:
    inc dataSends
    if hdr.seqNr in seen[index]:
      inc repeats
      if index == 0 and hdr.seqNr in lost:
        lost.excl(hdr.seqNr)
        repairUs = (getMonoTime() - firstDrop).inMicroseconds
    seen[index].incl(hdr.seqNr)
  of StState:
    inc stateSends
    if hdr.extension == 1: inc sackFrames
  else: discard

include cps/bittorrent/utp_stream

const
  Bytes = 8 * 1024 * 1024
  Chunk = 16 * 1024
type Progress = ref object
  bytes: int

proc localManager(): UtpManager =
  result = newUtpManager(route = NetworkRoute(bindAddress: "127.0.0.1"))
  result.start()

proc payload(seed: int): string =
  result = newString(Bytes)
  for i in 0 ..< Bytes:
    result[i] = char((seed + i * 17 + i div 257) and 255)

proc produce(output: UtpStream, source: string): CpsVoidFuture {.cps.} =
  var offset = 0
  while offset < source.len:
    await output.write(source.substr(offset, offset + Chunk - 1))
    offset += Chunk

proc consume(input: UtpStream, expected: string,
             own, other: Progress): CpsFuture[int] {.cps.} =
  var received = newStringOfCap(expected.len)
  while received.len < expected.len:
    let part = await input.read(Chunk)
    doAssert part.len > 0
    received.add(part)
    own.bytes = received.len
  doAssert received == expected
  return other.bytes

proc measure(): CpsFuture[bool] {.cps.} =
  let server = localManager()
  let a = localManager()
  let b = localManager()
  firstSenderFd = a.udpSock.fd.int
  let acceptA = server.utpAccept()
  let outA = await a.utpConnect("127.0.0.1", server.port)
  let inA = await acceptA
  let acceptB = server.utpAccept()
  let outB = await b.utpConnect("127.0.0.1", server.port)
  let inB = await acceptB
  let sourceA = payload(1)
  let sourceB = payload(2)
  let progressA = Progress()
  let progressB = Progress()
  stateSends = 0
  let started = getMonoTime()
  let cpu = cpuTime()
  let writeA = produce(outA, sourceA)
  let writeB = produce(outB, sourceB)
  let readA = consume(inA, sourceA, progressA, progressB)
  let readB = consume(inB, sourceB, progressB, progressA)
  let atA = await readA
  let atB = await readB
  await writeA
  await writeB
  let cpuMs = int((cpuTime() - cpu) * 1000)
  let elapsed = (getMonoTime() - started).inMilliseconds
  doAssert dataSends > 0 and stateSends > 0
  if dropped != dropCount or lost != {}:
    raise newException(ValueError, "requested loss was not applied and repaired in full")
  echo "bytes=", 2 * Bytes, " elapsed_ms=", elapsed, " cpu_ms=", cpuMs,
    " rcvbuf=", server.udpSock.fd.getSockOptInt(SOL_SOCKET, SO_RCVBUF),
    " data=", dataSends, " state=", stateSends, " repeated_data=", repeats,
    " blocked_sends=", failed, " other_at_first_pct=", min(atA, atB) * 100 div Bytes,
    " dropped=", dropped, " sack_frames=", sackFrames, " repair_us=", repairUs,
    " clock_us=", clockUs, " cwnd_a=", outA.sock.maxWindow, " cwnd_b=", outB.sock.maxWindow
  outA.close()
  outB.close()
  inA.close()
  inB.close()
  a.close()
  b.close()
  server.close()
  return true

if paramCount() != 0:
  if paramCount() notin 2 .. 3: quit("usage: utp_burst [START_KIB PACKETS [CLOCK_US]]", 2)
  let startKiB = parseInt(paramStr(1))
  dropCount = parseInt(paramStr(2))
  if startKiB notin 0 ..< Bytes div 1024 or dropCount < 0:
    quit("invalid drop offset or packet count", 2)
  startByte = startKiB * 1024
  if paramCount() == 3:
    let skew = parseInt(paramStr(3))
    if skew < low(int32) or skew > high(int32): quit("clock offset must fit in int32", 2)
    clockUs = int32(skew)
doAssert runCps(withTimeout(measure(), 30_000))
