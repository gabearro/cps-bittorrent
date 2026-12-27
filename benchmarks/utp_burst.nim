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
## --requests WINDOW_BYTES MIB_PER_WRITER READER_MS also sends short
## requests in the reverse direction. Zero leaves the receive window
## unchanged. Loss and clock arguments can follow these three numbers.
import std/[monotimes, os, strutils, times]
from std/posix import SO_RCVBUF
import cps/io/[udp, timeouts]
import cps/bittorrent/utp

const
  Request = repeat('R', 17)
  BlockSize = 16 * 1024
  Usage = "usage: utp_burst [--requests WINDOW_BYTES MIB_PER_WRITER READER_MS] [START_KIB PACKETS [CLOCK_US]]"

let
  requests = paramCount() > 0 and paramStr(1) == "--requests"
  prefix = if requests: 4 else: 0
if paramCount() - prefix notin [0, 2, 3]: quit(Usage, 2)
let
  windowBytes = if requests: parseInt(paramStr(2)) else: 0
  sizeMiB = if requests: parseInt(paramStr(3)) else: 8
  readerMs = if requests: parseInt(paramStr(4)) else: 0
if windowBytes notin 0 .. 16 * 1024 * 1024 or sizeMiB notin 1 .. 8 or readerMs notin 0 .. 20:
  quit("invalid window, transfer size or reader delay", 2)
let
  Bytes = sizeMiB * 1024 * 1024
  Chunk = if requests: BlockSize + 13 else: BlockSize

var firstSenderFd, readerFd, requestPackets, tinyData: int
var seen: array[2, set[uint16]]
var dataSends, stateSends, repeats, failed: int
var startByte, dropCount, payloadA, dropped, sackFrames: int
var clockUs: int32
var lost: set[uint16]
var firstDrop: MonoTime
var repairUs: int64

# Count successful sends in this benchmark only. The local four-argument
# overload forwards to the real UDP socket and leaves the adapter unchanged.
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
  if sock.fd.int == readerFd and hdr.packetType in {StState, StData} and
      (clockUs != 0 or windowBytes > 0):
    # Keep both the receiver's request and ACK headers consistent.
    # Preserve the extension bytes and never increase the real window.
    let offset = cast[uint32](clockUs)
    var shifted = hdr
    shifted.timestamp += offset
    shifted.timestampDiff += offset
    if windowBytes > 0: shifted.windowSize = min(shifted.windowSize, windowBytes.uint32)
    let packet = encodeHeader(shifted) & data.substr(UtpHeaderSize)
    result = udp.trySendToAddr(sock, packet, ip, port)
  else:
    result = udp.trySendToAddr(sock, data, ip, port)
  if not result:
    inc failed
    return
  case hdr.packetType
  of StData:
    if sock.fd.int == readerFd:
      inc requestPackets
      return
    inc dataSends
    if data.len - UtpHeaderSize < 150: inc tinyData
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
  var credit = 0
  while offset < source.len:
    if requests:
      # A stream read can contain part of one request or several at once.
      while credit < Request.len:
        let part = await output.read(512)
        doAssert part.len > 0 and part == repeat('R', part.len)
        credit += part.len
      credit -= Request.len
    await output.write(source.substr(offset, offset + Chunk - 1))
    offset += Chunk
  doAssert credit == 0

proc consume(input: UtpStream, expected: string,
             own, other: Progress): CpsFuture[int] {.cps.} =
  var received = newStringOfCap(expected.len)
  var requested, nextDelay: int
  while received.len < expected.len:
    if requests:
      while requested < expected.len and requested <= received.len + 8 * Chunk:
        await input.write(Request)
        requested += Chunk
      if readerMs > 0 and received.len >= nextDelay:
        await cpsSleep(readerMs)
        nextDelay += BlockSize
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
  readerFd = server.udpSock.fd.int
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
  doAssert (requestPackets > 0) == requests
  if dropped != dropCount or lost != {}:
    raise newException(ValueError, "requested loss was not applied and repaired in full")
  echo "bytes=", 2 * Bytes, " elapsed_ms=", elapsed, " cpu_ms=", cpuMs,
    " rcvbuf=", server.udpSock.fd.getSockOptInt(SOL_SOCKET, SO_RCVBUF),
    " data=", dataSends, " state=", stateSends, " repeated_data=", repeats,
    " blocked_sends=", failed, " other_at_first_pct=", min(atA, atB) * 100 div Bytes,
    " dropped=", dropped, " sack_frames=", sackFrames, " repair_us=", repairUs,
    " clock_us=", clockUs, " cwnd_a=", outA.sock.maxWindow, " cwnd_b=", outB.sock.maxWindow,
    " request_packets=", requestPackets, " tiny_data=", tinyData, " window_bytes=", windowBytes,
    " reader_ms=", readerMs
  outA.close()
  outB.close()
  inA.close()
  inB.close()
  a.close()
  b.close()
  server.close()
  return true

if paramCount() > prefix:
  let startKiB = parseInt(paramStr(prefix + 1))
  dropCount = parseInt(paramStr(prefix + 2))
  if startKiB notin 0 ..< Bytes div 1024 or dropCount < 0:
    quit("invalid drop offset or packet count", 2)
  startByte = startKiB * 1024
  if paramCount() == prefix + 3:
    let skew = parseInt(paramStr(prefix + 3))
    if skew < low(int32) or skew > high(int32): quit("clock offset must fit in int32", 2)
    clockUs = int32(skew)
doAssert runCps(withTimeout(measure(), 30_000))
