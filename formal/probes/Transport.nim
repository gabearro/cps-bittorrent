## In-memory uTP endpoints. Intercept only the outbound datagram boundary of
## the accepting manager. Even the placeholder UDP handle is marked closed.
from cps/io/udp import UdpSocket
from std/nativesockets import Domain, AF_INET
from std/algorithm import sort

var captured {.threadvar.}: seq[string]

proc trySendToAddr(sock: UdpSocket, data: string, ip: string, port: int,
                   domain: Domain = AF_INET): bool =
  captured.add(data)
  true

include cps/bittorrent/utp_stream

proc csv(ids: seq[int]): string =
  if ids.len == 0: "-" else: ids.join(",")

proc runs(data: string): string =
  var i = 0
  while i < data.len:
    var j = i + 1
    while j < data.len and data[j] == data[i]: inc j
    if i != 0: result.add(",")
    result.add($ord(data[i]) & "x" & $(j - i))
    i = j
  if data.len == 0: result = "-"

proc selective(report: UtpPacket): string =
  var seqs: seq[int]
  for e in report.extensions:
    if e.kind != UtpSelectiveAck: continue
    for i, octet in e.data:
      for bit in 0 .. 7:
        if (ord(octet) and (1 shl bit)) != 0:
          seqs.add(int(report.header.ackNr + uint16(2 + i * 8 + bit)))
  csv(seqs)

proc opening(events: openArray[string]): string =
  let mgr = UtpManager(udpSock: UdpSocket(closed: true), receiveLimit: 4096,
                       connections: initConcurrentTable[string, UtpStream](),
                       acceptBacklog: initDeque[UtpStream]())
  defer:
    mgr.connections.clear()
    mgr.routing.clear()
    captured.setLen(0)
  var pending: BurstAck
  template deliverToManager(packet: string) =
    mgr.dispatchPacket(packet, "192.0.2.1", 5001, pending)
    pending.flush()
  let dial = newUtpSocket(1)
  let syn = dial.makeSynPacket()
  deliverToManager(syn)
  let initial = captured.pop()
  let stream = mgr.acceptBacklog.popFirst()
  var packets: seq[string]
  for event in events:
    case event
    of "STATE":
      discard dial.processIncoming(initial)
    of "RESYN":
      # Lose the first reply. Retry the original SYN on the same route.
      deliverToManager(syn)
      discard dial.processIncoming(captured.pop())
    of "WRITE":
      let fut = stream.write($char(packets.len + 1))
      doAssert fut.finished and not fut.hasError
      packets.add(captured.pop())
    else:
      let data = packets[parseInt(event[1 .. ^1]) - 1]
      let res = dial.processIncoming(data, bufferPayload = true)
      if res.response.len > 0: deliverToManager(res.response)
  "data=" & runs(dial.takeReceived(high(int))) & " acked=" & $stream.sock.bytesAcked

proc replay(line: string): string =
  let words = line.splitWhitespace()
  let kind = words[0]
  if kind == "open": return opening(words.toOpenArray(1, words.high))
  let rx = newUtpSocket(10, receiveLimit = if kind == "window": 1500 else: 4096)
  let tx = newUtpSocket(0)
  tx.seqNr = parseInt(words[1]).uint16
  discard rx.processIncoming(tx.processIncoming(rx.makeSynPacket()).response)
  var packets, reports: seq[string]
  var repairs: seq[int]
  for size in words[2].split(','):
    let n = parseInt(size)
    doAssert n <= tx.sendWindowAvailable()
    packets.add(tx.makeDataPacket(repeat(char(packets.len + 1), n)))
  var fin = ""
  for event in words.toOpenArray(3, words.high):
    case event[0]
    of 'D', 'F':
      if event == "FIN" and fin.len == 0: fin = tx.makeFinPacket()
      let data = if event == "FIN": fin else: packets[parseInt(event[1 .. ^1]) - 1]
      reports.add(rx.processIncoming(data, bufferPayload = true).response)
    of 'R':
      discard rx.takeReceived(high(int))
      reports.add(rx.windowUpdate())
    of 'A':
      let n = parseInt(event[1 .. ^1])
      var report = decodePacket(reports[n - 1])
      # Preserve emission chronology without sleeping. A replay has the
      # identical timestamp, even if a newer report arrived before it.
      report.header.timestamp = uint32(1_000_000 + n * 1000)
      let response = tx.processIncoming(encodePacket(report)).response
      if response.len > 0: repairs.add(ord(decodePacket(response).payload[0]))
      for packet in tx.takeFastRetransmits():
        repairs.add(ord(decodePacket(packet).payload[0]))
    else: raise newException(ValueError, "unknown uTP action " & event)
  if kind == "rx":
    let last = decodePacket(reports[^1])
    let free = last.header.windowSize
    return "data=" & runs(rx.takeReceived(high(int))) & " ack=" & $last.header.ackNr &
      " sack=" & selective(last) & " free=" & $free & " eof=" & $int(rx.state == usDestroyed)
  result = "acked=" & $tx.bytesAcked & " flight=" & $tx.curWindow
  if kind == "window":
    result.add(" window=" & $tx.wndSize & " sendable=" & $tx.sendWindowAvailable())
  else:
    repairs.sort()
    result.add(" repair=" & csv(repairs))

for line in stdin.lines:
  echo replay(line)
