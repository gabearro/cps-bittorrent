## Drop the initial STATE at the datagram boundary of a real accepting
## manager. The completed writer can hand off to its closing route before
## the initiator retries. No sockets or wall-clock sleeps are needed.
from cps/io/udp import UdpSocket
from std/nativesockets import Domain, AF_INET

var outbound {.threadvar.}: seq[string]

proc trySendToAddr(sock: UdpSocket, data: string, ip: string, port: int,
                   domain: Domain = AF_INET): bool =
  outbound.add(data)
  true

include cps/bittorrent/utp_stream

proc replay(line: string): string =
  let words = line.splitWhitespace()
  let start = parseUInt(words[0]).uint16
  let count = parseInt(words[1])
  let action = words[2]
  let mgr = UtpManager(udpSock: UdpSocket(closed: true), receiveLimit: 4096,
                       reactorLoop: getEventLoop(),
                       connections: initConcurrentTable[string, UtpStream](),
                       acceptBacklog: initDeque[UtpStream]())
  defer:
    mgr.clearClosing()
    mgr.connections.clear()
    mgr.routing.clear()
    mgr.acceptBacklog.clear()
    outbound.setLen(0)
  var pending: BurstAck
  template send(packet: string) =
    mgr.dispatchPacket(packet, "192.0.2.1", 5001, pending)
    pending.flush()

  let dial = newUtpSocket(start)
  dial.seqNr = start
  let syn = dial.makeSynPacket()
  send(syn)
  let first = outbound.pop()
  let accepted = mgr.acceptBacklog.popFirst()
  var sent: seq[string]
  for i in 1 .. count:
    let write = accepted.write($i)
    doAssert write.finished and not write.hasError
    sent.add(outbound.pop())
  if action == "before": send(syn)
  accepted.close()
  let fin = outbound.pop()
  doAssert decodeHeader(fin).packetType == StFin
  if action in ["new-time", "new-seq"]:
    var changed = decodeHeader(syn)
    if action == "new-time": inc changed.timestamp
    else: changed.seqNr += 1'u16
    send(encodeHeader(changed))
    return "accepts=" & $(1 + mgr.acceptBacklog.len) & " retained=" & $mgr.closing.len
  if action in ["after", "twice"]: send(syn)
  if action == "twice": send(syn)
  if action == "reply":
    discard dial.processIncoming(first)
  elif outbound.len > 0:
    discard dial.processIncoming(outbound.pop())
  for word in words[3 .. ^1]:
    let packet = if word == "FIN": fin else: sent[parseInt(word[1 .. ^1]) - 1]
    let response = dial.processIncoming(packet, bufferPayload = true).response
    if response.len > 0: send(response)
  "accepts=" & $(1 + mgr.acceptBacklog.len) & " bytes=" & dial.takeReceived(high(int)) &
    " eof=" & $int(dial.state == usDestroyed) & " retained=" & $mgr.closing.len

for line in stdin.lines:
  echo replay(line)
