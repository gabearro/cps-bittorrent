## uTP stream adapter.
##
## Wraps the low-level uTP protocol state machine (utp.nim) into an
## AsyncStream, integrated with the CPS event loop via a shared UDP socket.
## UtpManager multiplexes multiple uTP connections over a single UDP port.

import std/[nativesockets, strutils, times, monotimes, deques, atomics, tables]
from std/posix import IPV6_V6ONLY, SO_RCVBUF
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/udp
import cps/private/platform
import cps/private/concurrent_table
import utp
import network_route
from utils import unmapIpv4, canonicalizeIpv6, btRand

const
  UtpMaxPayload* = MaxPacketSize - UtpHeaderSize  ## Max data bytes per uTP packet
  UtpConnectTimeoutMs* = 3000  ## Default uTP connect timeout
  UtpAcceptBacklogSize* = 16   ## Max pending connections queued before accept
  ReceiveBurstPackets = 64      # Give command pipes and timers a turn under sustained DATA
  MaxBurstUs = 2000             # Also yield when individual socket operations are slow
  CloseGraceMs = 10_000         # Absolute limit, even with live zero-window updates
  MaxClosingRoutes = 64
  MaxClosingBytes = 4 * 1024 * 1024
  HasBurstEnd = compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil))
  RouteGraceMs = 600            # Bound a shared listener's wait for the first handshake
  RouteCheckMs = 20
  # With unsolicited connections off, a SYN can beat its BEP 55 CONNECT.
  # Keep only a bounded number of headers, never a socket, stream or timer.
  MaxEarlySyns = 512
  MaxIntroductions = 512
  MaxSynBytes = 128
  SynRetentionSec = 30.0
  # A ready writer may run twice per I/O poll. Keep a single sender from
  # overrunning a loopback receiver after a large window update.
  SendBurstPackets = when declared(onRecvBurst): ReceiveBurstPackets div 2 else: 64

type
  UtpEndpoint = (string, int)
  EarlySyn = tuple[packet: string, received: float]
  Introduction = tuple[swarm: array[20, byte], since, until: float]

  UtpIncomingWins* = object of AsyncIoError
    ## Crossed SYNs elected the peer's stream, which will arrive via utpAccept.

  UtpStream* = ref object of AsyncStream
    manager: UtpManager
    sock: UtpSocket
    remoteIp*: string
    remotePort*: int
    incomingSynAt*: float     ## First accepted SYN, before backlog and shared listener routing
    introducedSwarms*: seq[array[20, byte]] ## Only these wire hashes may route a restricted SYN.
    readWaiter: CpsFuture[string]
    readWaiterSize: int
    connectWaiter: CpsFuture[UtpStream]
    routeUntil: float          # Fresh inbound SYN, before the first reply
    crossedBy: UtpStream       # Winning inbound whose torrent is still unknown
    routeGraceMs: int          # One bounded wait per outbound dial
    writeWaiter: CpsVoidFuture
    writeScheduled: bool
    writePending: string       ## Unsent data waiting for window space
    writeOffset: int           ## Offset into writePending

  ClosingRoute = ref object
    # No stream, callbacks, pending writes or reader buffers survive local close.
    sock: UtpSocket
    ip: string
    port, charge, retryMs, retries: int
    expires, nextFin: MonoTime

  UtpManager* = ref object
    route*: NetworkRoute
    sharedListener*: bool      ## Set before accepting streams for multiple torrents.
    udpSock*: UdpSocket
    port*: int                                    ## Local UDP port (for advertising in extension handshake)
    domain: Domain                                ## Socket domain (AF_INET or AF_INET6)
    connections: ConcurrentTable[string, UtpStream]  ## Key: "connId:ip:port" (thread-safe)
    closing: Table[string, ClosingRoute]  # Reactor-only terminal DATA and FIN retries
    closingBytes: int
    routing: Table[(string, int), UtpStream] # Latest pending inbound per endpoint, reactor only
    introductionsOnly: bool
    nextIntroductionSweep: float
    earlySyns: Table[UtpEndpoint, EarlySyn]
    synOrder: Deque[tuple[key: UtpEndpoint, received: float]]
    introductions: OrderedTable[UtpEndpoint, seq[Introduction]]
    nextConnId: Atomic[uint16]  ## Atomic for thread-safe allocation from CPS workers
    closed*: bool
    acceptWaiter: CpsFuture[UtpStream]  ## Single accept waiter (one accept loop)
    acceptBacklog: Deque[UtpStream]     ## Pending connections awaiting accept (capped)
    reactorLoop: EventLoop              ## Owning event loop (set in start)
    receiveLimit: int                   ## Per-stream unread + reordered payload limit
    writeTick: int64
    writeStart: MonoTime
    writePackets: int
    writers: Deque[UtpStream]           # At most one entry per ready stream.
    drainingWrites: bool

proc roundTripMs*(stream: UtpStream): float =
  ## Read the transport's smoothed RTT on the owning reactor. Zero means
  ## that no timed acknowledgment is available yet.
  if stream != nil and not stream.closed and stream.sock != nil:
    result = max(0, stream.sock.rtt).float / 1000.0

# Forward declarations for AsyncStream vtable
proc utpStreamRead(s: AsyncStream, size: int): CpsFuture[string]
proc utpStreamWrite(s: AsyncStream, data: string): CpsVoidFuture
proc utpStreamClose(s: AsyncStream)
## Retire the route immediately, discarding any queued final retransmissions.
proc abort*(stream: UtpStream)

# ============================================================
# Debug logging (compile with -d:utpDebug to enable)
# ============================================================

const utpDebug* {.booldefine.} = false

proc utpLog*(msg: string) {.inline.} =
  ## Emit a diagnostic message for the uTP connection.
  when utpDebug:
    echo "[uTP] ", msg

template traceUtp(msg: untyped) =
  # A disabled proc still formats all its arguments. Keep the public
  # logger callable, but compile its hot-path inputs out entirely.
  when utpDebug:
    utpLog(msg)

proc pktTypeName(t: uint8): string =
  case t
  of StData: "DATA"
  of StFin: "FIN"
  of StState: "STATE"
  of StReset: "RESET"
  of StSyn: "SYN"
  else: "UNK(" & $t & ")"

# ============================================================
# Helpers
# ============================================================

proc extractAddr(srcAddr: Sockaddr_storage, addrLen: SockLen): (string, int) =
  ## Extract IP string and port from a sockaddr.
  ## Normalizes IPv4-mapped IPv6 addresses (::ffff:x.x.x.x → x.x.x.x)
  ## so connection keys match regardless of socket domain.
  let family = srcAddr.ss_family.cint
  if family == toInt(AF_INET) and addrLen.int >= sizeof(Sockaddr_in):
    return udp.extractEndpoint(cast[ptr SockAddr](unsafeAddr srcAddr), addrLen)
  if family != toInt(AF_INET6) or addrLen.int < sizeof(Sockaddr_in6):
    return ("", 0)
  let addr6 = cast[ptr Sockaddr_in6](unsafeAddr srcAddr)
  if addr6.sin6_scope_id == 0:
    let (ip, port) = udp.extractEndpoint(cast[ptr SockAddr](unsafeAddr srcAddr), addrLen)
    return (unmapIpv4(ip), port)
  # Retain interface zones for scoped IPv6. inet_ntop omits the scope.
  var host = newString(256)
  var portStr = newString(32)
  let rc = getnameinfo(cast[ptr SockAddr](unsafeAddr srcAddr), addrLen,
                       cstring(host), 256.SockLen,
                       cstring(portStr), 32.SockLen,
                       (NI_NUMERICHOST or NI_NUMERICSERV).cint)
  if rc != 0:
    return ("", 0)
  host.setLen(host.cstring.len)
  portStr.setLen(portStr.cstring.len)
  result = (unmapIpv4(host), parseInt(portStr))

type LastSender = object
  address: Sockaddr_storage
  size: SockLen
  endpoint: UtpEndpoint

proc identify(sender: var LastSender, address: Sockaddr_storage, size: SockLen): bool =
  # Adjacent packets commonly share a sender. Reuse only the numeric
  # conversion, never a stream or route. Check the entire supplied address
  # including family, port and scope before reusing its endpoint.
  if size.int notin 1 .. sizeof(address): return false
  if sender.size == size and equalMem(addr sender.address, unsafeAddr address, size.int):
    return true
  sender.size = 0
  sender.endpoint = extractAddr(address, size)
  if sender.endpoint[0].len == 0: return false
  # Scoped names can change with the local interface list.
  if address.ss_family.cint != toInt(AF_INET6) or
      cast[ptr Sockaddr_in6](unsafeAddr address).sin6_scope_id == 0:
    sender.address = address
    sender.size = size
  true

proc newUtpStream*(mgr: UtpManager, sock: UtpSocket, ip: string, port: int): UtpStream =
  ## Create a new uTP stream.
  result = UtpStream(
    manager: mgr,
    sock: sock,
    remoteIp: ip,
    remotePort: port
  )
  result.readProc = utpStreamRead
  result.writeProc = utpStreamWrite
  result.closeProc = utpStreamClose

var lastManagerBase: Atomic[uint16]

proc newManagerBase(): uint16 =
  # A restarted listener can get the previous socket's delayed STATE.
  # Pick a new random ID pair even for managers created on different
  # workers in the same clock tick. The hot dial path stays per manager.
  var previous = lastManagerBase.load(moRelaxed)
  while true:
    result = uint16((1 + btRand(32767)) * 2)
    if result != previous and lastManagerBase.compareExchange(previous, result, moRelaxed, moRelaxed):
      return

proc allocConnId(mgr: UtpManager): uint16 =
  # Receive and send IDs differ by one. Keep zero available for a
  # crossed inbound SYN with ID 65535, which wins the wire tie-break.
  while true:
    result = mgr.nextConnId.fetchAdd(2, moRelaxed)
    if result != 0: break

proc sendPacket(mgr: UtpManager, data: string, ip: string, port: int) =
  ## The runtime maps IPv4 directly into the dual-stack socket address.
  try:
    let ok = mgr.udpSock.trySendToAddr(data, ip, port)
    if not ok:
      traceUtp("SEND EAGAIN to " & ip & ":" & $port & " len=" & $data.len)
  except CatchableError as e:
    traceUtp("SEND ERROR to " & ip & ":" & $port & " len=" & $data.len & " err=" & e.msg)

proc dispatchDeferred(mgr: UtpManager, cb: proc() {.closure.}) {.inline.} =
  if mgr != nil and mgr.reactorLoop != nil:
    mgr.reactorLoop.scheduleCallback(cb)
  else:
    cb()

proc ensureOnReactor(mgr: UtpManager, cb: proc() {.closure.}) {.inline.} =
  ## Run cb on the event loop thread.  If already on the reactor (or
  ## single-threaded), runs inline.  Otherwise, posts to cross-thread queue.
  if mgr == nil or mgr.reactorLoop == nil:
    cb()
  elif mgr.reactorLoop.shouldProxyToReactor():
    let cbCopy = cb
    mgr.reactorLoop.postToEventLoop(proc() {.closure, gcsafe.} =
      {.cast(gcsafe).}:
        cbCopy()
    )
  else:
    cb()  # Already on reactor thread

proc utpConnKey*(connId: uint16, ip: string, port: int): string =
  ## Composite key for connection table: (connectionId, remoteIp, remotePort).
  result = newStringOfCap(ip.len + 12)
  result.addInt(int(connId))
  result.add(':')
  result.add(ip)
  result.add(':')
  result.addInt(port)

proc removeConnection(mgr: UtpManager, connId: uint16, ip: string, port: int) {.inline.} =
  if mgr != nil:
    let key = utpConnKey(connId, ip, port)
    mgr.connections.del(key)

proc setIncomingPeersEnabled*(mgr: UtpManager, enabled: bool) =
  ## A disabled listener still carries outbound traffic and negotiated
  ## introductions. The owner of a shared manager sets this once per change.
  if mgr == nil: return
  mgr.ensureOnReactor(proc() =
    if mgr.closed or mgr.introductionsOnly == not enabled: return
    mgr.introductionsOnly = not enabled
    mgr.earlySyns.clear()
    mgr.synOrder.clear()
    mgr.introductions.clear()
  )

proc makeRoom[T](entries: var OrderedTable[UtpEndpoint, T], limit: int) =
  if entries.len < limit: return
  var oldest: UtpEndpoint
  for key in entries.keys:
    oldest = key
    break
  entries.del(oldest)

proc permittedSwarms(mgr: UtpManager, key: UtpEndpoint, received: float): seq[array[20, byte]] =
  if key in mgr.introductions:
    for grant in mgr.introductions[key]:
      if received >= grant.since and received < grant.until:
        result.add(grant.swarm)

proc forgetOldestSyn(mgr: UtpManager) =
  # A newer request from the same endpoint may already own the slot.
  # Evict in constant time even under a burst of unrelated SYNs.
  let old = mgr.synOrder.popFirst()
  if old.key in mgr.earlySyns and mgr.earlySyns[old.key].received == old.received:
    mgr.earlySyns.del(old.key)

proc expireIntroductions(mgr: UtpManager, now: float) =
  if now < mgr.nextIntroductionSweep: return
  mgr.nextIntroductionSweep = now + 2.0
  while mgr.synOrder.len != 0 and now - mgr.synOrder.peekFirst().received >= SynRetentionSec:
    mgr.forgetOldestSyn()
  var expired: seq[UtpEndpoint]
  for key, grants in mgr.introductions.mpairs:
    for i in countdown(grants.high, 0):
      if now >= grants[i].until: grants.del(i)
    if grants.len == 0: expired.add(key)
  for key in expired: mgr.introductions.del(key)

# ============================================================
# Packet dispatch
# ============================================================

proc awaitingRoute(stream: UtpStream): bool {.inline.} =
  let winner = stream.crossedBy
  if winner == nil: return false
  if winner.routeUntil > 0 and
      epochTime() < winner.incomingSynAt + stream.routeGraceMs.float / 1000:
    return true
  # A further SYN cannot keep postponing the same dial.
  stream.crossedBy = nil
  stream.routeGraceMs = 0

proc wakeConnectWaiter(stream: UtpStream) =
  if stream.connectWaiter != nil:
    # A peer can answer our previous SYN while its winning inbound is
    # still being routed. Process packets normally and delay handoff so
    # the matching torrent can retire its dial first.
    if stream.awaitingRoute():
      discard getEventLoop().registerTimer(RouteCheckMs, proc() = stream.wakeConnectWaiter())
      return
    let cw = stream.connectWaiter
    stream.connectWaiter = nil
    dispatchDeferred(stream.manager, proc() =
      if stream.sock.state == usConnected and not stream.closed:
        cw.complete(stream)
      else:
        cw.fail(newException(AsyncIoError, "uTP closed during connect"))
    )

proc failConnectWaiter(stream: UtpStream, msg: string, incomingWins = false) =
  stream.crossedBy = nil
  if stream.connectWaiter != nil:
    let cw = stream.connectWaiter
    stream.connectWaiter = nil
    dispatchDeferred(stream.manager, proc() =
      if incomingWins: cw.fail(newException(UtpIncomingWins, msg))
      else: cw.fail(newException(AsyncIoError, msg))
    )

proc wakeReadWaiterEof(stream: UtpStream) =
  if stream.readWaiter != nil:
    let rw = stream.readWaiter
    stream.readWaiter = nil
    stream.readWaiterSize = 0
    dispatchDeferred(stream.manager, proc() =
      rw.complete("")
    )

proc failReadWaiter(stream: UtpStream, msg: string) =
  if stream.readWaiter != nil:
    let rw = stream.readWaiter
    stream.readWaiter = nil
    stream.readWaiterSize = 0
    dispatchDeferred(stream.manager, proc() =
      rw.fail(newException(AsyncIoError, msg))
    )

proc failWriteWaiter(stream: UtpStream, msg: string) =
  if stream.writeWaiter != nil:
    let ww = stream.writeWaiter
    stream.writeWaiter = nil
    stream.writePending = ""
    stream.writeOffset = 0
    dispatchDeferred(stream.manager, proc() =
      ww.fail(newException(AsyncIoError, msg))
    )

proc deliverRead(stream: UtpStream, fut: CpsFuture[string], size: int, deferWake: bool) =
  # Reserve the waiter before consuming bytes. A cancelled read must not
  # discard data, including the last bytes delivered together with FIN.
  when declared(tryClaimHandoff):
    if not fut.tryClaimHandoff(): return
  else:
    if fut.finished: return
  var buf = stream.sock.takeReceived(size)
  let update = stream.sock.windowUpdate()
  if update.len > 0:
    stream.manager.sendPacket(update, stream.remoteIp, stream.remotePort)
  template finish() =
    when declared(completeHandoff):
      fut.completeHandoff(move(buf))
    else:
      fut.complete(move(buf))
  if deferWake:
    dispatchDeferred(stream.manager, proc() = finish())
  else:
    finish()

proc finishRouting(stream: UtpStream) =
  if stream.routeUntil == 0: return
  stream.routeUntil = 0
  let endpoint = (stream.remoteIp, stream.remotePort)
  if stream.manager.routing.getOrDefault(endpoint) == stream:
    stream.manager.routing.del(endpoint)

proc teardownStream(stream: UtpStream, reason: string, remoteFin = false) =
  # A remote FIN ends the transport. Leave the local AsyncStream readable
  # so its caller can drain buffered bytes and then observe EOF.
  stream.finishRouting()
  if not remoteFin: stream.closed = true
  stream.failConnectWaiter(reason)
  if stream.sock.state == usReset:
    stream.failReadWaiter(reason)
  else:
    stream.wakeReadWaiterEof()
  stream.failWriteWaiter(reason)

proc writeBudgetAvailable(mgr: UtpManager): bool {.inline.} =
  # A completed write may run its caller's next write inline. Share one
  # allowance across all streams on this socket until the loop polls again.
  if mgr.reactorLoop == nil or mgr.writeTick != mgr.reactorLoop.stats.tickCount or
      mgr.writePackets == 0: return true
  mgr.writePackets < SendBurstPackets and
    (getMonoTime() - mgr.writeStart).inMicroseconds < MaxBurstUs

proc nextChunk(sock: UtpSocket, remaining: int): int {.inline.} =
  # Avoid splitting an unfinished write to fill a sliver of the congestion
  # or receive window. Wait for an ACK only when DATA is in flight.
  # Never delay a write that fits, a final tail or a lone small window.
  let available = sock.sendWindowAvailable()
  if available < MinPacketSize and available < remaining and sock.curWindow > 0:
    return 0
  min(min(UtpMaxPayload, available), remaining)

proc sendBurst(stream: UtpStream, data: string, offset: int): int =
  let mgr = stream.manager
  result = offset
  while result < data.len and mgr.writeBudgetAvailable():
    let chunkLen = stream.sock.nextChunk(data.len - result)
    if chunkLen <= 0: break
    if mgr.reactorLoop != nil:
      if mgr.writePackets == 0 or mgr.writeTick != mgr.reactorLoop.stats.tickCount:
        mgr.writeTick = mgr.reactorLoop.stats.tickCount
        mgr.writeStart = getMonoTime()
        mgr.writePackets = 0
      inc mgr.writePackets
    stream.sock.queueDataPacket(data.toOpenArray(result, result + chunkLen - 1))
    mgr.sendPacket(stream.sock.outBuffer.peekLast().data, stream.remoteIp, stream.remotePort)
    result += chunkLen

proc schedulePendingWrite(stream: UtpStream)

proc resumePendingWrite(stream: UtpStream) =
  stream.writeScheduled = false
  if stream.writeWaiter == nil or stream.closed: return
  stream.writeOffset = stream.sendBurst(stream.writePending, stream.writeOffset)
  if stream.writeOffset < stream.writePending.len:
    stream.schedulePendingWrite()
    return
  let ww = stream.writeWaiter
  stream.writeWaiter = nil
  stream.writePending = ""
  stream.writeOffset = 0
  dispatchDeferred(stream.manager, proc() =
    ww.complete()
  )

proc scheduleWriters(mgr: UtpManager) =
  # Rotate partially served writers to the tail. Keep a single callback
  # armed even when hundreds of peers become writable in one UDP drain.
  if mgr.drainingWrites or mgr.closed: return
  mgr.drainingWrites = true
  mgr.dispatchDeferred(proc() =
    let turns = min(mgr.writers.len, SendBurstPackets)
    for i in 0 ..< turns:
      if mgr.closed or not mgr.writeBudgetAvailable(): break
      mgr.writers.popFirst().resumePendingWrite()
    mgr.drainingWrites = false
    if mgr.writers.len > 0: mgr.scheduleWriters()
  )

proc schedulePendingWrite(stream: UtpStream) =
  # Coalesce ACKs from one UDP drain into one writer callback. Leave a
  # blocked writer asleep until an ACK or a zero-window probe wakes it.
  if stream.writeWaiter == nil or stream.writeScheduled: return
  if stream.writeOffset == stream.writePending.len:
    # A final byte sent as a zero-window probe must be acknowledged first.
    if stream.sock.curWindow > 0: return
  elif stream.sock.nextChunk(stream.writePending.len - stream.writeOffset) == 0:
    return
  stream.writeScheduled = true
  stream.manager.writers.addLast(stream)
  stream.manager.scheduleWriters()

proc probeClosedWindow(stream: UtpStream) =
  # If a window update was lost, there may be no outstanding packet to
  # retransmit. Send one real pending byte under normal sequence tracking.
  # Retries use the existing timer until the receiver accepts that byte.
  let sock = stream.sock
  if stream.writeWaiter != nil and stream.writeOffset < stream.writePending.len and
      sock.state == usConnected and sock.wndSize == 0 and sock.outBuffer.len == 0 and
      epochTime() - sock.lastRecvTime >= max(1.0, sock.rto.float / 1000.0):
    sock.queueDataPacket(stream.writePending.toOpenArray(stream.writeOffset, stream.writeOffset))
    inc stream.writeOffset
    stream.manager.sendPacket(sock.outBuffer.peekLast().data, stream.remoteIp, stream.remotePort)

proc forgetClosing(mgr: UtpManager, key: string) =
  var route: ClosingRoute
  if mgr.closing.pop(key, route):
    mgr.closingBytes -= route.charge
    route.sock.outBuffer = default(Deque[OutstandingPacket])

proc clearClosing(mgr: UtpManager) =
  for route in mgr.closing.values:
    route.sock.outBuffer = default(Deque[OutstandingPacket])
  mgr.closing.clear()
  mgr.closingBytes = 0

proc retainClosing(mgr: UtpManager, key: string, stream: UtpStream): bool =
  # Include compacted deque slots and packet headers in the reservation.
  # Charge the initial size until retirement, so ACKs need no budget work.
  let sock = stream.sock
  let charge = sock.curWindow + sock.outBuffer.len * (2 * sizeof(OutstandingPacket) + 64)
  if mgr.reactorLoop == nil or mgr.closing.len >= MaxClosingRoutes or
      charge > MaxClosingBytes - mgr.closingBytes: return false
  let now = getMonoTime()
  let timeout = clamp(sock.rto, PacketLossTimeout, CloseGraceMs)
  mgr.closing[key] = ClosingRoute(sock: sock, ip: stream.remoteIp, port: stream.remotePort,
    charge: charge, retryMs: timeout, nextFin: now + initDuration(milliseconds = timeout),
    expires: now + initDuration(milliseconds = CloseGraceMs))
  mgr.closingBytes += charge
  true

proc finishPacket(mgr: UtpManager, key, data: string) =
  let route = mgr.closing.getOrDefault(key)
  if route == nil: return
  let sock = route.sock
  let res = sock.processIncoming(data)
  if res.response.len > 0: mgr.sendPacket(res.response, route.ip, route.port)
  if sock.state in {usReset, usDestroyed}:
    mgr.forgetClosing(key)
    return
  for packet in sock.takeFastRetransmits():
    mgr.sendPacket(packet, route.ip, route.port)

proc checkClosing(mgr: UtpManager) =
  if mgr.closed or mgr.closing.len == 0: return
  let now = getMonoTime()
  var done: seq[string]
  for key, route in mgr.closing:
    let sock = route.sock
    if now >= route.expires:
      if sock.outBuffer.len > 0:
        mgr.sendPacket(sock.makeResetPacket(), route.ip, route.port)
      done.add(key)
    elif sock.outBuffer.len > 0:
      # Missing DATA must precede EOF. A receiver that already has the
      # FIN will acknowledge it when the last gap closes.
      for packet in sock.checkTimeouts():
        mgr.sendPacket(packet, route.ip, route.port)
      if sock.state == usReset:
        mgr.sendPacket(sock.makeResetPacket(), route.ip, route.port)
        done.add(key)
    elif now >= route.nextFin:
      if route.retries >= MaxRetransmit:
        done.add(key)
      else:
        mgr.sendPacket(sock.makeFinPacket(), route.ip, route.port)
        inc route.retries
        route.retryMs = min(CloseGraceMs, route.retryMs * 2)
        route.nextFin = now + initDuration(milliseconds = route.retryMs)
  for key in done: mgr.forgetClosing(key)

type BurstAck = object
  stream: UtpStream
  packet: string

proc flush(ack: var BurstAck) {.inline.} =
  if ack.stream != nil:
    let s = ack.stream
    s.manager.sendPacket(ack.packet, s.remoteIp, s.remotePort)
    ack = default(BurstAck)

proc deliverAccepted(mgr: UtpManager, stream: UtpStream) =
  # Closure capture here would allocate on *every* packet if this lived
  # inside dispatchPacket. Only a new SYN with an acceptor needs it.
  let waiter = mgr.acceptWaiter
  mgr.acceptWaiter = nil
  mgr.dispatchDeferred(proc() = waiter.complete(stream))

proc dispatchPacket(mgr: UtpManager, data: string, srcIp: string, srcPort: int,
                    pending: var BurstAck, originalSynAt = 0.0) =
  ## Route an incoming UDP packet to the correct UtpStream by connection ID.
  if mgr.closed or data.len < UtpHeaderSize:
    pending.flush()
    return

  let hdr = decodeHeader(data)

  traceUtp("RECV " & pktTypeName(hdr.packetType) & " connId=" & $hdr.connectionId &
    " seq=" & $hdr.seqNr & " ack=" & $hdr.ackNr &
    " wnd=" & $hdr.windowSize & " len=" & $(data.len - UtpHeaderSize) &
    " from " & srcIp & ":" & $srcPort)

  # Look up by (connectionId, srcIp, srcPort) to prevent cross-peer collision
  let connKey = utpConnKey(hdr.connectionId, srcIp, srcPort)
  var stream: UtpStream
  # A SYN carries the sender's receive ID. Even when it matches one of
  # our outgoing dials, route it through simultaneous-open arbitration.
  let known = hdr.packetType != StSyn and mgr.connections.tryGet(connKey, stream)
  # Never carry a response across peers, control packets or a read that
  # might send its own window update before this burst ends.
  let ordinary = HasBurstEnd and known and stream.readWaiter == nil and
    stream.sock.canPairAck(hdr, data.len)
  if not ordinary or pending.stream != stream:
    pending.flush()
  if known:
    var res: tuple[response: string, payload: string, stateChanged: bool]
    try:
      res = stream.sock.processIncoming(data, bufferPayload = true)
    except CatchableError as e:
      pending.flush()
      traceUtp("processIncoming ERROR: " & e.msg)
      return

    traceUtp("  state=" & $stream.sock.state & " curWnd=" & $stream.sock.curWindow &
      " maxWnd=" & $stream.sock.maxWindow & " peerWnd=" & $stream.sock.wndSize &
      " ackNr=" & $stream.sock.ackNr & " seqNr=" & $stream.sock.seqNr &
      " outBuf=" & $stream.sock.outBuffer.len &
      " rcvBuf=" & $stream.sock.readableBytes)

    # Keep at most one prepared STATE. A second accepted packet replaces it
    # with a cumulative ACK sent immediately, never a third packet or timer.
    let accepted = ordinary and not res.stateChanged and res.response.len > 0 and
      stream.sock.ackNr == hdr.seqNr
    if not accepted: pending.flush()
    if accepted and pending.stream == nil:
      pending.stream = stream
      pending.packet = move(res.response)
    elif res.response.len > 0:
      if accepted: pending = default(BurstAck)
      mgr.sendPacket(res.response, srcIp, srcPort)

    # A piggybacked selective ACK can identify more than one gap. Send
    # those repairs ahead of new DATA without displacing the peer's ACK.
    for packet in stream.sock.takeFastRetransmits():
      mgr.sendPacket(packet, srcIp, srcPort)

    # ACK may have freed window space — try to send buffered write data
    stream.schedulePendingWrite()

    # Deliver received data to pending read waiter
    if stream.readWaiter != nil and stream.sock.readableBytes > 0:
      let rw = stream.readWaiter
      stream.readWaiter = nil
      let requested = stream.readWaiterSize
      stream.readWaiterSize = 0
      stream.deliverRead(rw, requested, deferWake = true)

    # Handle state transitions
    if res.stateChanged:
      if stream.sock.state == usConnected:
        stream.wakeConnectWaiter()
      elif stream.sock.state in {usDestroyed, usReset}:
        stream.teardownStream(if stream.sock.state == usReset: "uTP connection reset by peer"
                              else: "uTP connection closed",
                              remoteFin = stream.sock.state == usDestroyed)
        removeConnection(mgr, stream.sock.connectionId, stream.remoteIp, stream.remotePort)

  elif hdr.packetType != StSyn:
    if mgr.closing.len != 0: mgr.finishPacket(connKey, data)
  else:
    # Incoming connection request
    let connId = hdr.connectionId + 1
    let synKey = utpConnKey(connId, srcIp, srcPort)
    # A retransmitted SYN may be the peer's only way to recover a lost
    # STATE. Answer from the existing stream without a second accept.
    let active = mgr.connections.tryGet(synKey, stream)
    var responder: UtpSocket
    if active:
      if stream.sock.state != usConnected: return
      responder = stream.sock
    elif mgr.closing.len > 0:
      # The application can finish writing and close before the opener
      # ever receives our STATE. An exact SYN retry still belongs to the
      # retained flight. A fresh SYN can reuse the same address and ID.
      let route = mgr.closing.getOrDefault(synKey)
      if route != nil and route.sock.state == usFinSent:
        responder = route.sock
    if responder != nil:
      try:
        let reply = responder.processIncoming(data).response
        if reply.len > 0:
          mgr.sendPacket(reply, srcIp, srcPort)
          return
      except ValueError:
        return
      if active: return

    let now = epochTime()
    var synAt = if originalSynAt > 0: originalSynAt else: now
    let endpoint = (srcIp, srcPort)
    var scopes: seq[array[20, byte]]
    if mgr.introductionsOnly:
      if hdr.version != UtpVersion: return
      var first = originalSynAt == 0
      if originalSynAt == 0 and endpoint in mgr.earlySyns:
        let previous = mgr.earlySyns[endpoint]
        let old = decodeHeader(previous.packet)
        if old.connectionId == hdr.connectionId and old.seqNr == hdr.seqNr and
            now - previous.received < SynRetentionSec:
          # A retransmission must not acquire a newer request's permission.
          synAt = previous.received
          first = false
      scopes = mgr.permittedSwarms(endpoint, synAt)
      if scopes.len == 0:
        # A plain inbound attempt cannot interrupt an outbound dial, receive
        # STATE, or start a BitTorrent/MSE handshake. Retain the first copy
        # of a retransmitted SYN so it cannot inherit a later rendezvous.
        if first and data.len <= MaxSynBytes:
          if mgr.synOrder.len >= MaxEarlySyns: mgr.forgetOldestSyn()
          mgr.synOrder.addLast((endpoint, synAt))
          mgr.earlySyns[endpoint] = (data, synAt)
        return

    # Never acknowledge a new stream or retire a crossed dial unless the
    # listener can take it. Leave the SYN unanswered so a retransmission
    # can succeed once the backlog drains. Existing streams still ACK above.
    if mgr.acceptWaiter == nil and mgr.acceptBacklog.len >= UtpAcceptBacklogSize:
      return

    # Crossed SYNs must elect the same initiating stream on both sides.
    # Compare wire values first: NAT can rewrite the source port. The
    # timestamp disambiguates two initiators that chose the same ID.
    # Compare every pending SYN at this endpoint. Table iteration order
    # cannot decide which of several torrents owns the connection.
    var crossed: seq[UtpStream]
    for s in mgr.connections.snapshotValues():
      if s.remoteIp == srcIp and s.remotePort == srcPort and
         s.connectWaiter != nil and not s.connectWaiter.finished and s.sock.state == usSynSent and
         s.sock.outBuffer.len > 0:
        let local = decodeHeader(s.sock.outBuffer.peekFirst().data)
        if (local.connectionId, local.timestamp, local.seqNr, mgr.port) >
            (hdr.connectionId, hdr.timestamp, hdr.seqNr, srcPort):
          return
        crossed.add(s)

    let sock = newUtpSocket(connId, mgr.receiveLimit)
    let newStream = newUtpStream(mgr, sock, srcIp, srcPort)
    newStream.incomingSynAt = synAt
    newStream.introducedSwarms = move scopes
    mgr.connections[synKey] = newStream

    var res: tuple[response: string, payload: string, stateChanged: bool]
    try:
      res = sock.processIncoming(data, receivedAt = synAt)
    except CatchableError:
      mgr.connections.del(synKey)
      return
    if mgr.closing.len != 0: mgr.forgetClosing(synKey)
    if mgr.introductionsOnly:
      mgr.introductions.del(endpoint)
      mgr.earlySyns.del(endpoint)

    if res.response.len > 0:
      mgr.sendPacket(res.response, srcIp, srcPort)

    newStream.routeUntil = epochTime() + RouteGraceMs.float / 1000
    mgr.routing[(srcIp, srcPort)] = newStream
    if crossed.len == 1 and not mgr.sharedListener and not mgr.introductionsOnly:
      # BEP 55 simultaneous open: both sides sent SYN at the same time.
      # Cancel our outgoing attempt so it fails fast (instead of waiting for
      # the 8s timeout) and let the incoming stream proceed through the
      # normal utpAccept → handleIncomingPeer path. The handleIncomingPeer
      # race handler will detect the stale outgoing peer and replace it.
      let existingOutgoing = crossed[0]
      traceUtp("SIMULTANEOUS-OPEN: incoming SYN from " & srcIp & ":" & $srcPort &
        " cancelling outgoing connId=" & $existingOutgoing.sock.connectionId)
      existingOutgoing.sock.state = usReset
      existingOutgoing.failConnectWaiter("uTP simultaneous open — incoming wins", incomingWins = true)
      removeConnection(mgr, existingOutgoing.sock.connectionId, srcIp, srcPort)
    else:
      # SYNs contain no torrent identity. The shared listener can cancel
      # the matching dial after reading the handshake. An unrelated one
      # resumes on first reply, close or expiry of the brief routing grace.
      for dial in crossed:
        if dial.crossedBy == nil and dial.routeGraceMs > 0:
          dial.crossedBy = newStream
    if mgr.acceptWaiter != nil:
      mgr.deliverAccepted(newStream)
    else:
      # Queue for a future accept call.
      mgr.acceptBacklog.addLast(newStream)

proc allowIntroducedPeer*(mgr: UtpManager, ip: string, port: uint16,
                          swarm: array[20, byte], since, until: float) =
  ## Admit one SYN for a validated relay introduction. The client must
  ## still verify the original SYN time and wire hash under its own lock.
  if mgr == nil or port == 0 or since >= until: return
  let host = if ':' in ip: unmapIpv4(canonicalizeIpv6(ip)) else: ip
  mgr.ensureOnReactor(proc() =
    if mgr.closed or not mgr.introductionsOnly: return
    let key = (host, port.int)
    if key notin mgr.introductions: mgr.introductions.makeRoom(MaxIntroductions)
    var grants = mgr.introductions.getOrDefault(key)
    for i in countdown(grants.high, 0):
      if grants[i].swarm == swarm: grants.del(i)
    if grants.len >= 4: grants.delete(0)
    grants.add((swarm, since, until))
    mgr.introductions[key] = move grants
    # Packet dispatch happens only on the owning reactor, including when
    # the relay belongs to a different transfer sharing this UDP socket.
    if key in mgr.earlySyns:
      let received = mgr.earlySyns[key].received
      if received >= since and received < until and epochTime() - received < SynRetentionSec:
        # Own the bytes across del(). A borrowed tuple can point into the
        # deleted table entry under ARC when a SYN beats CONNECT.
        let packet = move mgr.earlySyns[key].packet
        mgr.earlySyns.del(key)
        var ack: BurstAck
        mgr.dispatchPacket(packet, host, port.int, ack, received)
        ack.flush()
  )

# ============================================================
# Manager lifecycle
# ============================================================

proc prepareReceiveQueue(sock: UdpSocket) =
  # One multiplexed socket may receive full windows from several peers
  # before the next drain. Keep larger OS defaults and let the kernel clamp
  # or refuse the request. Per-stream flow control remains independent.
  when declared(setBufferSizes):
    const target = 2 * DefaultWindowSize
    try:
      if sock.fd.getSockOptInt(SOL_SOCKET, SO_RCVBUF) < target:
        sock.setBufferSizes(receiveBytes = target)
    except OSError:
      discard

proc newUtpManager*(listenPort: int = 0, domain: Domain = AF_INET,
                    receiveLimit = DefaultWindowSize, route = NetworkRoute()): UtpManager =
  ## Create a uTP manager. Each accepted or dialed stream gets its own
  ## receiveLimit for unread ordered and reordered payload combined.
  ## Clamped to 1500 bytes through 1 MiB (default), allocated on demand.
  let selected = route.prepareRoute()
  if selected.isProxied: raise newException(RouteError, "uTP is disabled by the proxy")
  let family = if not selected.isBound: domain
               elif ':' in selected.bindAddress: AF_INET6
               else: AF_INET
  result = UtpManager(
    route: selected,
    udpSock: newUdpSocket(family),
    domain: family,
    receiveLimit: receiveLimit,
    closed: false,
    acceptBacklog: initDeque[UtpStream](),
    reactorLoop: nil
  )
  result.nextConnId.store(newManagerBase(), moRelaxed)
  result.connections = initConcurrentTable[string, UtpStream]()
  # If dual stack is unavailable, let the caller retry on IPv4. Release
  # the unbound socket on any setup failure, including a busy listen port.
  try:
    result.udpSock.prepareReceiveQueue()
    if selected.isBound:
      selected.bindDatagram(result.udpSock, family, listenPort)
    elif domain == AF_INET6:
      result.udpSock.fd.setSockOptInt(toInt(IPPROTO_IPV6), IPV6_V6ONLY, 0)
      result.udpSock.bindAddr("::", listenPort)
    else:
      result.udpSock.bindAddr("0.0.0.0", listenPort)
    result.port = result.udpSock.localPort()
  except CatchableError:
    result.udpSock.close()
    raise

proc start*(mgr: UtpManager, receiveBudgetUs: Positive = MaxBurstUs) =
  ## Start the uTP manager: receive packets and check timeouts.
  ## Limit each receive turn by both packet count and, where supported
  ## by the reactor, elapsed microseconds including synchronous replies.

  # Persistent UDP read callback
  let loop = getEventLoop()
  mgr.reactorLoop = loop
  traceUtp("START manager port=" & $mgr.port & " fd=" & $mgr.udpSock.fd.int)
  var pending: BurstAck
  var sender: LastSender
  proc receivePacket(data: string, srcAddr: Sockaddr_storage, addrLen: SockLen) =
    try:
      if sender.identify(srcAddr, addrLen):
        mgr.dispatchPacket(data, sender.endpoint[0], sender.endpoint[1], pending)
        return
    except CatchableError:
      discard
    pending.flush()
  when compiles(onRecvBurst(default(UdpSocket), 1, 1, nil, nil, MaxBurstUs)):
    mgr.udpSock.onRecvBurst(UtpMaxDatagramSize, ReceiveBurstPackets, receivePacket,
      proc() = pending.flush(), receiveBudgetUs)
  elif HasBurstEnd and compiles(loop.disarm(mgr.udpSock.fd)):
    # The packet-only runtime can spend the whole turn in synchronous ACK
    # sends. Keep its full batch size on fast links, but return the descriptor
    # to the selector as soon as the time budget expires on a busy host.
    let socket = mgr.udpSock
    var buffer = newString(UtpMaxDatagramSize)
    proc readBurst() =
      if socket.closed: return
      loop.disarm(socket.fd)
      let started = getMonoTime()
      try:
        for i in 0 ..< ReceiveBurstPackets:
          if socket.closed or (i > 0 and
              (getMonoTime() - started).inMicroseconds >= receiveBudgetUs): break
          var sender: Sockaddr_storage
          var size = SockLen(sizeof(sender))
          let n = recvfrom(socket.fd, addr buffer[0], buffer.len.cint, 0'i32,
                           cast[ptr SockAddr](addr sender), addr size)
          if n <= 0: break
          receivePacket(buffer.substr(0, n.int - 1), sender, size)
      finally:
        pending.flush()
        if not socket.closed: loop.registerRead(socket.fd, readBurst)
    loop.registerRead(socket.fd, readBurst)
  elif HasBurstEnd:
    mgr.udpSock.onRecvBurst(UtpMaxDatagramSize, ReceiveBurstPackets, receivePacket,
      proc() = pending.flush())
  elif declared(onRecvBurst):
    mgr.udpSock.onRecvBurst(UtpMaxDatagramSize, ReceiveBurstPackets, receivePacket)
  else:
    # Older CPS releases only support draining until the socket is empty.
    mgr.udpSock.onRecv(UtpMaxDatagramSize, receivePacket)

  # A shared listener can have hundreds of simultaneous timeouts. Take
  # one snapshot per sweep and yield between slices of synchronous sends.
  var timeoutKeys: seq[string]
  var nextTimeout = 0
  proc checkTimeouts() {.closure.} =
    if mgr.closed:
      return
    if nextTimeout == 0:
      if mgr.synOrder.len != 0 or mgr.introductions.len != 0:
        mgr.expireIntroductions(epochTime())
      timeoutKeys = mgr.connections.snapshotKeys()
    let sliceStart = getMonoTime()
    let first = nextTimeout
    var toRemove: seq[string]
    while nextTimeout < timeoutKeys.len:
      if nextTimeout > first and (nextTimeout - first >= ReceiveBurstPackets or
          (getMonoTime() - sliceStart).inMicroseconds >= MaxBurstUs): break
      let cKey = timeoutKeys[nextTimeout]
      inc nextTimeout
      var stream: UtpStream
      if not mgr.connections.tryGet(cKey, stream):
        continue  # Removed concurrently
      if stream.sock.state == usSynSent and stream.awaitingRoute(): continue
      stream.probeClosedWindow()
      let retransmits = stream.sock.checkTimeouts()
      if retransmits.len > 0:
        traceUtp("TIMEOUT retransmit " & $retransmits.len & " pkts to " &
          stream.remoteIp & ":" & $stream.remotePort &
          " state=" & $stream.sock.state &
          " outBuf=" & $stream.sock.outBuffer.len &
          " curWnd=" & $stream.sock.curWindow &
          " maxWnd=" & $stream.sock.maxWindow)
      for pkt in retransmits:
        mgr.sendPacket(pkt, stream.remoteIp, stream.remotePort)
      if not mgr.connections.contains(cKey):
        continue
      if stream.sock.state in {usReset, usDestroyed}:
        stream.teardownStream("uTP timeout " & $stream.sock.state)
        toRemove.add(cKey)
    for cKey in toRemove:
      mgr.connections.del(cKey)
    if nextTimeout < timeoutKeys.len:
      if not mgr.closed: loop.scheduleCallback(checkTimeouts)
      return
    nextTimeout = 0
    timeoutKeys = @[]
    mgr.checkClosing()
    if not mgr.closed:
      loop.registerTimer(500, checkTimeouts)
  loop.registerTimer(500, checkTimeouts)

proc close*(mgr: UtpManager) =
  ## Close uTP stream and release its owned resources.
  if mgr.closed:
    return
  mgr.closed = true
  if mgr.acceptWaiter != nil:
    mgr.acceptWaiter.fail(newException(AsyncIoError, "uTP manager closed"))
    mgr.acceptWaiter = nil
  mgr.acceptBacklog.clear()
  # close() can run on a worker. Dispose of the reactor's terminal routes
  # there too. The closed flag already prevents any further retries.
  mgr.ensureOnReactor(proc() =
    mgr.clearClosing()
    mgr.writers.clear()
    mgr.earlySyns.clear()
    mgr.synOrder.clear()
    mgr.introductions.clear()
  )
  let closeKeys = mgr.connections.snapshotKeys()
  for cKey in closeKeys:
    var stream: UtpStream
    if not mgr.connections.tryGet(cKey, stream):
      continue
    if stream.sock.state == usConnected:
      let fin = stream.sock.makeFinPacket()
      mgr.sendPacket(fin, stream.remoteIp, stream.remotePort)
    stream.teardownStream("uTP manager closed")
  mgr.connections.clear()
  mgr.udpSock.close()

proc connectionCount*(mgr: UtpManager): int =
  ## Return the number of active uTP connections.
  mgr.connections.len

# ============================================================
# CPS procs: connect and accept
# ============================================================

proc abandonDial(stream: UtpStream, key: string) =
  # A simultaneous-open winner or a later dial can own the endpoint
  # by now. Only this precise stream belongs to the failed operation.
  if stream.manager.connections.getOrDefault(key) == stream:
    stream.connectWaiter = nil
    stream.abort()

proc sendOpeningSyn(stream, incoming: UtpStream, remainingMs: int) =
  # A shared listener cannot route an accepted stream to a torrent until
  # its handshake arrives. Give that exact endpoint a brief head start.
  # The matching client's handoff cancels this dial. A close, a reply on
  # another torrent, or a partial header releases the wait promptly.
  if stream.connectWaiter == nil or stream.connectWaiter.finished or stream.manager.closed: return
  if remainingMs >= RouteCheckMs and incoming != nil and incoming.routeUntil > epochTime():
    let left = if incoming.sock.bytesReceived > 0: 0 else: remainingMs - RouteCheckMs
    discard getEventLoop().registerTimer(RouteCheckMs, proc() =
      stream.sendOpeningSyn(incoming, left))
    return
  # Some peers (including libtorrent) allocate a new incoming stream for
  # every SYN. Send one and let checkTimeouts retry while STATE is missing.
  let synPkt = stream.sock.makeSynPacket()
  stream.sock.outBuffer.addLast(OutstandingPacket(
    seqNr: stream.sock.seqNr - 1, data: synPkt, sentAt: epochTime()))
  stream.manager.sendPacket(synPkt, stream.remoteIp, stream.remotePort)

proc startDial(mgr: UtpManager, ip: string, port, timeoutMs: int,
               dial: CpsFuture[UtpStream], preferIncoming: bool) =
  # Register and remove dials on the same reactor as SYN/STATE handling.
  # Retiring a peer may have cancelled its dial before this callback ran.
  if dial.finished: return
  if mgr.closed:
    dial.fail(newException(AsyncIoError, "uTP manager closed"))
    return
  var connId = mgr.allocConnId()
  let first = connId
  while mgr.connections.contains(utpConnKey(connId, ip, port)) or
      (mgr.closing.len != 0 and utpConnKey(connId, ip, port) in mgr.closing):
    connId = mgr.allocConnId()
    if connId == first:
      dial.fail(newException(AsyncIoError, "uTP connection IDs exhausted"))
      return
  let sock: UtpSocket = newUtpSocket(connId, mgr.receiveLimit)
  let stream: UtpStream = newUtpStream(mgr, sock, ip, port)
  let cKey: string = utpConnKey(connId, ip, port)
  # Publish a fully initialized dial before sending. A simultaneous remote
  # SYN or immediate STATE can arrive on the reactor before send returns.
  if timeoutMs >= 5000:
    sock.rto = 500
  stream.connectWaiter = dial
  stream.routeGraceMs = min(RouteGraceMs, timeoutMs div 4)
  mgr.connections[cKey] = stream
  let timer = getEventLoop().registerTimer(timeoutMs, proc() =
    if not dial.finished:
      stream.abandonDial(cKey)
      dial.fail(newException(AsyncIoError, "uTP connect timed out to " & ip & ":" & $port))
  )
  dial.addCallback(proc() =
    timer.cancel()
    if dial.isCancelled:
      mgr.ensureOnReactor(proc() = stream.abandonDial(cKey))
  )
  let incoming = if preferIncoming: mgr.routing.getOrDefault((ip, port)) else: nil
  stream.sendOpeningSyn(incoming, stream.routeGraceMs)

proc utpConnect*(mgr: UtpManager, ip: string, port: int,
                 timeoutMs: int = UtpConnectTimeoutMs, preferIncoming = false): CpsFuture[UtpStream] =
  ## Connect to a remote peer via uTP. Cancelling this future stops just
  ## this dial, including its SYN retries, on the shared manager.
  let dial = newCpsFuture[UtpStream]()
  dial.pinFutureRuntime()
  dial.ensureShared()
  # Match the numeric address returned by the socket. Registering an
  # expanded literal verbatim loses the returning STATE and crossed SYN.
  # Normalize once per dial, leaving scoped addresses to the socket layer.
  var host = ip
  if ':' in ip and '%' notin ip:
    try:
      host = unmapIpv4(canonicalizeIpv6(ip))
    except ValueError:
      dial.fail(newException(AsyncIoError, "Invalid IPv6 uTP address"))
      return dial
  mgr.ensureOnReactor(proc() = mgr.startDial(host, port, timeoutMs, dial, preferIncoming))
  dial

proc utpAccept*(mgr: UtpManager): CpsFuture[UtpStream] {.cps.} =
  ## Wait for an incoming uTP connection.
  # Drain backlog first — return a queued connection immediately if available.
  if mgr.acceptBacklog.len > 0:
    let queued: UtpStream = mgr.acceptBacklog.popFirst()
    return queued
  let acceptFut: CpsFuture[UtpStream] = newCpsFuture[UtpStream]()
  acceptFut.pinFutureRuntime()
  mgr.acceptWaiter = acceptFut
  let stream: UtpStream = await acceptFut
  return stream

# ============================================================
# AsyncStream vtable implementations
# ============================================================

proc utpStreamRead(s: AsyncStream, size: int): CpsFuture[string] =
  let stream = UtpStream(s)
  let fut = newCpsFuture[string]()
  fut.pinFutureRuntime()
  fut.ensureShared()

  if size <= 0:
    fut.complete("")
    return fut

  # All receiveBuffer / readWaiter access must happen on the reactor thread
  # to avoid data races with dispatchPacket (UDP read handler).
  ensureOnReactor(stream.manager, proc() =
    if fut.finished: return
    if stream.readWaiter != nil and stream.readWaiter.finished:
      stream.readWaiter = nil
      stream.readWaiterSize = 0
    if stream.readWaiter != nil:
      fut.fail(newException(AsyncIoError, "uTP concurrent read not supported"))
    elif stream.sock.readableBytes > 0:
      stream.deliverRead(fut, size, deferWake = false)
    elif stream.closed or stream.sock.state in {usDestroyed, usReset}:
      fut.complete("")  # EOF
    else:
      stream.readWaiter = fut
      stream.readWaiterSize = size
  )

  return fut

proc startWrite(stream: UtpStream, data: string, fut: CpsVoidFuture): int =
  # Reactor only. Return the first byte to retain, or -1 on completion.
  result = -1
  stream.finishRouting()
  if stream.closed or stream.sock.state != usConnected:
    traceUtp("WRITE FAIL: not connected state=" & $stream.sock.state &
      " to " & stream.remoteIp & ":" & $stream.remotePort)
    fut.fail(newException(AsyncIoError, "uTP stream not connected"))
    return

  if stream.writeWaiter != nil:
    traceUtp("WRITE FAIL: concurrent write to " & stream.remoteIp & ":" & $stream.remotePort)
    fut.fail(newException(AsyncIoError, "uTP concurrent write not supported"))
    return

  traceUtp("WRITE " & $data.len & "B to " & stream.remoteIp & ":" & $stream.remotePort &
    " avail=" & $stream.sock.sendWindowAvailable() &
    " curWnd=" & $stream.sock.curWindow & " maxWnd=" & $stream.sock.maxWindow &
    " peerWnd=" & $stream.sock.wndSize)

  # A new producer cannot jump in front of writers deferred last turn.
  let offset = if stream.manager.writers.len == 0: stream.sendBurst(data, 0) else: 0

  if offset >= data.len:
    # All data sent
    traceUtp("WRITE complete " & $data.len & "B to " & stream.remoteIp & ":" & $stream.remotePort)
    fut.complete()
  else:
    # Continue after this burst, or wait for ACKs if the window filled.
    traceUtp("WRITE partial " & $offset & "/" & $data.len & "B, buffering rest to " &
      stream.remoteIp & ":" & $stream.remotePort)
    result = offset

proc retainWrite(stream: UtpStream, data: sink string, offset: int, fut: CpsVoidFuture) =
  stream.writeWaiter = fut
  stream.writePending = move(data)
  stream.writeOffset = offset
  stream.schedulePendingWrite()

proc postWrite(stream: UtpStream, data: sink string, fut: CpsVoidFuture) =
  # Only the cross-thread path needs a closure and an owned copy up front.
  var owned = move(data)
  stream.manager.ensureOnReactor(proc() =
    let offset = stream.startWrite(owned, fut)
    if offset >= 0:
      stream.retainWrite(move(owned), offset, fut)
  )

proc utpStreamWrite(s: AsyncStream, data: string): CpsVoidFuture =
  let stream = UtpStream(s)
  let fut = newCpsVoidFuture()
  fut.pinFutureRuntime()

  if data.len == 0:
    fut.complete()
    return fut

  let mgr = stream.manager
  if mgr != nil and mgr.reactorLoop != nil and mgr.reactorLoop.shouldProxyToReactor():
    stream.postWrite(data, fut)
  else:
    # sendBurst copies directly into the retransmit queue. Borrow the
    # caller's bytes for this turn and retain only an unsent suffix.
    let offset = stream.startWrite(data, fut)
    if offset >= 0:
      stream.retainWrite(data.substr(offset), 0, fut)
  return fut

proc finishClose(stream: UtpStream, abortive: bool) =
  # Close logic mutates socket state and mgr.connections — must run on reactor.
  ensureOnReactor(stream.manager, proc() =
    let mgr = stream.manager
    let sock = stream.sock
    if mgr != nil and not mgr.closed:
      let key = utpConnKey(sock.connectionId, stream.remoteIp, stream.remotePort)
      # Remote close or a crossed SYN may already have retired this route.
      if mgr.connections.getOrDefault(key) == stream:
        mgr.connections.del(key)
        if sock.state == usConnected:
          let draining = not abortive and stream.writeWaiter == nil and
            mgr.retainClosing(key, stream)
          # Never promise a clean EOF if we must discard outstanding DATA.
          let last = if not draining and (sock.outBuffer.len > 0 or stream.writeWaiter != nil):
                       sock.makeResetPacket()
                     else: sock.makeFinPacket(releaseInput = draining)
          mgr.sendPacket(last, stream.remoteIp, stream.remotePort)
    stream.teardownStream("uTP stream closed")
  )

proc utpStreamClose(s: AsyncStream) =
  UtpStream(s).finishClose(false)

proc abort*(stream: UtpStream) =
  ## Release immediately without retaining DATA or scheduling FIN retries.
  ## Normal AsyncStream.close can repair completed writes for up to 10 seconds
  ## within a shared budget of 64 closing routes and 4 MiB of queued DATA.
  if stream == nil or stream.closed: return
  stream.closed = true
  stream.finishClose(true)
