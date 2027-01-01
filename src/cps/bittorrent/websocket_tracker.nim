## WebTorrent signaling over a CPS WebSocket. The BitTorrent route owns DNS,
## address policy and TLS. CPS HTTP handles the upgrade, framing and controls.
import std/[atomics, strutils, uri]
import cps/[runtime, transform]
import cps/concurrency/sync
import cps/io/[streams, timeouts]
import cps/http/client/ws
import ./[magnet_fetch, network_route, peer_filter, tracker_exchange]
from peerid import ClientIdentification

const
  MaxTrackerMessageBytes* = 1024 * 1024
  TrackerIoTimeoutMs = 10_000

type
  TrackerWebSocketError* = object of AsyncIoError
  SocketPhase = enum fresh, dialing, upgrading, connected, stopped
  TrackerWebSocket* = ref object
    phase: Atomic[SocketPhase]
    reading: Atomic[bool]
    cancelled: CpsVoidFuture
    stream: AsyncStream
    protocol: WebSocket

proc validTrackerWebSocketUrl*(url: string, publicEndpointsOnly = false): bool =
  ## Check syntax, credentials and literal addresses before resolving names.
  ## An exact source may supply only secure trackers on public endpoints.
  url.isWebSocketTracker and validTrackerUrl(url) and
    (not publicEndpointsOnly or
     (url.startsWith("wss://") and validPublicHost(parseUri(url).hostname)))

proc newTrackerWebSocket*(): TrackerWebSocket =
  ## Create a single-use signaling socket. Use a fresh instance to reconnect.
  result = TrackerWebSocket(cancelled: newCpsVoidFuture())
  result.cancelled.pinFutureRuntime()
  result.cancelled.ensureShared()

proc close*(socket: TrackerWebSocket) =
  ## Abort the dial, upgrade or open connection without waiting for a peer.
  if socket == nil: return
  let phase = socket.phase.exchange(stopped)
  if phase == stopped: return
  socket.cancelled.complete()
  if phase == connected: socket.protocol.close()
  if phase in {upgrading, connected}: socket.stream.close()

proc closeOnCancel[F](socket: TrackerWebSocket, operation: F): F =
  if not operation.finished:
    operation.addCallback(proc() =
      if operation.isCancelled: socket.close())
  operation

proc writeOne(stream: AsyncStream, gate: AsyncMutex, data: string): CpsVoidFuture {.cps.} =
  await gate.lock()
  defer: gate.unlock()
  await withTimeout(stream.write(data), TrackerIoTimeoutMs)

proc signalingStream(stream: AsyncStream): AsyncStream =
  # A ping can arrive during an announce. The WebSocket's automatic control
  # replies and caller writes must share a single writer, including on TLS.
  let gate = newAsyncMutex()
  result = AsyncStream()
  result.readProc = proc(s: AsyncStream, count: int): CpsFuture[string] =
    stream.read(count)
  result.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    writeOne(stream, gate, data)
  result.closeProc = proc(s: AsyncStream) =
    gate.close()
    stream.close()

proc discardEndpoint(dial: CpsFuture[AsyncStream]) =
  # A committed handoff can beat cancellation while the opening task is
  # still queued. Always reclaim a successful but unclaimed stream.
  dial.cancel()
  dial.addCallback(proc() =
    if not dial.hasError: dial.read().close())

proc establish(socket: TrackerWebSocket, url: string, route: NetworkRoute,
               filter: PeerIpFilter, publicOnly: bool): CpsVoidFuture {.cps, nosinks.} =
  try:
    let origin = parseUri(url)
    let secure = origin.scheme == "wss"
    let port = if origin.port.len > 0: parseInt(origin.port) elif secure: 443 else: 80
    var target = if origin.path.len > 0: origin.path else: "/"
    if origin.query.len > 0: target.add("?" & origin.query)
    let dial = if publicOnly:
                 openPublicStream(origin.hostname, port, secure, route, filter, socket.cancelled)
               else:
                 openTrackerStream(origin.hostname, port, secure, route, filter, socket.cancelled)
    defer:
      if socket.stream == nil: discardEndpoint(dial)
    let stream = await dial
    socket.stream = signalingStream(stream)
    var expected = dialing
    if not socket.phase.compareExchange(expected, upgrading):
      socket.stream.close()
      raise newException(TrackerWebSocketError, "WebSocket connection cancelled")
    let handshake = wsUpgrade(socket.stream, origin.hostname, port, target,
                              extraHeaders = @[("User-Agent", ClientIdentification)],
                              enableCompression = false)
    let protocol = await withTimeout(handshake, TrackerIoTimeoutMs)
    protocol.maxFrameBytes = MaxTrackerMessageBytes
    protocol.maxMessageBytes = MaxTrackerMessageBytes
    protocol.maxFragments = 1024
    socket.protocol = protocol
    expected = upgrading
    if not socket.phase.compareExchange(expected, connected):
      raise newException(TrackerWebSocketError, "WebSocket connection cancelled")
  except CatchableError:
    let phase = socket.phase.load()
    socket.close()
    let reason = case phase
                 of stopped: "WebSocket connection cancelled"
                 of upgrading: "WebSocket upgrade failed"
                 else: "WebSocket connection failed"
    raise newException(TrackerWebSocketError, reason)

proc open*(socket: TrackerWebSocket, url: string, route = NetworkRoute(),
           filter: PeerIpFilter = nil, publicEndpointsOnly = false,
           allowPublicWs = false): CpsVoidFuture =
  ## Dial the selected endpoint once, verifying the WSS origin. Never follow
  ## redirects or negotiate compression. Use close() to interrupt any stage.
  if not validTrackerWebSocketUrl(url, publicEndpointsOnly and not allowPublicWs):
    return failedVoidFuture(newException(TrackerWebSocketError, "Invalid WebSocket tracker URL"))
  if route.isProxied:
    return failedVoidFuture(newException(TrackerWebSocketError, "WebTorrent disabled on proxy routes"))
  var expected = fresh
  if not socket.phase.compareExchange(expected, dialing):
    return failedVoidFuture(newException(TrackerWebSocketError, "WebSocket already used"))
  socket.closeOnCancel(socket.establish(url, route, filter, publicEndpointsOnly))

proc transmit(socket: TrackerWebSocket, value: string): CpsVoidFuture {.cps.} =
  try:
    await socket.protocol.sendText(value)
  except CatchableError:
    socket.close()
    raise newException(TrackerWebSocketError, "WebSocket send failed")

proc sendText*(socket: TrackerWebSocket, value: string): CpsVoidFuture =
  ## Send one bounded UTF-8 message. Writes queue behind any control replies.
  if socket.phase.load() != connected:
    return failedVoidFuture(newException(TrackerWebSocketError, "WebSocket is not connected"))
  if value.len > MaxTrackerMessageBytes:
    return failedVoidFuture(newException(TrackerWebSocketError, "WebSocket message too large"))
  socket.closeOnCancel(socket.transmit(value))

proc receive(socket: TrackerWebSocket): CpsFuture[string] {.cps.} =
  var value: string
  try:
    var message = await socket.protocol.recvMessage()
    if socket.phase.load() != connected or message.kind == opClose:
      raise newException(TrackerWebSocketError, "Tracker closed the WebSocket")
    # Some trackers send their JSON as a byte buffer. Apply the same UTF-8
    # rules the WebSocket codec already enforces for a text frame.
    if message.kind == opBinary and not validWsText(message.data):
      raise newException(TrackerWebSocketError, "Invalid WebSocket text")
    value = move(message.data)
  except TrackerWebSocketError as err:
    socket.close()
    raise err
  except CatchableError:
    socket.close()
    raise newException(TrackerWebSocketError, "WebSocket receive failed")
  finally:
    socket.reading.store(false)
  return move(value)

proc receiveText*(socket: TrackerWebSocket): CpsFuture[string] =
  ## Read the next complete UTF-8 tracker message. Only one read may be
  ## pending. EOF, Close or invalid data raises TrackerWebSocketError.
  if socket.phase.load() != connected:
    return failedFuture[string](newException(TrackerWebSocketError, "WebSocket is not connected"))
  if socket.reading.exchange(true):
    return failedFuture[string](newException(TrackerWebSocketError, "WebSocket read in progress"))
  socket.closeOnCancel(socket.receive())
