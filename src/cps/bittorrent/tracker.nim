## BitTorrent tracker client (BEP 3 HTTP/HTTPS, BEP 15 UDP).
##
## Announces to trackers and returns peer lists.

import std/[strutils, sets, uri, net, nativesockets, monotimes, times]
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/tcp
import cps/io/udp
import cps/io/buffered
import cps/io/dns
import cps/tls/client as tls
import bencode
import metainfo
import network_route
import utils
import tracker_exchange
from peerid import ClientIdentification
import ./private/http_redirect
import ./private/verified_https

const
  MaxBodySize = 1_048_576  ## Max tracker response body size (1 MiB)

# ============================================================
# Types
# ============================================================

type
  TrackerPeer* = object
    ip*: string
    port*: uint16
    peerId*: array[20, byte]

  TrackerResponse* = object
    interval*: int             ## Re-announce interval in seconds
    minInterval*: int          ## Minimum re-announce interval
    trackerId*: string         ## Tracker session ID
    externalIp*: string        ## BEP 24 address observed by this tracker
    complete*: int             ## Seeders, -1 if omitted
    incomplete*: int           ## Leechers, -1 if omitted
    peers*: seq[TrackerPeer]
    warningMessage*: string
    failureReason*: string

  TrackerEvent* = enum
    teNone = ""
    teStarted = "started"
    teStopped = "stopped"
    teCompleted = "completed"

  AnnounceParams* = object
    route*: NetworkRoute
    infoHash*: array[20, byte]
    peerId*: array[20, byte]
    port*: uint16
    resolvePort*: proc(ip: string): uint16 {.closure, gcsafe.}
      ## Optional TCP listen port as seen by the connected tracker.
    uploaded*: int64
    downloaded*: int64
    left*: int64
    event*: TrackerEvent
    compact*: bool
    numWant*: int
    ipv6*: string              ## BEP 7: client's IPv6 address (triggers peers6 response)
    trackerId*: string         ## Opaque session ID from this URL and swarm
    publicEndpointsOnly*: bool ## Restrict peer-learned trackers on every DNS resolution.
    disableTrackerIpHints*: bool ## Ignore BEP 24 observations in this response
    disableTrackerUrlData*: bool ## Reject path-specific UDP announces before DNS

  ScrapeInfo* = object
    complete*: int       ## Seeders, -1 if omitted
    incomplete*: int     ## Leechers, -1 if omitted
    downloaded*: int     ## Completed downloads, -1 if omitted

  TrackerError* = object of CatchableError
  UdpTrackerRejection = object of TrackerError
  UdpReplyTimeout = object of TrackerError
  TrackerRedirect* = object of CatchableError  ## HTTP→HTTPS redirect; msg = new URL

  HttpGetResult = object
    statusCode: int
    location: string
    body: string

# ============================================================
# UDP protocol constants (BEP 15)
# ============================================================

const
  UdpConnectAction = 0'u32
  UdpAnnounceAction = 1'u32
  UdpScrapeAction = 2'u32
  UdpErrorAction = 3'u32
  UdpProtocolId = 0x41727101980'u64  # magic constant

# ============================================================
# Pure helpers
# ============================================================

proc defaultAnnounceParams*(info: TorrentInfo, peerId: array[20, byte],
                            listenPort: uint16): AnnounceParams =
  ## Return the default announce params.
  AnnounceParams(
    infoHash: info.infoHash,
    peerId: peerId,
    port: listenPort,
    uploaded: 0,
    downloaded: 0,
    left: info.totalLength,
    event: teStarted,
    compact: true,
    numWant: 200
  )

proc parseTrackerUrl(url: string, defaultPort: int): tuple[host: string, port: int, requestTarget: string] =
  ## Extract host, port, and HTTP request target from a tracker URL.
  let parsed = parseUri(url)
  result.host = parsed.hostname
  result.port = if parsed.port.len > 0: parseInt(parsed.port) else: defaultPort
  let path = if parsed.path.len > 0: parsed.path else: "/"
  result.requestTarget = if parsed.query.len > 0: path & "?" & parsed.query else: path

proc buildHttpGetRequest(requestTarget, host: string, port, defaultPort: int): string =
  var authority = if ':' in host: "[" & host & "]" else: host
  if port != defaultPort: authority.add(":" & $port)
  "GET " & requestTarget & " HTTP/1.1\r\nHost: " & authority &
    "\r\nUser-Agent: " & ClientIdentification & "\r\nConnection: close\r\n\r\n"

proc forEndpoint(params: AnnounceParams, ip: string): AnnounceParams =
  # Resolve after address selection, including redirects and family fallback.
  # One HTTP announce cannot pair a remapped IPv4 port with a native IPv6
  # address that still listens on the original port.
  result = params
  if params.route.isProxied:
    result.ipv6 = ""
    result.port = 0
    return
  if params.resolvePort != nil:
    let advertised = params.resolvePort(ip)
    if advertised != 0 and advertised != params.port:
      result.port = advertised
      result.ipv6 = ""

proc buildAnnounceUrl*(baseUrl: string, params: AnnounceParams): string =
  ## Build announce url from the supplied state.
  var url = baseUrl
  if '?' in url: url.add('&')
  else: url.add('?')

  url.add("info_hash=")
  url.add(infoHashUrlEncoded(TorrentInfo(infoHash: params.infoHash)))
  url.add("&peer_id=")
  const hexUp = "0123456789ABCDEF"
  for b in params.peerId:
    url.add('%')
    url.add(hexUp[b.int shr 4])
    url.add(hexUp[b.int and 0x0F])
  url.add("&port=")
  url.add($params.port)
  url.add("&uploaded=")
  url.add($params.uploaded)
  url.add("&downloaded=")
  url.add($params.downloaded)
  url.add("&left=")
  url.add($params.left)
  if params.compact:
    url.add("&compact=1")
  if params.numWant > 0:
    url.add("&numwant=")
    url.add($params.numWant)
  if params.event != teNone:
    url.add("&event=")
    url.add($params.event)
  if params.ipv6.len > 0:
    url.add("&ipv6=")
    url.add(encodeUrl(params.ipv6))
  if params.trackerId.len > 0:
    url.add("&trackerid=")
    url.add(encodeUrl(params.trackerId, usePlus = false))
  url

proc announceToScrapeUrl*(announceUrl: string): string =
  ## BEP 48 replaces "announce" in the path only. Never change the
  ## destination host or a passkey containing the same substring.
  var parts = parseUri(announceUrl)
  let idx = parts.path.rfind("announce")
  if idx < 0:
    raise newException(TrackerError, "cannot derive scrape URL: no 'announce' in path")
  parts.path = parts.path[0 ..< idx] & "scrape" & parts.path[idx + 8 .. ^1]
  $parts

proc scrapeTarget(path: string, infoHash: array[20, byte]): string =
  result = path
  if '?' in result: result.add('&')
  else: result.add('?')
  result.add("info_hash=")
  result.add(infoHashUrlEncoded(TorrentInfo(infoHash: infoHash)))

# ============================================================
# Peer parsing
# ============================================================

proc parseCompactPeers*(data: string): seq[TrackerPeer] =
  ## Parse compact peer format (6 bytes per peer: 4 IP + 2 port).
  if data.len mod 6 != 0:
    raise newException(TrackerError, "compact peers not multiple of 6")
  let count = data.len div 6
  result = newSeq[TrackerPeer](count)
  for i in 0 ..< count:
    let offset = i * 6
    let ip = ipv4ToString([data[offset].byte, data[offset+1].byte,
                           data[offset+2].byte, data[offset+3].byte])
    let port = (uint16(data[offset+4].byte) shl 8) or uint16(data[offset+5].byte)
    result[i] = TrackerPeer(ip: ip, port: port)

proc parseCompactPeers6*(data: string): seq[TrackerPeer] =
  ## Parse compact IPv6 peer format (BEP 7: 18 bytes per peer: 16 IP + 2 port).
  if data.len mod 18 != 0:
    raise newException(TrackerError, "compact peers6 not multiple of 18")
  let count = data.len div 18
  result = newSeq[TrackerPeer](count)
  const hexLo = "0123456789abcdef"
  for i in 0 ..< count:
    let offset = i * 18
    # Build expanded IPv6 hex directly (avoids seq[string] + join allocation)
    var expanded = newStringOfCap(39)
    for w in 0 ..< 8:
      if w > 0: expanded.add(':')
      let word = (uint16(data[offset + w*2].byte) shl 8) or
                 uint16(data[offset + w*2 + 1].byte)
      expanded.add(hexLo[int(word shr 12) and 0xF])
      expanded.add(hexLo[int(word shr 8) and 0xF])
      expanded.add(hexLo[int(word shr 4) and 0xF])
      expanded.add(hexLo[int(word) and 0xF])
    result[i] = TrackerPeer(
      ip: canonicalizeIpv6(expanded),
      port: (uint16(data[offset+16].byte) shl 8) or uint16(data[offset+17].byte)
    )

proc parseDictPeers*(list: BencodeValue): seq[TrackerPeer] =
  ## Parse dictionary peer format.
  for entry in list.listVal:
    if entry.kind != bkDict: continue
    var peer: TrackerPeer
    let ipNode = entry.getOrDefault("ip")
    if ipNode != nil and ipNode.kind == bkStr:
      peer.ip = ipNode.strVal
    let portNode = entry.getOrDefault("port")
    if portNode != nil and portNode.kind == bkInt:
      peer.port = portNode.intVal.uint16
    let idNode = entry.getOrDefault("peer id")
    if idNode != nil and idNode.kind == bkStr and idNode.strVal.len == 20:
      copyMem(addr peer.peerId[0], unsafeAddr idNode.strVal[0], 20)
    result.add(peer)

# ============================================================
# Response parsing
# ============================================================

proc trackerCount(entry: BencodeValue, key: string): int =
  let value = entry.getOrDefault(key)
  if value == nil or value.kind != bkInt or value.intVal notin 0'i64 .. high(int).int64:
    return -1
  value.intVal.int

proc parseTrackerResponse*(data: string, disableTrackerIpHints = false): TrackerResponse =
  ## Parse tracker response from its encoded representation.
  let root = decode(data)
  if root.kind != bkDict:
    raise newException(TrackerError, "tracker response not a dictionary")

  # Trackers can include a retry interval in a failure response.
  let interval = root.getOrDefault("interval")
  if interval != nil and interval.kind == bkInt:
    result.interval = interval.intVal.int

  let minInterval = root.getOrDefault("min interval")
  if minInterval != nil and minInterval.kind == bkInt:
    result.minInterval = minInterval.intVal.int

  result.complete = root.trackerCount("complete")
  result.incomplete = root.trackerCount("incomplete")
  let failure = root.getOrDefault("failure reason")
  if failure != nil and failure.kind == bkStr:
    result.failureReason = failure.strVal
    return

  let warning = root.getOrDefault("warning message")
  if warning != nil and warning.kind == bkStr:
    result.warningMessage = warning.strVal

  let trackerId = root.getOrDefault("tracker id")
  if trackerId != nil and trackerId.kind == bkStr:
    result.trackerId = trackerId.strVal

  # BEP 24 carries just a packed address, without the compact peer port.
  # The report is optional and is never a peer candidate or a NAT lease.
  let observed = if disableTrackerIpHints: nil else: root.getOrDefault("external ip")
  if observed != nil and observed.kind == bkStr:
    case observed.strVal.len
    of 4:
      var v4: array[4, byte]
      copyMem(addr v4[0], unsafeAddr observed.strVal[0], v4.len)
      result.externalIp = ipv4ToString(v4)
    of 16:
      var v6 = IpAddress(family: IpAddressFamily.IPv6)
      copyMem(addr v6.address_v6[0], unsafeAddr observed.strVal[0], v6.address_v6.len)
      result.externalIp = $v6
    else: discard

  let peers = root.getOrDefault("peers")
  if peers != nil:
    if peers.kind == bkStr:
      result.peers = parseCompactPeers(peers.strVal)
    elif peers.kind == bkList:
      result.peers = parseDictPeers(peers)

  # BEP 7: IPv6 compact peers
  let peers6 = root.getOrDefault("peers6")
  if peers6 != nil and peers6.kind == bkStr and peers6.strVal.len > 0:
    result.peers.add(parseCompactPeers6(peers6.strVal))

proc announceDelaySeconds*(response: TrackerResponse, fallback: int): int =
  ## Honor both interval fields even on a refusal. A missing interval
  ## should never result in an immediate retry loop.
  let normal = if response.interval > 0: response.interval else: max(1, fallback)
  max(normal, response.minInterval)

proc parseScrapeResponse*(data: string, infoHash: array[20, byte]): ScrapeInfo =
  ## Parse scrape response from its encoded representation.
  let root = decode(data)
  if root.kind != bkDict:
    raise newException(TrackerError, "scrape response not a dictionary")
  let failure = root.getOrDefault("failure reason")
  if failure != nil and failure.kind == bkStr:
    raise newException(TrackerError, "scrape failed: " & failure.strVal)
  let files = root.getOrDefault("files")
  if files == nil or files.kind != bkDict:
    raise newException(TrackerError, "scrape response missing 'files' dict")
  let hashStr = newString(20)
  copyMem(addr hashStr[0], unsafeAddr infoHash[0], 20)
  let entry = files.getOrDefault(hashStr)
  if entry == nil or entry.kind != bkDict:
    raise newException(TrackerError, "scrape: info_hash not found in response")
  result.complete = entry.trackerCount("complete")
  result.incomplete = entry.trackerCount("incomplete")
  result.downloaded = entry.trackerCount("downloaded")

# ============================================================
# CPS building blocks
# ============================================================

# Keep tracker CPS flows on copy semantics: large async environments carrying
# request/response strings across await points can alias under ARC sink moves.

proc readHttpResponse(reader: BufferedReader): CpsFuture[HttpGetResult] {.cps, nosinks.} =
  ## Read a complete HTTP/1.1 response (status line + headers + body).
  var statusCode: int = 0
  var location: string = ""
  var body: string = ""

  let statusLine: string = await reader.readLine("\r\n")
  if not statusLine.startsWith("HTTP/"):
    raise newException(TrackerError, "invalid HTTP response: " & statusLine)
  let parts: seq[string] = statusLine.split(' ', 2)
  if parts.len < 2:
    raise newException(TrackerError, "malformed status line")
  try:
    statusCode = parseInt(parts[1])
  except ValueError:
    raise newException(TrackerError, "malformed status code: " & parts[1])
  # Headers
  var contentLength: int = -1
  var headerBytes = 0
  while true:
    let line: string = await reader.readLine("\r\n")
    headerBytes += line.len + 2
    if headerBytes > 65_536: raise newException(TrackerError, "HTTP headers too large")
    if line.len == 0: break
    let colonIdx: int = line.find(':')
    if colonIdx > 0:
      let name: string = line[0 ..< colonIdx].strip().toLowerAscii()
      let value: string = line[colonIdx+1..^1].strip()
      if name == "content-length":
        try: contentLength = parseInt(value)
        except ValueError: discard
      elif name == "location":
        if location.len > 0: raise newException(TrackerError, "Multiple HTTP redirect locations")
        location = value
  # Every tracker GET owns its stream. Discard rather than buffer redirect
  # bodies, including empty responses from keep-alive servers.
  if statusCode in RedirectCodes:
    return HttpGetResult(statusCode: statusCode, location: location)
  # Body (max 1 MiB to prevent memory exhaustion)
  if contentLength > 0:
    if contentLength > MaxBodySize:
      raise newException(TrackerError, "response too large: " & $contentLength)
    body = await reader.readExact(contentLength)
  elif contentLength < 0:
    while not reader.atEof and body.len < MaxBodySize:
      let chunk: string = await reader.read(8192)
      if chunk.len == 0: break
      body.add(chunk)
  return HttpGetResult(statusCode: statusCode, location: location, body: move(body))

proc checkRequest(cancelled: CpsVoidFuture) =
  if cancelled != nil and cancelled.finished:
    raise newException(TrackerError, "tracker request cancelled")

proc waitForReply[T](read: CpsFuture[T], timeoutMs: int,
                     cancelled: CpsVoidFuture, stream: AsyncStream): CpsFuture[T] {.cps.} =
  ## Cancelling the dispatch future alone does not interrupt an inner socket
  ## read. Wake it explicitly so the transport can release its socket.
  await waitAllOrSignal([read], timeoutMs, cancelled)
  if not read.finished:
    read.cancel()
    stream.close()
    checkRequest(cancelled)
    raise newException(TrackerError, "tracker response timed out")
  if read.hasError: raise newException(TrackerError, read.getError().msg)
  return read.read()

const
  TrackerConnectMs = 15000
  FamilyStaggerMs = 250
  TcpAddressMs = 3000

include "./private/tracker_admission.nim.inc"

type
  AddressLookup = CpsFuture[seq[string]]
  TrackerEndpoint = ref object
    credit: EventLoop
    stream: TcpStream
    sock: UdpSocket
    ip: string
    connectionId: uint64
    transaction: uint32

proc retireTrackerSocket(sock: UdpSocket) =
  # Each tracker family attempt binds its own ephemeral port. On macOS an
  # unanswered datagram can hold the scheduler in close(2) for a second.
  # Retire pending I/O on the owner and let its bounded pool release the fd.
  sock.closeOn(getEventLoop(), deferRelease = true)

proc close(endpoint: TrackerEndpoint) =
  defer: endpoint.credit.returnCredit()
  if endpoint.stream != nil: endpoint.stream.close()
  if endpoint.sock != nil: endpoint.sock.retireTrackerSocket()

proc sendTrackerPacket(sock: UdpSocket, data, ip: string, port: int,
                       stop: CpsVoidFuture): CpsVoidFuture {.cps, nosinks.} =
  # Keep a full local send buffer from leaving a detached retry behind
  # after another address won and closed this socket.
  var delay = 1
  while delay <= 32:
    if stop != nil and stop.finished:
      raise newException(TrackerError, "tracker request cancelled")
    try:
      if sock.trySendToAddr(data, ip, port): return
    except CatchableError as e:
      raise newException(TrackerError, e.msg)
    await sleepOrSignal(delay, stop)
    delay *= 2
  raise newException(TrackerError, "tracker UDP send timed out")

proc sameTrackerIp(expected, received: string): bool =
  # Compare against the selected numeric address, never the tracker hostname.
  # An IPv6 literal may have different spelling from the socket's inet_ntop.
  if expected == received: return true
  if ':' notin expected and ':' notin received: return false
  try:
    result = parseIpAddress(unmapIpv4(expected)) == parseIpAddress(unmapIpv4(received))
  except ValueError:
    discard

proc requestTrackerPacket(sock: UdpSocket, request, ip: string, port: int,
                          cancelled: CpsVoidFuture, timeoutMs = 5000): CpsFuture[string] {.cps, nosinks.} =
  # All BEP 15 request headers contain the action and transaction at 8 and
  # 12. Connect retries run in connectFamily to give other addresses a turn.
  let action = readUint32BE(request, 8)
  let transaction = readUint32BE(request, 12)
  let minimum = if action == UdpConnectAction: 16 else: 20
  let attempts = if action == UdpConnectAction: 1 else: 3
  var attempt = 0
  while attempt < attempts:
    checkRequest(cancelled)
    await sock.sendTrackerPacket(request, ip, port, cancelled)
    let started = getMonoTime()
    let budget = timeoutMs shl attempt
    var skipped = 0
    while true:
      # Late packets from the connect phase and unrelated traffic must
      # neither consume a retry nor extend this attempt's deadline.
      checkRequest(cancelled)
      let left = budget - (getMonoTime() - started).inMilliseconds.int
      if left <= 0: break
      let reading = sock.recvFrom(65535)
      await waitAllOrSignal([reading], left, cancelled)
      if not reading.finished:
        reading.cancel()
        # A claimed read can finish after cancellation. Do not start a
        # second receive until the original reader has released the socket.
        if not reading.finished: await waitAll([reading])
        checkRequest(cancelled)
        break
      checkRequest(cancelled)
      var packet = reading.read()
      if packet.port == port and packet.data.len >= 8 and
          readUint32BE(packet.data, 4) == transaction and sameTrackerIp(ip, packet.address):
        let received = readUint32BE(packet.data, 0)
        if received == UdpErrorAction:
          # Errors have only the eight-byte header and an optional message.
          let reason = if packet.data.len > 8: packet.data[8..^1] else: "unknown error"
          raise newException(UdpTrackerRejection, "UDP tracker error: " & reason)
        if received == action and packet.data.len >= minimum:
          return move(packet.data)
      inc skipped
      if skipped mod 32 == 0: await cpsSleep(1)
    inc attempt
  let label = if action == UdpConnectAction: "connect"
              elif action == UdpAnnounceAction: "announce" else: "scrape"
  raise newException(UdpReplyTimeout, "UDP " & label & " timed out" &
    (if attempts > 1: " after retries" else: ""))

proc connectUdpAddress(sock: UdpSocket, ip: string, port, timeoutMs: int,
                       transaction: uint32, stop: CpsVoidFuture): CpsFuture[TrackerEndpoint] {.cps, nosinks.} =
  var request = newStringOfCap(16)
  request.writeUint64BE(UdpProtocolId)
  request.writeUint32BE(UdpConnectAction)
  request.writeUint32BE(transaction)
  let reply = await sock.requestTrackerPacket(request, ip, port, stop, timeoutMs)
  return TrackerEndpoint(sock: sock, ip: ip, connectionId: readUint64BE(reply, 8),
                         transaction: transaction)

proc connectFamily(lookup: AddressLookup, port: int, udp: bool,
                   stop: CpsVoidFuture, first: CpsFuture[TrackerEndpoint],
                   route: NetworkRoute = NetworkRoute(), publicEndpointsOnly: bool = false):
                   CpsFuture[TrackerEndpoint] {.cps, nosinks.} =
  # Start both DNS queries immediately. Delay the second family's first
  # socket briefly, unless the preferred family has already failed.
  if first != nil:
    await waitAllOrSignal([first], FamilyStaggerMs, stop)
  if not lookup.finished:
    await waitAllOrSignal([lookup], TrackerConnectMs, stop)
  if not lookup.finished:
    lookup.cancel()
    raise newException(TrackerError, "tracker DNS timed out")
  if stop.finished: raise newException(TrackerError, "tracker request cancelled")
  if lookup.hasError: raise newException(TrackerError, lookup.getError().msg)
  let addresses = lookup.read()
  if addresses.len == 0:
    raise newException(TrackerError, "no addresses for tracker")
  var lastError = "tracker connection failed"
  var rejected: HashSet[string]
  # One reader per family race, never shared across requests or routes.
  # A silent candidate does not invalidate this unconnected UDP socket.
  var sock: UdpSocket
  var previous: HashSet[uint32]
  var credit: EventLoop
  defer:
    if sock != nil: sock.retireTrackerSocket()
    credit.returnCredit()
  var round = 0
  while round < (if udp: 3 else: 1):
    for ip in addresses:
      if stop.finished: raise newException(TrackerError, "tracker request cancelled")
      if ip in rejected: continue
      if publicEndpointsOnly and not publicTrackerAddress(ip):
        lastError = "tracker exchange requires a public address"
        continue
      if udp:
        # Try other addresses before retransmitting to a silent tracker.
        let timeoutMs = (if addresses.len > 1: 1000 else: 5000) * (1 shl round)
        let address = unmapIpv4(ip)
        let family = if ':' in address: AF_INET6 else: AF_INET
        # Late replies (including errors) must match neither a fresh
        # connect nor its subsequent announce/scrape transaction.
        var transaction = btRandU32()
        while transaction in previous or transaction + 1'u32 in previous:
          transaction = btRandU32()
        if sock != nil and (sock.closed or sock.domain != family):
          sock.retireTrackerSocket()
          sock = nil
          credit.returnCredit()
        if sock == nil:
          credit = await acquireTrackerSocket(stop)
          checkRequest(stop)
        try:
          if sock == nil:
            sock = newUdpSocket(family)
            route.bindDatagram(sock, family)
          let endpoint = await connectUdpAddress(sock, address, port, timeoutMs, transaction, stop)
          # The winner owns both the socket and its credit through the reply.
          endpoint.credit = credit
          credit = nil
          sock = nil
          return endpoint
        except UdpReplyTimeout as e:
          lastError = e.msg
        except UdpTrackerRejection as e:
          # Give alternative addresses a chance without retrying a refusal.
          rejected.incl(ip)
          lastError = e.msg
        except CatchableError as e:
          # Bind, send and receive errors may leave the descriptor unusable.
          if sock != nil:
            sock.retireTrackerSocket()
            sock = nil
          credit.returnCredit()
          lastError = e.msg
        previous.incl(transaction)
      else:
        let domain = if ':' in ip: AF_INET6 else: AF_INET
        credit = await acquireTrackerSocket(stop)
        checkRequest(stop)
        let pending = if route.isBound: route.routedTcpConnect(ip, port)
                      else: tcpConnectIp(ip, port, domain, deferRelease = true)
        await waitAllOrSignal([pending], TcpAddressMs, stop)
        if not pending.finished:
          pending.cancel()
          # If the reactor has claimed the socket, finish the handoff so
          # the losing stream can still be closed by the coordinator.
          if not pending.finished: await waitAll([pending])
        if not pending.hasError:
          let endpoint = TrackerEndpoint(stream: pending.read(), ip: ip, credit: credit)
          credit = nil
          return endpoint
        credit.returnCredit()
        lastError = if pending.isCancelled: "TCP connect timed out" else: pending.getError().msg
    inc round
  raise newException(TrackerError, lastError)

proc stopOnSuccess(attempt: CpsFuture[TrackerEndpoint], stop: CpsVoidFuture) =
  attempt.addCallback(proc() =
    if not attempt.hasError: stop.complete()
  )

proc trackerStop(parent: CpsVoidFuture = nil): CpsVoidFuture =
  # A caller may use the same parent signal for several trackers. Cancelling
  # an individual request must only complete that request's child signal.
  let stop = newCpsVoidFuture()
  stop.ensureShared()
  if parent != nil:
    if parent.finished: stop.complete()
    else: parent.addCallback(proc() = stop.complete())
  stop

proc connectAddresses(ipv4, ipv6: AddressLookup, port: int, udp: bool,
                      cancelled: CpsVoidFuture, route: NetworkRoute = NetworkRoute(),
                      publicEndpointsOnly: bool = false, probe: TrackerProbe = TrackerProbe()): CpsFuture[TrackerEndpoint] {.cps, nosinks.} =
  # One budget covers DNS, all candidate addresses and both families.
  # Join the losers before returning. Two ready sockets can arrive in the
  # same event-loop turn, even when cancellation is signalled promptly.
  let stop = trackerStop(cancelled)
  var attempts: seq[CpsFuture[TrackerEndpoint]] = @[]
  if ipv4 != nil:
    attempts.add(connectFamily(ipv4, port, udp, stop, nil, route, publicEndpointsOnly = publicEndpointsOnly))
    stopOnSuccess(attempts[0], stop)
  if ipv6 != nil:
    let first = if attempts.len > 0: attempts[0] else: nil
    attempts.add(connectFamily(ipv6, port, udp, stop, first, route, publicEndpointsOnly = publicEndpointsOnly))
    stopOnSuccess(attempts[^1], stop)
  # A silent first route must not monopolize a slot for as long as
  # every other route can wait. Only yield before a connection succeeds.
  # Double the window on the retry. If more work arrives while even
  # that attempt is silent, time out instead of queuing it a third time.
  let window = if probe.retry: TrackerProbeMs * 2 else: TrackerProbeMs
  let deadline = getMonoTime() + initDuration(milliseconds = TrackerConnectMs)
  var timedOut, deferred: bool
  while true:
    let remaining = (deadline - getMonoTime()).inMilliseconds.int
    if remaining <= 0:
      timedOut = true
      break
    let slice = if probe.pool == nil: remaining else: min(window, remaining)
    await waitAllOrSignal(attempts, slice, stop)
    if stop.finished: break
    var pending = false
    for attempt in attempts:
      if not attempt.finished: pending = true
    if not pending: break
    if remaining <= slice or getMonoTime() >= deadline:
      timedOut = true
      break
    if probe.pool != nil and probe.pool.canPassSlot(probe.key):
      deferred = not probe.retry
      timedOut = probe.retry
      break
  stop.complete()
  await waitAll(attempts)
  var winner: TrackerEndpoint = nil
  var error = ""
  for attempt in attempts:
    if attempt.hasError:
      if error.len > 0: error.add("; ")
      error.add(attempt.getError().msg)
    else:
      let endpoint = attempt.read()
      if winner == nil: winner = endpoint
      else: endpoint.close()
  if cancelled != nil and cancelled.finished:
    if winner != nil: winner.close()
    raise newException(TrackerError, "tracker request cancelled")
  if winner != nil: return winner
  if deferred: raise newException(TrackerProbeDeferred, "tracker connection yielded")
  if timedOut:
    raise newException(TrackerError, "tracker connection timed out")
  raise newException(TrackerError, "tracker connection failed: " & error)

proc connectProxiedTracker(route: NetworkRoute, host: string, port: int,
                           cancelled: CpsVoidFuture): CpsFuture[TrackerEndpoint] {.cps.} =
  var credit = await acquireTrackerSocket(cancelled)
  defer: credit.returnCredit()
  checkRequest(cancelled)
  let dial = route.routedTcpConnect(host, port)
  await waitAllOrSignal([dial], TrackerConnectMs, cancelled)
  if not dial.finished:
    dial.cancel()
    if not dial.finished: await waitAll([dial])
  if dial.hasError:
    raise newException(TrackerError, if dial.isCancelled: "Proxy connection interrupted" else: dial.getError().msg)
  let stream = dial.read()
  if cancelled != nil and cancelled.finished:
    stream.close()
    raise newException(TrackerError, "tracker request cancelled")
  let endpoint = TrackerEndpoint(stream: stream, ip: host, credit: credit)
  credit = nil
  return endpoint

proc connectTracker(host: string, port: int, udp: bool,
                    cancelled: CpsVoidFuture, route: NetworkRoute = NetworkRoute(),
                    publicEndpointsOnly: bool = false, probe: TrackerProbe = TrackerProbe()): CpsFuture[TrackerEndpoint] =
  if cancelled != nil and cancelled.finished:
    return failedFuture[TrackerEndpoint](newException(TrackerError, "tracker request cancelled"))
  if host.len == 0 or port notin 1..65535:
    return failedFuture[TrackerEndpoint](newException(TrackerError, "invalid tracker address"))
  if route.isProxied:
    if publicEndpointsOnly:
      return failedFuture[TrackerEndpoint](newException(TrackerError,
        "Peer-supplied trackers are unavailable through a proxy"))
    if udp:
      return failedFuture[TrackerEndpoint](newException(TrackerError, "UDP trackers are disabled by the proxy"))
    return connectProxiedTracker(route, host, port, cancelled)
  var ipv4, ipv6: AddressLookup
  if dns.isIpAddress(host):
    if ':' in host: ipv6 = completedFuture(@[host])
    else: ipv4 = completedFuture(@[host])
  else:
    ipv4 = route.resolveRouted(host, AF_INET)
    ipv6 = route.resolveRouted(host, AF_INET6)
  connectAddresses(ipv4, ipv6, port, udp, cancelled, route, publicEndpointsOnly, probe)

proc connectTrackerTls(stream: TlsStream, tcp: TcpStream,
                       cancelled: CpsVoidFuture): CpsVoidFuture {.cps.} =
  let handshake = tlsConnect(stream)
  await waitAllOrSignal([handshake], TrackerConnectMs, cancelled)
  if not handshake.finished:
    handshake.cancel()
    tcp.close()
    if cancelled != nil and cancelled.finished:
      raise newException(TrackerError, "tracker request cancelled")
    raise newException(TrackerError, "tracker TLS handshake timed out")
  if handshake.hasError: raise newException(TrackerError, handshake.getError().msg)

# ============================================================
# HTTP/HTTPS announce
# ============================================================

proc trackerRedirectUrl(base, location: string, count: int, scraping: bool): string =
  # Some trackers copy the complete request query to Location. Rebuild
  # generated parameters once, keeping the destination's original passkeys
  # and escaping. In particular port and ipv6 can differ on the new hop.
  var next: Uri
  try:
    next = redirectTarget(base, location, count)
  except ValueError as err:
    raise newException(TrackerError, err.msg)
  if next.query.len > 0:
    var fields: seq[string]
    for field in next.query.split('&'):
      let key = field.split('=', 1)[0]
      if key == "info_hash" or (not scraping and key in ["peer_id", "port", "uploaded",
          "downloaded", "left", "compact", "numwant", "event", "ipv6", "trackerid"]): continue
      fields.add(field)
    next.query = fields.join("&")
  $next

proc trackerGet(url: string, params: AnnounceParams, cancelled: CpsVoidFuture,
                secure, scraping, signalUpgrade: bool, probe: TrackerProbe = TrackerProbe()): CpsFuture[string] {.cps, nosinks.} =
  ## A single redirect budget spans protocol changes and host changes.
  ## Every hop uses the same policy and cancellation signal.
  var current = if scraping: announceToScrapeUrl(url) else: url
  var useTls = secure
  var redirects = 0
  while true:
    checkRequest(cancelled)
    if useTls: requireVerifiedHttps()
    let defaultPort = if useTls: 443 else: 80
    let parts = parseTrackerUrl(current, defaultPort)
    let endpoint = await connectTracker(parts.host, parts.port, false, cancelled, params.route,
      publicEndpointsOnly = params.publicEndpointsOnly,
      probe = (if redirects == 0: probe else: TrackerProbe()))
    var stream = endpoint.stream.AsyncStream
    var error = ""
    var resp: HttpGetResult
    try:
      checkRequest(cancelled)
      if useTls:
        let secureStream = verifiedHttpsStream(endpoint.stream, parts.host)
        await connectTrackerTls(secureStream, endpoint.stream, cancelled)
        stream = secureStream.AsyncStream
        checkRequest(cancelled)
      let target = if scraping: scrapeTarget(parts.requestTarget, params.infoHash)
                   else: buildAnnounceUrl(parts.requestTarget, params.forEndpoint(endpoint.ip))
      await stream.write(buildHttpGetRequest(target, parts.host, parts.port, defaultPort))
      let reader = newBufferedReader(stream, 16384)
      resp = await waitForReply(readHttpResponse(reader), 15000, cancelled, stream)
    except CatchableError as err:
      error = err.msg
    finally:
      try: stream.close()
      finally: endpoint.credit.returnCredit()
    if error.len > 0: raise newException(TrackerError, error)
    if resp.statusCode == 200: return move(resp.body)
    if resp.statusCode notin RedirectCodes:
      raise newException(TrackerError, (if scraping: "scrape" else: "tracker") &
        (if useTls: " HTTPS " else: " HTTP ") & $resp.statusCode &
        (if scraping: "" else: ": " & resp.body))
    if params.publicEndpointsOnly:
      raise newException(TrackerError, "tracker exchange does not follow redirects")
    current = trackerRedirectUrl(current, resp.location, redirects, scraping)
    inc redirects
    useTls = current.startsWith("https:")
    if useTls and signalUpgrade: raise newException(TrackerRedirect, current)

proc webAnnounce(url: string, params: AnnounceParams, cancelled: CpsVoidFuture,
                 secure, signalUpgrade: bool, probe: TrackerProbe = TrackerProbe()): CpsFuture[TrackerResponse] {.cps, nosinks.} =
  let body = await trackerGet(url, params, cancelled, secure, false, signalUpgrade, probe)
  var reply: TrackerResponse
  try: reply = parseTrackerResponse(body, params.disableTrackerIpHints)
  except CatchableError as err: raise newException(TrackerError, err.msg)
  return move(reply)

proc forwardCancellation[T](request: CpsFuture[T], cancelled: CpsVoidFuture): CpsFuture[T] =
  # Cancelling a CPS future prevents the continuation from running its
  # cleanup. Cancel the caller's wait and signal the transport instead.
  if request.finished: return request
  let view = newCpsFuture[T]()
  view.ensureShared()
  view.pinFutureRuntime()
  request.addCallback(proc() =
    if not view.finished:
      if request.hasError: view.fail(request.getError())
      else: view.completeFrom(request)
  )
  view.addCallback(proc() =
    if view.isCancelled: cancelled.complete()
  )
  view

proc httpAnnounce*(announceUrl: string, params: AnnounceParams,
                  cancelled: CpsVoidFuture = nil): CpsFuture[TrackerResponse] =
  ## Preserve the explicit HTTP-to-HTTPS redirect handoff. A URL already
  ## specifying HTTPS must use verified TLS from the first request.
  let secure = cmpIgnoreCase(parseUri(announceUrl).scheme, "https") == 0
  let stop = trackerStop(cancelled)
  forwardCancellation(webAnnounce(announceUrl, params, stop, secure, not secure), stop)

proc httpsAnnounce*(announceUrl: string, params: AnnounceParams,
                   cancelled: CpsVoidFuture = nil): CpsFuture[TrackerResponse] =
  ## Announce through HTTPS using the route in params. The optional
  ## cancellation signal interrupts the request.
  let stop = trackerStop(cancelled)
  forwardCancellation(webAnnounce(announceUrl, params, stop, true, false), stop)

# ============================================================
# UDP announce (BEP 15)
# ============================================================

proc hasUrlData(parsed: Uri): bool {.inline.} =
  parsed.path.len > 0 or parsed.query.len > 0

proc requiresTrackerUrlData*(announceUrl: string): bool =
  ## A UDP path or query identifies a potentially different service. Never
  ## strip it to turn a BEP 41 URL into a bare BEP 15 tracker.
  let parsed = parseUri(announceUrl)
  cmpIgnoreCase(parsed.scheme, "udp") == 0 and parsed.hasUrlData

proc udpUrlData(parsed: Uri): string =
  # BEP 41 options begin at byte 98 on announce only. Preserve escaped
  # octets, repeated query keys and their order. Never send the fragment.
  var data = parsed.path
  if parsed.query.len > 0: data.add("?" & parsed.query)
  if data.len == 0: return
  let chunks = 1 + (data.len - 1) div 255
  if data.len > 65507 - 98 or data.len + 2 * chunks > 65507 - 98:
    raise newException(TrackerError, "UDP tracker path and query exceed one datagram")
  result = newStringOfCap(data.len + 2 * chunks)
  var pos = 0
  while pos < data.len:
    let size = min(255, data.len - pos)
    result.add(char(2))
    result.add(char(size))
    result.add(data.substr(pos, pos + size - 1))
    pos += size

proc udpAnnounceRequest(announceUrl: string, params: AnnounceParams,
                        cancelled: CpsVoidFuture, probe: TrackerProbe = TrackerProbe()): CpsFuture[TrackerResponse] {.cps, nosinks.} =
  let parsed: Uri = parseUri(announceUrl)
  if params.disableTrackerUrlData and parsed.hasUrlData:
    raise newException(TrackerError, "UDP tracker requires BEP 41 URL data")
  let host: string = parsed.hostname
  let port = if parsed.port.len > 0: parseInt(parsed.port) else: 6969
  let options = udpUrlData(parsed)

  let resolved = await connectTracker(host, port, true, cancelled, params.route,
    publicEndpointsOnly = params.publicEndpointsOnly, probe = probe)
  let sock: UdpSocket = resolved.sock
  let ip: string = resolved.ip

  var annRespData: string = ""
  try:
    let connectionId = resolved.connectionId

    # Announce request
    var announceReq = newStringOfCap(98 + options.len)
    announceReq.writeUint64BE(connectionId)
    announceReq.writeUint32BE(UdpAnnounceAction)
    announceReq.writeUint32BE(resolved.transaction + 1)
    # info_hash (20 bytes)
    for b in params.infoHash:
      announceReq.add(char(b))
    # peer_id (20 bytes)
    for b in params.peerId:
      announceReq.add(char(b))
    # downloaded (8 bytes)
    announceReq.writeUint64BE(uint64(params.downloaded))
    # left (8 bytes)
    announceReq.writeUint64BE(uint64(params.left))
    # uploaded (8 bytes)
    announceReq.writeUint64BE(uint64(params.uploaded))
    # event (4 bytes)
    let eventCode: uint32 = case params.event
      of teNone: 0
      of teCompleted: 1
      of teStarted: 2
      of teStopped: 3
    announceReq.writeUint32BE(eventCode)
    # ip address (4 bytes, 0 = default)
    announceReq.writeUint32BE(0)
    # key (4 bytes, random)
    announceReq.writeUint32BE(btRandU32())
    # num_want (4 bytes)
    announceReq.writeInt32BE(int32(params.numWant))
    # port (2 bytes)
    let advertised = params.forEndpoint(ip).port
    announceReq.add(char((advertised shr 8).byte))
    announceReq.add(char((advertised and 0xFF).byte))
    announceReq.add(options)

    annRespData = await sock.requestTrackerPacket(announceReq, ip, port, cancelled)
  except CatchableError as e:
    raise newException(TrackerError, e.msg)
  finally:
    resolved.close()

  var resp: TrackerResponse
  resp.interval = readInt32BE(annRespData, 8).int
  resp.incomplete = readInt32BE(annRespData, 12).int  # leechers
  resp.complete = readInt32BE(annRespData, 16).int     # seeders
  if ':' in ip:
    resp.peers = parseCompactPeers6(annRespData[20..^1])
  else:
    resp.peers = parseCompactPeers(annRespData[20..^1])
  return move(resp)

proc udpAnnounce*(announceUrl: string, params: AnnounceParams,
                  cancelled: CpsVoidFuture = nil): CpsFuture[TrackerResponse] =
  ## Announce to a UDP tracker. Cancelling the returned future also
  ## interrupts an in-flight connection and releases its socket.
  let stop = trackerStop(cancelled)
  forwardCancellation(udpAnnounceRequest(announceUrl, params, stop), stop)

# ============================================================
# HTTP/HTTPS/UDP scrape (BEP 48)
# ============================================================

proc webScrape(url: string, infoHash: array[20, byte], cancelled: CpsVoidFuture,
               route: NetworkRoute, secure: bool, probe: TrackerProbe = TrackerProbe(),
               publicEndpointsOnly = false): CpsFuture[ScrapeInfo] {.cps, nosinks.} =
  let params = AnnounceParams(infoHash: infoHash, route: route, publicEndpointsOnly: publicEndpointsOnly)
  let body = await trackerGet(url, params, cancelled, secure, true, false, probe)
  var stats: ScrapeInfo
  try: stats = parseScrapeResponse(body, infoHash)
  except CatchableError as err: raise newException(TrackerError, err.msg)
  return stats

proc httpScrape*(announceUrl: string, infoHash: array[20, byte],
                  cancelled: CpsVoidFuture = nil, route: NetworkRoute = NetworkRoute()): CpsFuture[ScrapeInfo] =
  ## Derive the scrape URL from the HTTP announce URL and fetch counts
  ## for one swarm. Redirects retain the supplied network route.
  let secure = cmpIgnoreCase(parseUri(announceUrl).scheme, "https") == 0
  let stop = trackerStop(cancelled)
  forwardCancellation(webScrape(announceUrl, infoHash, stop, route, secure), stop)

proc httpsScrape*(announceUrl: string, infoHash: array[20, byte],
                  cancelled: CpsVoidFuture = nil, route: NetworkRoute = NetworkRoute()): CpsFuture[ScrapeInfo] =
  ## Fetch one swarm's scrape counts over HTTPS. The optional cancellation
  ## signal interrupts the request. Redirects must retain HTTPS.
  let stop = trackerStop(cancelled)
  forwardCancellation(webScrape(announceUrl, infoHash, stop, route, true), stop)

proc udpScrapeRequest(announceUrl: string, infoHash: array[20, byte],
                      cancelled: CpsVoidFuture, route: NetworkRoute,
                      probe: TrackerProbe = TrackerProbe(),
                      publicEndpointsOnly = false): CpsFuture[ScrapeInfo] {.cps, nosinks.} =
  let parsed: Uri = parseUri(announceUrl)
  let host: string = parsed.hostname
  let port = if parsed.port.len > 0: parseInt(parsed.port) else: 6969

  let resolved = await connectTracker(host, port, true, cancelled, route, publicEndpointsOnly, probe)
  let sock: UdpSocket = resolved.sock
  let ip: string = resolved.ip

  var scrapeRespData: string = ""

  try:
    let connectionId = resolved.connectionId

    # Scrape request: connection_id(8) + action(4) + transaction_id(4) + info_hash(20)
    var scrapeReq = newStringOfCap(36)
    scrapeReq.writeUint64BE(connectionId)
    scrapeReq.writeUint32BE(UdpScrapeAction)
    scrapeReq.writeUint32BE(resolved.transaction + 1)
    var ihStr = newString(20)
    copyMem(addr ihStr[0], unsafeAddr infoHash[0], 20)
    scrapeReq.add(ihStr)
    scrapeRespData = await sock.requestTrackerPacket(scrapeReq, ip, port, cancelled)
  except CatchableError as e:
    raise newException(TrackerError, e.msg)
  finally:
    resolved.close()

  # Response: action(4) + transaction_id(4) + seeders(4) + completed(4) + leechers(4)
  return ScrapeInfo(
    complete: readUint32BE(scrapeRespData, 8).int,
    downloaded: readUint32BE(scrapeRespData, 12).int,
    incomplete: readUint32BE(scrapeRespData, 16).int
  )

proc udpScrape*(announceUrl: string, infoHash: array[20, byte],
                  cancelled: CpsVoidFuture = nil, route: NetworkRoute = NetworkRoute()): CpsFuture[ScrapeInfo] =
  ## Scrape a UDP tracker (BEP 15). Cancelling the returned future also
  ## interrupts an in-flight connection and releases its socket.
  let stop = trackerStop(cancelled)
  forwardCancellation(udpScrapeRequest(announceUrl, infoHash, stop, route), stop)

# ============================================================
# Unified dispatch
# ============================================================

proc dispatchScrape(announceUrl: string, infoHash: array[20, byte], cancelled: CpsVoidFuture,
                    route: NetworkRoute, publicEndpointsOnly: bool): CpsFuture[ScrapeInfo] {.cps, nosinks.} =
  ## Scrape a tracker (auto-detects HTTP, HTTPS, or UDP).
  let budget = trackerBudget()
  let pool = if budget == nil: nil else: budget.scrapes
  let scheme = parseUri(announceUrl).scheme.toLowerAscii()
  var retry, done: bool
  var reply: ScrapeInfo
  while not done:
    if pool != nil: await admitTracker(pool, infoHash, cancelled, retry)
    try:
      let probe = TrackerProbe(pool: pool, key: infoHash, retry: retry)
      checkRequest(cancelled)
      if scheme == "udp":
        reply = await udpScrapeRequest(announceUrl, infoHash, cancelled, route, probe, publicEndpointsOnly)
      elif scheme in ["https", "http"]:
        reply = await webScrape(announceUrl, infoHash, cancelled, route, scheme == "https", probe, publicEndpointsOnly)
      else:
        raise newException(TrackerError, "Unsupported tracker protocol")
      done = true
    except TrackerProbeDeferred:
      retry = true
    finally:
      if pool != nil: pool.finishTracker(infoHash)
  return reply

proc dispatchAnnounce(announceUrl: string, params: AnnounceParams, cancelled: CpsVoidFuture): CpsFuture[TrackerResponse] {.cps, nosinks.} =
  ## Announce to a tracker (auto-detects HTTP, HTTPS, or UDP).
  let budget = trackerBudget()
  let pool = if budget == nil: nil else: budget.announces
  let scheme = parseUri(announceUrl).scheme.toLowerAscii()
  var retry, done: bool
  var reply: TrackerResponse
  while not done:
    if pool != nil: await admitTracker(pool, params.infoHash, cancelled, retry)
    try:
      let probe = TrackerProbe(pool: pool, key: params.infoHash, retry: retry)
      checkRequest(cancelled)
      if scheme == "udp":
        reply = await udpAnnounceRequest(announceUrl, params, cancelled, probe)
      elif scheme in ["https", "http"]:
        reply = await webAnnounce(announceUrl, params, cancelled, scheme == "https", false, probe)
      else:
        raise newException(TrackerError, "Unsupported tracker protocol")
      done = true
    except TrackerProbeDeferred:
      retry = true
    finally:
      if pool != nil: pool.finishTracker(params.infoHash)
  return move(reply)

proc announce*(announceUrl: string, params: AnnounceParams): CpsFuture[TrackerResponse] =
  ## Announce by HTTP, HTTPS or UDP. Cancellation interrupts pending reads and retries.
  let cancelled = trackerStop()
  forwardCancellation(dispatchAnnounce(announceUrl, params, cancelled), cancelled)

proc scrape*(announceUrl: string, infoHash: array[20, byte], route: NetworkRoute = NetworkRoute(),
             publicEndpointsOnly = false): CpsFuture[ScrapeInfo] =
  ## Scrape by HTTP, HTTPS or UDP. Cancellation interrupts pending reads and retries.
  ## For unconfirmed sources, publicEndpointsOnly checks the numeric destination
  ## before connecting, declines redirects and never bypasses a configured proxy.
  let cancelled = trackerStop()
  forwardCancellation(dispatchScrape(announceUrl, infoHash, cancelled, route, publicEndpointsOnly), cancelled)

proc announceToAll*(urls: seq[string], params: AnnounceParams): CpsFuture[TrackerResponse] {.cps, nosinks.} =
  ## Try announcing to each tracker URL until one succeeds.
  var lastError: string = ""
  var i: int = 0
  while i < urls.len:
    let url: string = urls[i]
    i += 1
    try:
      let resp: TrackerResponse = await announce(url, params)
      return resp
    except CatchableError as e:
      lastError = url & ": " & e.msg
  raise newException(TrackerError, "all trackers failed, last error: " & lastError)

proc announceToAllMerge*(urls: seq[string], params: AnnounceParams): CpsFuture[TrackerResponse] {.cps, nosinks.} =
  ## Announce to ALL trackers in parallel and merge their peer lists.
  ## Each tracker is queried concurrently; results are collected with a timeout.
  var merged = TrackerResponse(complete: -1, incomplete: -1)
  var anySuccess: bool = false
  var lastError: string = ""
  var seen: HashSet[string]

  # Fire all tracker announces in parallel
  var futures: seq[CpsFuture[TrackerResponse]]
  var fi: int = 0
  while fi < urls.len:
    let url: string = urls[fi]
    fi += 1
    futures.add(announce(url, params))

  # Collect results — wait up to 20s for all trackers, but process each as it completes
  var remaining: int = futures.len
  var waitedMs: int = 0
  while remaining > 0 and waitedMs < 20000:
    var ri: int = 0
    while ri < futures.len:
      let trkFut: CpsFuture[TrackerResponse] = futures[ri]
      ri += 1
      if trkFut == nil:
        continue
      if not trkFut.finished:
        continue
      # This future is done — process it
      futures[ri - 1] = nil
      remaining -= 1
      if trkFut.hasError:
        lastError = trkFut.getError().msg
        continue
      let resp: TrackerResponse = trkFut.read()
      if resp.failureReason.len > 0:
        lastError = resp.failureReason
        continue
      anySuccess = true
      if merged.externalIp.len == 0: merged.externalIp = resp.externalIp
      # Merge peers (deduplicate)
      var pi: int = 0
      while pi < resp.peers.len:
        let p: TrackerPeer = resp.peers[pi]
        pi += 1
        let key: string = p.ip & ":" & $p.port
        if key notin seen:
          seen.incl(key)
          merged.peers.add(p)
      # Take best stats
      if resp.complete > merged.complete:
        merged.complete = resp.complete
      if resp.incomplete > merged.incomplete:
        merged.incomplete = resp.incomplete
      # A caller polling the merged set must respect every member.
      merged.interval = max(merged.interval, resp.interval)
      merged.minInterval = max(merged.minInterval, resp.minInterval)
    if remaining > 0:
      await cpsSleep(250)
      waitedMs += 250

  # Cancel any still-running tracker announces
  var ci: int = 0
  while ci < futures.len:
    if futures[ci] != nil and not futures[ci].finished:
      futures[ci].cancel()
    ci += 1

  if not anySuccess:
    raise newException(TrackerError, "all trackers failed, last error: " & lastError)
  return merged
