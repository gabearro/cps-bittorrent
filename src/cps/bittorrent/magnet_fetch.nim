## Bounded, credential-free HTTPS GETs for untrusted magnet exact sources.
## The caller must validate the returned metainfo against the magnet hashes
## before using it, including any tracker or web seed URLs it contains.
import std/[nativesockets, strutils, uri]
import cps/[runtime, eventloop, transform]
import cps/io/[buffered, streams, tcp, timeouts]
import cps/tls/client as tls
import ./[network_route, peer_filter, tracker_exchange]
import ./private/[http_redirect, verified_https]

const
  MaxSourceBytes = 8 * 1024 * 1024
  MaxHeaderBytes = 32 * 1024
  SourceTimeoutMs = 12_000

type
  MagnetSourceError* = object of CatchableError
    ## Source failures contain no URL, credentials or low-level error chain.
  SourceHeaders = object
    length: int
    chunked: bool
    location: string
  SourceResponse = object
    body, location: string

proc publicSourceAddress*(ip: string): bool =
  ## Accept only numeric, unscoped, public unicast destinations. Apply the
  ## same special-use exclusions as untrusted tracker exchange addresses.
  ip.len in 1..45 and ip.allCharsInSet(HexDigits + {':', '.'}) and
    publicTrackerAddress(ip) and ip != "168.63.129.16" # Azure platform IP

proc validEndpointAddress(ip: string, publicOnly: bool): bool =
  if publicOnly: return publicSourceAddress(ip)
  try:
    discard canonicalPeerIp(ip)
    return true
  except ValueError:
    return false

proc validEndpointHost(host: string, publicOnly: bool): bool =
  if host.len notin 1..253: return false
  if ':' in host or host.allCharsInSet(Digits + {'.'}):
    return validEndpointAddress(host, publicOnly)
  for label in host.split('.'):
    if label.len notin 1..63 or label[0] == '-' or label[^1] == '-' or
        not label.allCharsInSet(Letters + Digits + {'-'}): return false
  if not publicOnly: return true
  let dot = host.rfind('.')
  if dot < 0: return false
  let suffix = host[dot+1..^1].toLowerAscii
  suffix.len > 1 and suffix[0] in Letters and suffix notin [
    "local", "localhost", "internal", "lan", "home", "arpa", "onion",
    "invalid", "test", "example"]

proc validPublicHost*(host: string): bool =
  ## Accept an unbracketed public IP literal or a fully qualified DNS name.
  validEndpointHost(host, true)

proc validMagnetSourceUrl*(url: string): bool =
  ## Syntax and literal check only. DNS results are checked separately at
  ## connect time, including on redirects back to the same hostname.
  if url.len notin 9..2048 or cmpIgnoreCase(url[0..<8], "https://") != 0:
    return false
  # Reuse the authority, userinfo, control character and escape checks.
  validTrackerUrl("https://" & url[8..^1]) and validPublicHost(parseUri(url).hostname)

proc nextSource(base, location: string, count: int): string =
  # Check the raw authority first. URI normalization can erase empty userinfo.
  if (location.startsWith("//") and not validMagnetSourceUrl("https:" & location)) or
      (location.toLowerAscii.startsWith("https://") and not validMagnetSourceUrl(location)):
    raise newException(MagnetSourceError, "Invalid metadata redirect")
  result = $redirectTarget(base, location, count)
  if not validMagnetSourceUrl(result):
    raise newException(MagnetSourceError, "Invalid metadata redirect")

proc sourceRequest(origin: Uri): string =
  let host = if ':' in origin.hostname: "[" & origin.hostname & "]" else: origin.hostname
  let authority = if origin.port.len > 0: host & ":" & origin.port else: host
  var path = if origin.path.len > 0: origin.path else: "/"
  if origin.query.len > 0: path.add("?" & origin.query)
  "GET " & path & " HTTP/1.1\r\nHost: " & authority &
    "\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n"

proc malformed() {.noreturn.} =
  raise newException(MagnetSourceError, "Invalid or oversized metadata response")

proc parseHeaders(raw: string): SourceHeaders =
  if raw.len >= MaxHeaderBytes: malformed()
  let lines = raw.split("\r\n")
  let status = lines[0].split(' ', 2)
  if status.len < 2 or status[0] notin ["HTTP/1.0", "HTTP/1.1"] or
      status[1].len != 3 or not status[1].allCharsInSet(Digits): malformed()
  let code = parseInt(status[1])
  if code != 200 and code notin RedirectCodes:
    raise newException(MagnetSourceError, "Metadata server returned HTTP " & $code)
  result.length = -1
  for i in 1..<lines.len:
    let line = lines[i]
    let colon = line.find(':')
    if colon <= 0 or line.find({'\0', '\r', '\n'}) >= 0 or
        line[0..<colon].find({'\0'..' ', '\127'}) >= 0: malformed()
    let value = line[colon+1..^1].strip()
    case line[0..<colon].toLowerAscii
    of "location":
      if result.location.len > 0 or value.len == 0: malformed()
      result.location = value
    of "content-length":
      if result.length >= 0 or value.len notin 1..9 or
          not value.allCharsInSet(Digits): malformed()
      result.length = parseInt(value)
    of "transfer-encoding":
      if result.chunked or cmpIgnoreCase(value, "chunked") != 0: malformed()
      result.chunked = true
    of "content-encoding":
      if code == 200 and cmpIgnoreCase(value, "identity") != 0: malformed()
    else: discard
  if code in RedirectCodes:
    if result.location.len == 0: malformed()
  else:
    result.location = ""
    if result.length > MaxSourceBytes or (result.chunked and result.length >= 0):
      malformed()

proc readSource(stream: AsyncStream): CpsFuture[SourceResponse] {.cps, nosinks.} =
  let reader = newBufferedReader(stream, 16384)
  let raw = await reader.readUntilHeaderEnd(MaxHeaderBytes)
  if reader.atEof: malformed()
  let headers = parseHeaders(raw)
  if headers.location.len > 0:
    return SourceResponse(location: headers.location)
  var body: string
  if headers.chunked:
    var overhead = 0
    while true:
      let line = await reader.readLine("\r\n", MaxHeaderBytes)
      overhead += line.len + 4
      let size = line.split(';', 1)[0].strip()
      if overhead > MaxHeaderBytes or size.len notin 1..8 or
          not size.allCharsInSet(HexDigits): malformed()
      let length = parseHexInt(size)
      if length < 0 or length > MaxSourceBytes - body.len: malformed()
      if length == 0: break
      let chunk = await reader.readExact(length)
      body.add(chunk)
      let ending = await reader.readExact(2)
      if ending != "\r\n": malformed()
    while true:
      let trailer = await reader.readLine("\r\n", MaxHeaderBytes)
      overhead += trailer.len + 2
      if overhead > MaxHeaderBytes or reader.atEof: malformed()
      if trailer.len == 0: break
  elif headers.length >= 0:
    body = await reader.readExact(headers.length)
  else:
    while true:
      let part = await reader.read(16384)
      if part.len == 0: break
      if part.len > MaxSourceBytes - body.len: malformed()
      body.add(part)
  if body.len == 0: malformed()
  return SourceResponse(body: body)

proc closeDial[T](dial: CpsFuture[T]) =
  # A TCP handoff can already be committed when cancellation wins the GET.
  if not dial.finished: dial.cancel()
  if dial.finished:
    if not dial.hasError: dial.read().close()
  else:
    dial.addCallback(proc() =
      if not dial.hasError: dial.read().close())

proc dialEndpoint(host: string, port: int, secure, publicOnly: bool, route: NetworkRoute,
                  filter: PeerIpFilter, opened: CpsFuture[AsyncStream]):
    CpsVoidFuture {.cps, nosinks.} =
  if secure: requireVerifiedHttps()
  let selected = route.prepareRoute()
  let families = [AF_INET, AF_INET6]
  for family in families:
    if opened.finished: return
    let lookup = withTimeout(selected.resolveRouted(host, family), 3000)
    defer: lookup.cancel()
    await waitAll([lookup])
    if lookup.hasError: continue
    let addresses = lookup.read()
    var attempts = 0
    for ip in addresses:
      if opened.finished: return
      if not validEndpointAddress(ip, publicOnly) or filter.blocks(ip): continue
      inc attempts
      if attempts > 2: break
      # Only the vetted numeric address reaches TCP. Verify the origin name
      # separately, even on a bound route and even after a redirect.
      let dial = withTimeout(selected.routedTcpConnect(ip, port), 2500)
      var stream: AsyncStream = nil
      var handedOff = false
      defer:
        if not handedOff:
          if stream != nil: stream.close()
          else: closeDial(dial)
      await waitAll([dial])
      if dial.hasError: continue
      stream = dial.read().AsyncStream
      if secure:
        let encrypted = verifiedHttpsStream(dial.read(), host)
        stream = encrypted.AsyncStream
        await tls.tlsConnect(encrypted)
      if opened.tryClaimHandoff():
        handedOff = true
        opened.completeHandoff(stream)
      return
  raise newException(MagnetSourceError, "No reachable address")

proc openEndpoint(host: string, port: int, secure, publicOnly: bool,
                  route: NetworkRoute, filter: PeerIpFilter,
                  cancelled: CpsVoidFuture): CpsFuture[AsyncStream] =
  if route.isProxied:
    return failedFuture[AsyncStream](newException(MagnetSourceError,
      "Source connections are disabled on proxy routes"))
  if port notin 1..65535 or not validEndpointHost(host, publicOnly):
    return failedFuture[AsyncStream](newException(MagnetSourceError, "Invalid endpoint"))
  if cancelled != nil and cancelled.finished:
    return failedFuture[AsyncStream](newException(MagnetSourceError, "Connection cancelled"))
  let opened = newCpsFuture[AsyncStream]()
  opened.pinFutureRuntime()
  opened.ensureShared()
  let task = dialEndpoint(host, port, secure, publicOnly, route, filter, opened)
  let deadline = waitAllOrSignal([task], SourceTimeoutMs, cancelled)
  deadline.addCallback(proc() =
    if not opened.finished:
      let reason = if cancelled != nil and cancelled.finished: "Connection cancelled"
                   elif not task.finished: "Connection timed out"
                   else: "Connection failed"
      opened.fail(newException(MagnetSourceError, reason)))
  opened.addCallback(proc() =
    if opened.hasError: task.cancel())
  opened

proc openPublicStream*(host: string, port: int, secure: bool,
                       route: NetworkRoute = NetworkRoute(), filter: PeerIpFilter = nil,
                       cancelled: CpsVoidFuture = nil): CpsFuture[AsyncStream] =
  ## Open a vetted public endpoint, optionally with verified TLS for HTTP/1.1.
  ## Completing cancelled aborts a pending open. The caller owns a successful
  ## stream and must close it, including if cancellation races with delivery.
  openEndpoint(host, port, secure, true, route, filter, cancelled)

proc openTrackerStream*(host: string, port: int, secure: bool,
                        route: NetworkRoute = NetworkRoute(), filter: PeerIpFilter = nil,
                        cancelled: CpsVoidFuture = nil): CpsFuture[AsyncStream] =
  ## Explicitly configured WS/WSS trackers may use local endpoints. Never use
  ## this for automatic metadata requests or peer-suggested destinations.
  openEndpoint(host, port, secure, false, route, filter, cancelled)

proc requestSource(origin: Uri, dial: CpsFuture[AsyncStream]):
    CpsFuture[SourceResponse] {.cps, nosinks.} =
  defer: closeDial(dial)
  let stream = await dial
  await stream.write(sourceRequest(origin))
  let reading = readSource(stream)
  defer: reading.cancel()
  return await reading

proc getSource(url: string, route: NetworkRoute, filter: PeerIpFilter):
    CpsFuture[string] {.cps, nosinks.} =
  let selected = route.prepareRoute()
  var current = url
  var redirects = 0
  while true:
    let origin = parseUri(current)
    let port = if origin.port.len == 0: 443 else: parseInt(origin.port)
    let dial = openPublicStream(origin.hostname, port, true, selected, filter)
    let request = requestSource(origin, dial)
    defer: request.cancel()
    let response = await request
    if response.location.len == 0: return response.body
    current = nextSource(current, response.location, redirects)
    inc redirects

proc finishSource(pending: CpsFuture[string], cancelled: CpsVoidFuture,
                  timeoutMs = SourceTimeoutMs): CpsFuture[string] {.cps.} =
  # Never forward a transport exception or its chain. DNS, TLS and redirect
  # errors may contain private URL components or local network details.
  defer: pending.cancel()
  await waitAllOrSignal([pending], timeoutMs, cancelled)
  if not pending.finished:
    if cancelled != nil and cancelled.finished:
      raise newException(MagnetSourceError, "Metadata request cancelled")
    raise newException(MagnetSourceError, "Metadata request timed out")
  if pending.hasError:
    let err = pending.getError()
    if err of MagnetSourceError: raise newException(MagnetSourceError, err.msg)
    raise newException(MagnetSourceError, "HTTPS metadata request failed")
  return pending.read()

proc fetchMagnetSource*(url: string, route: NetworkRoute = NetworkRoute(),
                        filter: PeerIpFilter = nil,
                        cancelled: CpsVoidFuture = nil,
                        timeoutMs: int = SourceTimeoutMs): CpsFuture[string] =
  ## Fetch up to 8 MiB of raw metadata. One deadline (at most 12 seconds)
  ## covers DNS, connection, TLS, redirects and the response body.
  ## Complete cancelled or cancel the returned future to abort the request.
  ## Proxy-side DNS cannot guarantee a public destination. Never resolve a
  ## target locally or fall back to a direct connection on a proxy route.
  if route.isProxied:
    return failedFuture[string](newException(MagnetSourceError,
      "HTTPS metadata sources are disabled on proxy routes"))
  if not validMagnetSourceUrl(url):
    return failedFuture[string](newException(MagnetSourceError,
      "Invalid public HTTPS metadata source"))
  if cancelled != nil and cancelled.finished:
    return failedFuture[string](newException(MagnetSourceError, "Metadata request cancelled"))
  if timeoutMs <= 0:
    return failedFuture[string](newException(MagnetSourceError, "Metadata request timed out"))
  finishSource(getSource(url, route, filter), cancelled, min(timeoutMs, SourceTimeoutMs))
