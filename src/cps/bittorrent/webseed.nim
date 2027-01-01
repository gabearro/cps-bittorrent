## HTTP and HTTPS web seeds.
##
## BEP 19 url-list mirrors accept file-relative HTTP Range headers.
## BEP 17 httpseeds scripts accept piece-relative ranges in the query.
##
## API:
##   httpRangeRequest(url, start, end) — one-shot range fetch (opens + closes connection)
##   openWebSeedConn(url) / fetchRange(conn, ...) / close(conn) — persistent connection

import std/[strutils, uri, monotimes, sets]
import cps/runtime
import cps/transform
import cps/io/streams
import cps/io/tcp
import cps/io/buffered
import cps/tls/client as tls
import metainfo
import network_route
import magnet_fetch
import peer_filter
import ./private/http_redirect
import ./private/verified_https

type
  WebSeedError* = object of CatchableError
    retryAfterSeconds*: int

  WebSeedKind* = enum
    wskUrlList
    wskHttpSeed

  WebSeedState* = enum
    wssIdle
    wssDownloading
    wssFailed

  WebSeed* = ref object
    url*: string
    kind*: WebSeedKind
    fileBase: string
    state*: WebSeedState
    failCount*: int
    lastError*: string
    retryAtNs: int64

  WebSeedRange* = object
    ## An HTTP response mapped to one or more byte ranges of a piece.
    url*: string
    kind*: WebSeedKind
    rangeStart*: int64
    rangeEnd*: int64
    pieceOffset*: int
    spans: seq[tuple[offset, length: int]]

  WebSeedConn* = ref object
    ## Persistent HTTP/1.1 connection to a web seed host.
    ## Use for downloading multiple ranges without reconnecting.
    stream*: AsyncStream
    reader: BufferedReader
    hostHeader: string
    useTls: bool
    responses: int
    closed*: bool
    pending: CpsFuture[string]
    route: NetworkRoute
    publicOnly: bool
    filter: PeerIpFilter
    redirectOpening: CpsFuture[WebSeedConn]

proc newWebSeed*(url: string, kind = wskUrlList): WebSeed =
  ## Construct a seed from a script URL or an already rooted file URL.
  WebSeed(url: url, state: wssIdle, kind: kind)

proc recordFailure*(seed: WebSeed, reason: string, retryAfterSeconds = 0) =
  ## Respect a BEP 17 script's explicit busy response. Otherwise back off
  ## after repeated errors. Preserve the existing BEP 19 retry schedule.
  seed.state = wssFailed
  inc seed.failCount
  seed.lastError = reason
  let delayMs =
    if seed.kind == wskUrlList: min(60_000, 500 shl min(seed.failCount - 1, 7)).int64
    elif retryAfterSeconds > 0: min(retryAfterSeconds.int64, high(int32).int64) * 1000
    else: 30_000'i64 shl clamp(seed.failCount - 3, 0, 5)
  seed.retryAtNs = getMonoTime().ticks + delayMs * 1_000_000

proc retryDelayMs*(seed: WebSeed): int =
  ## Monotonic time remaining before the next request.
  if seed.retryAtNs != 0:
    let remaining = seed.retryAtNs - getMonoTime().ticks
    if remaining > 0: result = int(min(high(int).int64, (remaining + 999_999) div 1_000_000))

proc recordSuccess*(seed: WebSeed) =
  ## A successful transfer starts a new retry interval.
  seed.state = wssIdle
  seed.failCount = 0
  seed.lastError = ""
  seed.retryAtNs = 0

# ------------------------------------------------------------------
# URL helpers
# ------------------------------------------------------------------

proc appendPath(baseUrl, encodedPath: string): string {.inline.} =
  ## Keep authentication query bytes intact when appending path components.
  let stop = baseUrl.find({'?', '#'})
  result = if stop < 0: baseUrl else: baseUrl[0 ..< stop]
  if not result.endsWith("/"): result.add('/')
  result.add(encodedPath)
  if stop >= 0: result.add(baseUrl[stop .. ^1])

proc supportedSeedUrl(url: string): bool =
  let scheme = url.find("://")
  scheme in 4..5 and url[0 ..< scheme].toLowerAscii() in ["http", "https"] and
    url.find({'\x00'..' ', '\x7f'}) == -1

proc withoutFragment(url: string): string =
  let fragment = url.find('#')
  if fragment < 0: url else: url[0 ..< fragment]

proc webSeedSources*(meta: TorrentMetainfo,
                     kinds = {wskUrlList, wskHttpSeed}): seq[WebSeed] =
  ## File mirrors are rooted at the torrent's name for a multi-file layout.
  ## Preserve the original URL for display, diagnostics and source identity.
  # A repeated script must not evade its own server-specified busy delay.
  var seen: HashSet[string]
  if wskUrlList in kinds:
    for url in meta.urlList:
      if not supportedSeedUrl(url) or seen.containsOrIncl(withoutFragment(url)): continue
      let seed = newWebSeed(url)
      if meta.info.multiFile or meta.info.files.len > 1:
        seed.fileBase = appendPath(url, encodeUrl(meta.info.name, usePlus = false))
      result.add(seed)
  if wskHttpSeed in kinds:
    seen.clear()
    for url in meta.httpSeeds:
      if supportedSeedUrl(url) and not seen.containsOrIncl(withoutFragment(url)):
        result.add(newWebSeed(url, wskHttpSeed))

proc encodePathComponents(path: string): string =
  ## URL-encode each path component, preserving '/' separators.
  var first = true
  for part in path.split('/'):
    if not first: result.add('/')
    result.add(encodeUrl(part, usePlus = false))
    first = false

proc singleFileWebSeedUrl(baseUrl, filePath: string): string =
  ## For single-file torrents, append file name if the base URL is a directory.
  let parsed = parseUri(baseUrl)
  if parsed.path.len == 0 or parsed.path.endsWith("/"):
    appendPath(baseUrl, encodeUrl(filePath, usePlus = false))
  else:
    baseUrl

# ------------------------------------------------------------------
# Range URL building
# ------------------------------------------------------------------

proc buildRangeUrl*(baseUrl: string, info: TorrentInfo,
                    pieceIdx, offset, length: int): WebSeedRange =
  ## Map a piece+offset+length to a URL and HTTP byte range.
  ## Single-file: range over the whole file.
  ## Multi-file: range within the file containing the offset.
  let globalStart = int64(pieceIdx) * int64(info.pieceLength) + int64(offset)
  let globalEnd = globalStart + int64(length) - 1

  # A v1 file followed by a synthetic pad still uses the multi-file URL.
  if info.files.len == 1 and not info.multiFile and
      (info.metaVersion == 2 or info.files[0].padLength == 0):
    return WebSeedRange(
      url: singleFileWebSeedUrl(baseUrl, info.files[0].path),
      rangeStart: globalStart,
      rangeEnd: globalEnd,
      pieceOffset: offset)

  var fileStart: int64 = 0
  for fe in info.files:
    let fileEnd = fileStart + fe.length - 1
    if globalStart >= fileStart and globalStart <= fileEnd:
      return WebSeedRange(
        url: appendPath(baseUrl, encodePathComponents(fe.path)),
        rangeStart: globalStart - fileStart,
        rangeEnd: min(globalEnd, fileEnd) - fileStart,
        pieceOffset: offset)
    fileStart += fe.length + fe.padLength
  raise newException(WebSeedError, "range outside file boundaries")

proc buildRangeUrl*(seed: WebSeed, info: TorrentInfo,
                    pieceIdx, offset, length: int): WebSeedRange =
  ## BEP 17 has one script per seed, independent of file boundaries.
  if seed.kind == wskHttpSeed:
    return WebSeedRange(url: seed.url, kind: wskHttpSeed, pieceOffset: offset,
      rangeStart: offset.int64, rangeEnd: offset.int64 + length - 1)
  let base = if seed.fileBase.len > 0: seed.fileBase else: seed.url
  buildRangeUrl(base, info, pieceIdx, offset, length)

proc nextHttpSeedRange*(info: TorrentInfo, piece: int, ranges: var seq[WebSeedRange],
                        index: var int, quantum: int): WebSeedRange =
  ## Coalesce missing blocks after applying the live bandwidth budget.
  ## A partial response consists of the concatenation of the requested spans.
  if quantum <= 0 or index notin 0 ..< ranges.len or piece notin 0 ..< info.pieceCount:
    raise newException(WebSeedError, "invalid HTTP seed request")
  result.kind = wskHttpSeed
  result.pieceOffset = ranges[index].pieceOffset
  result.url = withoutFragment(ranges[index].url)
  # Only the first '?' opens the query. A later one may be part of a value.
  let query = result.url.find('?')
  if query < 0: result.url.add('?')
  elif query < result.url.high and result.url[^1] != '&': result.url.add('&')
  let hash = if info.infoHashV1 != default(array[20, byte]): info.infoHashV1
             else: info.infoHash
  result.url.add("info_hash=" & TorrentInfo(infoHash: hash).infoHashUrlEncoded &
                 "&piece=" & $piece)
  let payload = info.pieceSize(piece)
  var total = 0
  var nextOffset = 0
  while index < ranges.len and total < quantum and result.spans.len < 64:
    if ranges[index].kind != wskHttpSeed or ranges[index].pieceOffset < nextOffset or
        ranges[index].rangeStart != ranges[index].pieceOffset or
        ranges[index].rangeEnd < ranges[index].rangeStart or ranges[index].rangeEnd >= payload:
      raise newException(WebSeedError, "invalid HTTP seed span")
    let available = int(ranges[index].rangeEnd - ranges[index].rangeStart + 1)
    let take = min(available, quantum - total)
    result.spans.add((ranges[index].pieceOffset, take))
    total += take
    nextOffset = ranges[index].pieceOffset + take
    if take == available:
      inc index
    else:
      ranges[index].rangeStart += take
      ranges[index].pieceOffset += take
  result.rangeEnd = total.int64 - 1
  # Never request a synthetic v1/hybrid padding suffix over the network.
  if result.spans.len != 1 or result.pieceOffset != 0 or total != info.pieceSpanSize(piece):
    result.url.add("&ranges=")
    for i, span in result.spans:
      if i > 0: result.url.add(',')
      result.url.add($span.offset & "-" & $(span.offset + span.length - 1))

proc copyRange*(request: WebSeedRange, data: var string, body: string) =
  ## Scatter the script's concatenated ranges without overwriting peer blocks.
  var start = 0
  template copySpan(offset, length: int) =
    if length <= 0 or offset < 0 or offset > data.len - length or start > body.len - length:
      raise newException(WebSeedError, "invalid response span")
    copyMem(addr data[offset], unsafeAddr body[start], length)
    start += length
  if request.kind == wskHttpSeed:
    for span in request.spans: copySpan(span.offset, span.length)
  else:
    copySpan(request.pieceOffset, body.len)
  if start != body.len: raise newException(WebSeedError, "incorrect response length")

proc buildPieceRanges*(baseUrl: string, info: TorrentInfo,
                       pieceIdx, pieceLength: int,
                       maxChunk: int = 16384): seq[WebSeedRange] =
  ## Build byte-range requests covering an entire piece.
  ## Handles multi-file torrents where a piece spans file boundaries.
  if pieceLength <= 0:
    return @[]
  if maxChunk <= 0:
    raise newException(WebSeedError, "invalid maxChunk")

  var pieceOffset = 0
  while pieceOffset < pieceLength:
    let reqLen = min(maxChunk, pieceLength - pieceOffset)
    let rr = buildRangeUrl(baseUrl, info, pieceIdx, pieceOffset, reqLen)
    let actualLen = int(rr.rangeEnd - rr.rangeStart + 1)
    if actualLen <= 0:
      raise newException(WebSeedError, "empty range for piece request")
    result.add(rr)
    pieceOffset += actualLen

# ------------------------------------------------------------------
# HTTP connection
# ------------------------------------------------------------------

type
  ParsedUrl = tuple[host: string, port: int, useTls: bool, requestPath, hostHeader: string]

proc parseUrl(url: string): ParsedUrl =
  if url.find({'\x00'..' ', '\x7f'}) >= 0:
    raise newException(WebSeedError, "invalid characters in web seed URL")
  let parsed = parseUri(url)
  let scheme = parsed.scheme.toLowerAscii()
  if parsed.hostname.len == 0:
    raise newException(WebSeedError, "missing host in URL: " & url)
  if scheme.len > 0 and scheme notin ["http", "https"]:
    raise newException(WebSeedError, "unsupported scheme: " & scheme)
  let useTls = scheme == "https"
  let port = if parsed.port.len > 0: parseInt(parsed.port)
             elif useTls: 443
             else: 80
  let path = if parsed.path.len > 0: parsed.path else: "/"
  let requestPath = if parsed.query.len > 0: path & "?" & parsed.query else: path
  var hostHeader = if ':' in parsed.hostname: "[" & parsed.hostname & "]" else: parsed.hostname
  if parsed.port.len > 0: hostHeader.add(":" & parsed.port)
  (parsed.hostname, port, useTls, requestPath, hostHeader)

proc closeStream(conn: WebSeedConn) =
  if conn != nil and not conn.closed:
    conn.closed = true
    let opening = move(conn.redirectOpening)
    if opening != nil:
      if not opening.finished: opening.cancel()
      if opening.finished and not opening.hasError: opening.read().closeStream()
    conn.stream.close()

proc close*(conn: WebSeedConn) =
  ## Close the web seed connection and interrupt an outstanding HTTP read.
  if conn == nil: return
  let pending = move(conn.pending)
  conn.closeStream()
  # Older TCP streams unregister the fd without waking suspended reads.
  if pending != nil and not pending.finished: pending.cancel()

proc readyForRequest(conn: WebSeedConn): bool {.inline.} =
  # A caller awaiting the response can resume before the cleanup callback.
  # A successful future already means the previous body was fully consumed.
  let pending = conn.pending
  pending == nil or (pending.finished and not pending.hasError)

proc canReuse*(conn: WebSeedConn): bool =
  ## Only a completed, exactly framed response can be followed by another GET.
  conn != nil and not conn.closed and conn.responses > 0 and
    conn.readyForRequest and not conn.reader.atEof

proc atResponseBoundary(reader: BufferedReader): bool {.inline.} =
  # Requests are serialized. Any bytes past the body disqualify the
  # connection, so discarding them on an older reader is safe.
  when compiles(reader.available):
    reader.available == 0
  else:
    reader.drainBuffer().len == 0

proc cancelOnAbort(opened: CpsFuture[WebSeedConn], operation: CpsFuture[TcpStream] | CpsVoidFuture) =
  opened.addCallback(proc() =
    if opened.isCancelled: operation.cancel())

proc publishConnection(opened: CpsFuture[WebSeedConn], conn: WebSeedConn) =
  # A completed connect can win its own cancellation race while the caller
  # has already abandoned the open. Close that socket instead of losing it.
  opened.addCallback(proc() =
    if opened.isCancelled: conn.close())
  opened.complete(conn)

proc stopPublicDial(opened: CpsFuture[WebSeedConn], stop: CpsVoidFuture) =
  opened.addCallback(proc() =
    if opened.isCancelled and not stop.finished: stop.complete())

proc connectWebSeed(url: string, opened: CpsFuture[WebSeedConn], route: NetworkRoute,
                    publicOnly: bool, filter: PeerIpFilter): CpsVoidFuture {.cps.} =
  var stream: AsyncStream
  try:
    let pu = parseUrl(url)
    if publicOnly:
      if not pu.useTls or not validMagnetSourceUrl(url):
        raise newException(WebSeedError, "Invalid public HTTPS web seed")
      let abort = newCpsVoidFuture()
      abort.ensureShared()
      opened.stopPublicDial(abort)
      stream = await openPublicStream(pu.host, pu.port, true, route, filter, abort)
      opened.publishConnection(WebSeedConn(stream: stream, route: route, publicOnly: true,
        filter: filter, reader: newBufferedReader(stream, 65536), hostHeader: pu.hostHeader,
        useTls: true))
      return
    if pu.useTls: requireVerifiedHttps()
    let connecting = route.routedTcpConnect(pu.host, pu.port)
    opened.cancelOnAbort(connecting)
    let socket = await connecting
    stream = socket.AsyncStream
    if pu.useTls and not opened.isCancelled:
      let secure = verifiedHttpsStream(socket, pu.host)
      stream = secure.AsyncStream
      let handshake = tls.tlsConnect(secure)
      opened.cancelOnAbort(handshake)
      await handshake
    opened.publishConnection(WebSeedConn(stream: stream, route: route,
      reader: newBufferedReader(stream, 65536), hostHeader: pu.hostHeader,
      useTls: pu.useTls))
  except CatchableError as err:
    if stream != nil: stream.close()
    opened.fail(err)

proc openWebSeedConn*(url: string, route: NetworkRoute = NetworkRoute(),
                      publicOnly = false, filter: PeerIpFilter = nil): CpsFuture[WebSeedConn] =
  ## Open a persistent HTTP/1.1 connection. Cancelling during DNS, TCP or TLS
  ## aborts the active operation and releases any socket it already acquired.
  result = newCpsFuture[WebSeedConn]()
  result.ensureShared()
  result.pinFutureRuntime()
  discard connectWebSeed(url, result, route, publicOnly, filter)

proc parseStatusCode(statusLine: string): int =
  ## Extract status code from an HTTP status line without allocating a seq.
  let spaceIdx = statusLine.find(' ')
  if spaceIdx < 0:
    raise newException(WebSeedError, "malformed status line")
  let codeStart = spaceIdx + 1
  let secondSpace = statusLine.find(' ', codeStart)
  let codeEnd = if secondSpace > 0: secondSpace else: statusLine.len
  let code = statusLine[codeStart ..< codeEnd]
  if code.len != 3 or not code.allCharsInSet(Digits):
    raise newException(WebSeedError, "invalid HTTP status code")
  parseInt(code)

proc parseLength(value: string): int =
  if value.len > 0 and value.allCharsInSet(Digits):
    try: return parseInt(value)
    except ValueError: discard
  raise newException(WebSeedError, "invalid Content-Length")

proc hasToken(value, token: string): bool =
  for part in value.split(','):
    if cmpIgnoreCase(part.strip(), token) == 0: return true

proc scriptBusy(body: string): ref WebSeedError =
  let seconds = body.strip()
  result = newException(WebSeedError, "HTTP 503 (invalid retry interval)")
  if seconds.len notin 1..10 or not seconds.allCharsInSet(Digits): return
  let delay = parseBiggestInt(seconds)
  if delay <= 0 or delay > high(int32): return
  result.retryAfterSeconds = int(delay)
  result.msg = "HTTP 503 (retry in " & $delay & " seconds)"

proc readChunked(reader: BufferedReader, maxBody: int): CpsFuture[string] {.cps.} =
  # Script responses are often streamed. Limit framing overhead as well as
  # decoded bytes, and consume trailers before making the connection reusable.
  var body: string
  var overhead = 0
  while true:
    let line = await reader.readLine("\r\n")
    overhead += line.len + 4
    let size = line.split(';', 1)[0].strip()
    if overhead > 65_536 or size.len notin 1..8 or not size.allCharsInSet(HexDigits):
      raise newException(WebSeedError, "invalid HTTP chunk header")
    let length = parseHexInt(size)
    if length < 0 or length > maxBody - body.len:
      raise newException(WebSeedError, "HTTP chunk exceeds response limit")
    if length == 0: break
    var chunk = await reader.readExact(length)
    if body.len == 0: body = move(chunk)
    else: body.add(chunk)
    let ending = await reader.readExact(2)
    if ending != "\r\n": raise newException(WebSeedError, "invalid HTTP chunk delimiter")
  while true:
    let trailer = await reader.readLine("\r\n")
    overhead += trailer.len + 2
    if overhead > 65_536 or reader.atEof:
      raise newException(WebSeedError, "invalid HTTP chunk trailers")
    if trailer.len == 0: break
  return move(body)

proc redirectWebSeed(conn: WebSeedConn, base: string, count: int): CpsFuture[string] {.cps.} =
  # Never reuse an unread response or a different origin's persistent
  # connection. Keep a pending dial owned by the original cancellation path.
  var location = ""
  var headerBytes = 0
  while true:
    let line = await conn.reader.readLine("\r\n")
    headerBytes += line.len + 2
    if headerBytes > 65_536: raise newException(WebSeedError, "HTTP headers too large")
    if line.len == 0: break
    let colon = line.find(':')
    if colon > 0 and cmpIgnoreCase(line[0 ..< colon].strip(), "location") == 0:
      if location.len > 0: raise newException(WebSeedError, "Multiple HTTP redirect locations")
      location = line[colon + 1 .. ^1].strip()
  var destination = ""
  try:
    destination = $redirectTarget(base, location, count)
  except ValueError as err:
    raise newException(WebSeedError, err.msg)
  if conn.closed: raise newException(ConnectionClosedError, "web seed connection closed")
  conn.stream.close()
  conn.redirectOpening = openWebSeedConn(destination, conn.route, conn.publicOnly, conn.filter)
  let next = await conn.redirectOpening
  conn.redirectOpening = nil
  if conn.closed:
    next.closeStream()
    raise newException(ConnectionClosedError, "web seed connection closed")
  conn.stream = next.stream
  conn.reader = next.reader
  conn.hostHeader = next.hostHeader
  conn.useTls = next.useTls
  return destination

proc requestRange(conn: WebSeedConn, url: string,
                  rangeStart, rangeEnd: int64, kind: WebSeedKind,
                  redirects: int = 0): CpsFuture[string] {.cps.} =
  if conn.closed: raise newException(ConnectionClosedError, "web seed connection closed")
  let pu = parseUrl(url)
  if pu.useTls != conn.useTls or cmpIgnoreCase(pu.hostHeader, conn.hostHeader) != 0:
    raise newException(WebSeedError, "web seed connection belongs to another origin")
  let expectedLen = int(rangeEnd - rangeStart + 1)
  let rangeHeader = if kind == wskHttpSeed: ""
                    else: "Range: bytes=" & $rangeStart & "-" & $rangeEnd & "\r\n"
  let request = "GET " & pu.requestPath & " HTTP/1.1\r\n" &
                "Host: " & pu.hostHeader & "\r\n" &
                rangeHeader &
                "Accept-Encoding: identity\r\n\r\n"
  await conn.stream.write(request)
  let statusLine = await conn.reader.readLine("\r\n")
  if statusLine.len == 0:
    raise newException(ConnectionClosedError, "web seed closed an idle connection")
  let http11 = statusLine.startsWith("HTTP/1.1 ")
  if not http11 and not statusLine.startsWith("HTTP/1.0 "):
    raise newException(WebSeedError, "invalid HTTP response")
  let statusCode = parseStatusCode(statusLine)
  if statusCode in RedirectCodes:
    let destination = await conn.redirectWebSeed(url, redirects)
    return await conn.requestRange(destination, rangeStart, rangeEnd, kind, redirects + 1)
  if (kind == wskHttpSeed and statusCode notin [200, 503]) or
      (kind == wskUrlList and statusCode notin [200, 206]):
    raise newException(WebSeedError, "HTTP " & $statusCode)

  var contentLength = -1
  var keepAlive = http11
  var connectionClose = false
  var chunked = false
  var headerBytes = 0
  while true:
    let line = await conn.reader.readLine("\r\n")
    headerBytes += line.len + 2
    if headerBytes > 65_536: raise newException(WebSeedError, "HTTP headers too large")
    if line.len == 0: break
    let colon = line.find(':')
    if colon > 0:
      let name = line[0 ..< colon].strip().toLowerAscii()
      let value = line[colon + 1 .. ^1].strip()
      case name
      of "content-length":
        let size = parseLength(value)
        if size < 0 or (contentLength >= 0 and contentLength != size):
          raise newException(WebSeedError, "invalid Content-Length")
        contentLength = size
      of "connection":
        if value.hasToken("close"): connectionClose = true
        if value.hasToken("keep-alive"): keepAlive = true
      of "content-range":
        if statusCode == 206 and not value.toLowerAscii().startsWith(
            "bytes " & $rangeStart & "-" & $rangeEnd & "/"):
          raise newException(WebSeedError, "incorrect Content-Range")
      of "transfer-encoding":
        if not chunked and cmpIgnoreCase(value, "chunked") == 0:
          chunked = true
        elif chunked or cmpIgnoreCase(value, "identity") != 0:
          raise newException(WebSeedError, "unsupported HTTP " & name)
      of "content-encoding":
        if cmpIgnoreCase(value, "identity") != 0:
          raise newException(WebSeedError, "unsupported HTTP " & name)
      else: discard

  # A range-ignoring server can return a whole file. Bound that fallback
  # even for close-delimited bodies without a Content-Length.
  let exact = statusCode == 206 or (kind == wskHttpSeed and statusCode == 200)
  let maxBody = if statusCode == 503: 64
                elif exact: expectedLen
                else: max(expectedLen, 10_000_000)
  if contentLength > maxBody or (chunked and contentLength >= 0) or
      (exact and contentLength >= 0 and contentLength != expectedLen):
    raise newException(WebSeedError, "incorrect HTTP response length")
  var body: string
  if chunked:
    body = await readChunked(conn.reader, maxBody)
  elif contentLength >= 0:
    body = await conn.reader.readExact(contentLength)
  elif connectionClose or not keepAlive:
    body = conn.reader.drainBuffer()
    while body.len <= maxBody and not conn.reader.atEof:
      let chunk = await conn.reader.stream.read(16384)
      if chunk.len == 0: break
      body.add(chunk)
    if body.len > maxBody:
      raise newException(WebSeedError, "HTTP response too large")
  else:
    raise newException(WebSeedError, "no Content-Length on keep-alive response")

  if statusCode == 503: raise scriptBusy(body)
  if exact and body.len != expectedLen:
    raise newException(WebSeedError, "incorrect HTTP response length")
  if not exact and rangeEnd >= body.len:
    raise newException(WebSeedError, "HTTP 200 body too short for requested range")
  inc conn.responses
  if redirects > 0 or connectionClose or not keepAlive or conn.responses >= 64 or
      conn.reader.atEof or not conn.reader.atResponseBoundary:
    conn.closeStream()
  if not exact and body.len != expectedLen:
    return body.substr(int(rangeStart), int(rangeEnd))
  return move(body)

func validByteRange(first, last: int64): bool =
  # The response buffer length, including the last byte, must fit in an int.
  first >= 0 and last >= first and last - first < high(int).int64

proc fetchRange*(conn: WebSeedConn, url: string,
                 rangeStart, rangeEnd: int64, kind = wskUrlList): CpsFuture[string] =
  ## Fetch a byte range. Only retain a connection after a fully consumed body.
  if conn == nil or conn.closed:
    return failedFuture[string](newException(ConnectionClosedError, "web seed connection closed"))
  if not conn.readyForRequest:
    return failedFuture[string](newException(WebSeedError, "web seed request already in progress"))
  if not validByteRange(rangeStart, rangeEnd):
    return failedFuture[string](newException(WebSeedError, "invalid web seed byte range"))
  # Observe errors from the request future. On older CPS transforms a
  # synchronous protocol error re-raised in a multi-step handler can escape
  # without failing the future, stranding the caller waiting for a retry.
  let response = conn.requestRange(url, rangeStart, rangeEnd, kind)
  conn.pending = response
  response.addCallback(proc() =
    if conn.pending == response: conn.pending = nil
    if response.hasError: conn.closeStream())
  response

proc httpRangeRequest*(url: string, rangeStart, rangeEnd: int64,
                       route: NetworkRoute = NetworkRoute()): CpsFuture[string] {.cps.} =
  ## One-shot HTTP byte-range request. Opens a connection, fetches, closes.
  ## For multiple requests to the same host, use openWebSeedConn + fetchRange.
  if not validByteRange(rangeStart, rangeEnd):
    raise newException(WebSeedError, "invalid web seed byte range")
  let conn: WebSeedConn = await openWebSeedConn(url, route)
  var data: string = ""
  var error: string = ""
  try:
    data = await fetchRange(conn, url, rangeStart, rangeEnd)
  except CatchableError as e:
    error = e.msg
  conn.close()
  if error.len > 0:
    raise newException(WebSeedError, error)
  return move(data)

proc parseWebSeeds*(metainfo: TorrentMetainfo): seq[string] =
  ## Extract web seed URLs from torrent metainfo (url-list).
  metainfo.urlList
