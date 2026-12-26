## No public DNS, tracker or payload traffic. HTTP fixtures are in memory.
## Only the explicitly configured tracker opener is tested on loopback.
include cps/bittorrent/magnet_fetch
when defined(testMagnetMt):
  import cps/mt/mtruntime

const Source = "https://example.org/a/file.torrent?token=redacted"

block:
  for ip in ["8.8.8.8", "2606:4700:4700::1111", "2001:4860:4860::8888"]:
    doAssert publicSourceAddress(ip), ip
  for ip in ["", "127.1", "010.0.0.1", "1.2.3.400", "example.org",
             "0.0.0.0", "10.1.2.3", "100.64.0.1", "127.0.0.1",
             "168.63.129.16", "169.254.169.254", "172.31.0.1",
             "192.0.0.9", "192.0.2.1", "192.168.1.100", "198.18.0.1",
             "198.51.100.1", "203.0.113.1", "224.1.0.1", "255.255.255.255",
             "::", "::1", "::ffff:127.0.0.1", "fc00::1", "fe80::1",
             "64:ff9b::a00:1", "2001::1", "2001:db8::1", "2002:7f00:1::1",
             "3fff::1", "ff02::1", "[2606:4700::1]", "2606:4700::1%lo0"]:
    doAssert not publicSourceAddress(ip), ip
  for url in [Source, "HTTPS://example.org:443/", "https://[2606:4700::1]:8443/path",
              "https://1.1.1.1", "https://example.org/a%20b.torrent"]:
    doAssert validMagnetSourceUrl(url), url
  for url in ["http://example.org", "https://", "ftp://example.org/file",
              "https://user:secret@example.org/", "https://@example.org",
              "https://a%40example.org", "https://example.org:0",
              "https://example.org:65536", "https://example.org:123x",
              "https://example.org/a\r\nCookie: secret", "https://example.org\\path",
              "https://example.org/%xy", "https://localhost/", "https://NAS/",
              "https://server.Local/", "https://server.home.arpa/",
              "https://x.onion/", "https://2130706433", "https://127.0.0.1",
              "https://[::1]", "https://[::ffff:7f00:1]/", "https://[fe80::1%25lo0]/"]:
    doAssert not validMagnetSourceUrl(url), url
  doAssert sourceRequest(parseUri(Source)) ==
    "GET /a/file.torrent?token=redacted HTTP/1.1\r\nHost: example.org\r\n" &
    "Accept-Encoding: identity\r\nConnection: close\r\n\r\n"
  doAssert sourceRequest(parseUri("https://[2606:4700::1]:8443/?x=1")).startsWith(
    "GET /?x=1 HTTP/1.1\r\nHost: [2606:4700::1]:8443\r\n")
  echo "PASS: public addresses, credential-free HTTPS URLs and request targets"

block:
  doAssert nextSource(Source, "../other", 0) == "https://example.org/other"
  doAssert nextSource(Source, "//cdn.example.org/file", 1) == "https://cdn.example.org/file"
  for location in ["http://example.org/other", "file:///tmp/file", "//127.0.0.1/",
                   "https://[::1]/", "https://user:secret@example.org/",
                   "//@example.org/", "https://@example.org/", "/bad\r\nHost: other",
                   Source]:
    doAssertRaises(CatchableError): discard nextSource(Source, location, 0)
  doAssertRaises(CatchableError): discard nextSource(Source, "/last", MaxHttpRedirects)
  echo "PASS: bounded HTTPS redirects and repeated endpoint checks"

proc response(text: string): SourceResponse =
  let buf = newBufferStream()
  buf.write(text).read()
  buf.signalEof()
  runCps(readSource(buf))

block:
  const Ok = "HTTP/1.1 200 OK\r\n"
  const Chunked = Ok & "Transfer-Encoding: chunked\r\n\r\n"
  doAssert response(Ok & "Content-Length: 4\r\n\r\nd\0ee").body == "d\0ee"
  doAssert response(Ok & "Connection: close\r\n\r\ndee").body == "dee"
  doAssert response(Chunked & "1;ext=v\r\nd\r\n2\r\nee\r\n0\r\nX-Note: x\r\n\r\n").body == "dee"
  let redirect = response("HTTP/1.1 302 Found\r\nLocation: /next\r\n\r\nignore")
  doAssert redirect.location == "/next" and redirect.body.len == 0
  for bad in ["", "HTTP/1.1 404 Error\r\n\r\nbody", Ok & "X: unfinished",
              Ok & "Content-Length: 8388609\r\n\r\n", Ok & "Content-Length: -1\r\n\r\n",
              Ok & "Content-Length: 10\r\n\r\nshort",
              Ok & "Content-Length: 1\r\nContent-Length: 1\r\n\r\nx",
              Ok & "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
              Ok & "Content-Encoding: gzip\r\n\r\nx", Ok & "\r\n",
              Chunked & "800001\r\n", Chunked & "1\r\naXX0\r\n\r\n",
              Chunked & "1\r\nx\r\n0\r\n", Chunked & "zzz\r\n",
              Ok & "X: " & repeat('x', MaxHeaderBytes) & "\r\n\r\nx",
              "HTTP/1.1 301 Moved\r\nLocation: /a\r\nLocation: /b\r\n\r\n"]:
    doAssertRaises(CatchableError): discard response(bad)
  doAssertRaises(CatchableError): discard response(Ok & "\r\n" & repeat('x', MaxSourceBytes+1))
  echo "PASS: binary, chunked, EOF, oversized, malformed and redirect responses"

proc checkFailure[T](f: CpsFuture[T]) =
  runCps(waitAllOrTimeout([f], 1000))
  doAssert f.finished and f.hasError and f.getError() of MagnetSourceError
  doAssert f.getError().parent == nil
  for value in ["secret", "redacted", "example.org", "https://"]:
    doAssert value notin f.getError().msg

block:
  let stop = newCpsVoidFuture()
  stop.complete()
  checkFailure(fetchMagnetSource(Source, cancelled = stop))
  checkFailure(fetchMagnetSource(Source, timeoutMs = 0))
  checkFailure(fetchMagnetSource("https://user:secret@example.org"))
  checkFailure(fetchMagnetSource("https://127.0.0.1/"))
  checkFailure(openPublicStream("::1", 443, true))
  for kind in [pkSocks5, pkHttpConnect]:
    let proxy = NetworkRoute(proxyKind: kind, proxyHost: "127.0.0.1", proxyPort: 1,
                             proxyUsername: "private", proxyPassword: "secret")
    checkFailure(fetchMagnetSource(Source, proxy))
    checkFailure(openPublicStream("example.org", 443, true, proxy))
  checkFailure(finishSource(failedFuture[string](newException(AsyncIoError, Source)), nil))
  for timeout in [true, false]:
    let pending = newCpsFuture[string]()
    let aborted = newCpsVoidFuture()
    let wrapped = finishSource(pending, aborted, if timeout: 5 else: 1000)
    if not timeout: aborted.complete()
    checkFailure(wrapped)
    doAssert pending.isCancelled
    doAssert (if timeout: "timed out" else: "cancelled") in wrapped.getError().msg
  echo "PASS: proxy refusal, sanitized errors, cooperative cancellation and deadlines"

proc localDial(): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  defer: listener.close()
  let port = listener.localPort
  let denied = parsePeerIpFilter("127.0.0.0/8")
  let blocked = openTrackerStream("127.0.0.1", port, false, filter = denied)
  await waitAll([blocked])
  doAssert blocked.hasError and blocked.getError() of MagnetSourceError
  let bound = NetworkRoute(bindAddress: "127.0.0.1")
  let opened = openTrackerStream("127.0.0.1", port, false, bound)
  let peer = await listener.accept()
  let stream = await opened
  await stream.write("ok")
  let message = await newBufferedReader(peer).readExact(2)
  doAssert message == "ok"
  stream.close()
  peer.close()
  # Exercise the actual GET and its ownership of the socket after handoff.
  for partial in [true, false]:
    let connected = openTrackerStream("127.0.0.1", port, false)
    let request = requestSource(parseUri(Source), connected)
    let server = await listener.accept()
    let headers = await newBufferedReader(server).readUntilHeaderEnd()
    doAssert headers & "\r\n\r\n" == sourceRequest(parseUri(Source))
    await server.write("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nd")
    if partial:
      request.cancel()
    else:
      await server.write("\0ee")
      let received = await request
      doAssert received.body == "d\0ee"
    let eof = server.read(1)
    await waitAll([eof])
    # Closing with unread bytes can cause a TCP reset on the sender.
    if eof.hasError:
      doAssert partial and eof.getError() of AsyncIoError and connected.read().closed
    else:
      doAssert eof.read().len == 0
    server.close()
  # Never answer the TLS handshake. In both cancellation paths the peer
  # should still observe EOF without waiting for a TCP or dial timeout.
  for direct in [true, false]:
    let stop = newCpsVoidFuture()
    let dial = openTrackerStream("127.0.0.1", port, true, cancelled = stop)
    let socket = await listener.accept()
    let hello = await socket.read(8192)
    doAssert hello.len > 0
    if direct: dial.cancel()
    else: stop.complete()
    await waitAll([dial])
    doAssert dial.hasError
    while true:
      let data = await socket.read(8192)
      if data.len == 0: break
    socket.close()

block:
  when defined(testMagnetMt):
    let workers = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
  let test = withTimeout(localDial(), 3000)
  runCps(test)
  test.read()
  when defined(testMagnetMt): shutdownMtRuntime(workers)
  echo "PASS: explicit tracker loopback, IP filtering and TLS handshake teardown"
