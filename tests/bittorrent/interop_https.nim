## Run via interop_https.py, which owns the loopback proxy and TLS fixtures.
import std/[os, strutils]
import cps/[runtime, eventloop, transform]
import cps/io/timeouts
import cps/bittorrent/[network_route, tracker, webseed]
import cps/bittorrent/private/verified_https
when defined(testRoutesMt):
  import cps/mt/mtruntime

proc exercise(kind: ProxyKind, port: int): CpsVoidFuture {.cps.} =
  let route = NetworkRoute(proxyKind: kind, proxyHost: "127.0.0.1", proxyPort: port,
    proxyUsername: "test", proxyPassword: "fixture", bindAddress: "127.0.0.1").prepareRoute()
  let params = AnnounceParams(port: 4100, ipv6: "::1", event: teStarted, route: route)
  let trackerUrl = "https://tracker.localhost:8443/demo/announce?key=x%2By"
  let report = await announce(trackerUrl, params)
  doAssert report.interval == 120 and report.complete == 7
  let stats = await scrape(trackerUrl, params.infoHash, route)
  doAssert stats.complete == 17 and stats.incomplete == 4
  # The legacy low-level wrappers must also honor an explicit HTTPS URL.
  let directReport = await httpAnnounce(trackerUrl, params)
  doAssert directReport.interval == 120 and directReport.complete == 7
  let directStats = await httpScrape(trackerUrl, params.infoHash, route = route)
  doAssert directStats.complete == 17 and directStats.incomplete == 4
  let url = "https://seed.localhost:8443/demo/a%2Bb?part=one"
  let payload = await httpRangeRequest(url, 3, 10, route)
  doAssert payload == "\x00\xffseed\r\n"

  # A trusted test CA alone does not establish the requested origin.
  let other = "https://other.localhost:8443/demo/announce"
  let wrongTracker = announce(other, params)
  await waitAll([wrongTracker])
  doAssert wrongTracker.hasError and "certificate verification" in wrongTracker.getError().msg
  let wrongSeed = openWebSeedConn(other, route)
  await waitAll([wrongSeed])
  doAssert wrongSeed.hasError and "certificate verification" in wrongSeed.getError().msg

requireVerifiedHttps()
discard getEventLoop()
when defined(testRoutesMt):
  let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 1)
for kind in [pkHttpConnect, pkSocks5]:
  let checked = withTimeout(exercise(kind, parseInt(paramStr(1))), 20_000)
  runCps(checked)
  checked.read()
  echo "PASS: verified tracker announce, scrape, redirected web seed and hostname checks via ", kind
when defined(testRoutesMt):
  shutdownMtRuntime(mt)
