## Exercises the live DHT bootstrap collector with in-memory DNS and router
## replies. Never creates a socket, resolves a public name or changes DNS.
include cps/bittorrent/client
import std/monotimes

type
  Answer = CpsFuture[seq[string]]
  Router = ref object
    client: TorrentClient
    answers: Table[(string, Domain), Answer]
    pings: Table[string, CpsFuture[DhtMessage]]
    sent: CpsVoidFuture

proc fixture(): Router =
  result = Router(client: newMagnetClient(default(NodeId), @[], ""), sent: newCpsVoidFuture())
  result.sent.pinFutureRuntime()
  result.client.state = csDownloading
  for host in DhtBootstrapHosts:
    for family in [AF_INET, AF_INET6]:
      let response = newCpsFuture[seq[string]]()
      response.pinFutureRuntime()
      result.answers[(host, family)] = response

proc start(r: Router, timeoutMs = 3000): CpsFuture[bool] =
  var queries = initHashSet[(string, Domain)]()
  let resolver: BootstrapResolver = proc(host: string, family: Domain): Answer =
    doAssert (host, family) notin queries
    queries.incl((host, family))
    r.answers[(host, family)]
  let sender: BootstrapSender = proc(data, ip: string, port: int): bool =
    let msg = decodeDhtMessage(data)
    doAssert msg.isQuery and msg.queryType == "ping" and port == DhtBootstrapPort
    doAssert ip notin r.pings
    let key = dhtPendingKey(msg.transactionId, ip, port)
    let reply = r.client.dhtPendingQueries[key]
    r.pings[ip] = reply
    if not r.sent.finished: r.sent.complete()
    if ip == "192.0.2.1": return false
    if ip == "192.0.2.2":
      reply.complete(DhtMessage())  # invalid zero responder ID
    elif ip != "192.0.2.3":
      var id: NodeId
      id[0] = if isIpv6(ip): 6 else: 4
      reply.complete(DhtMessage(isQuery: false, responderId: id))
    true
  result = r.client.dhtBootstrap(resolver, sender, timeoutMs)
  doAssert queries.len == DhtBootstrapHosts.len * 2

proc clean(r: Router) =
  doAssert r.client.dhtPendingQueries.len == 0
  for answer in r.answers.values: doAssert answer.finished
  for ping in r.pings.values: doAssert ping.finished

proc runTests(): CpsVoidFuture {.cps.} =
  let live = fixture()
  let startTime = getMonoTime()
  let operation = live.start()
  # First host never resolves. A later host answers IPv6 first, followed by
  # an IPv4 response while the failed and unanswered probes remain pending.
  live.answers[(DhtBootstrapHosts[1], AF_INET)].fail(newException(CatchableError, "no A"))
  live.answers[(DhtBootstrapHosts[2], AF_INET6)].complete(
    @["2001:0db8:0:0:0:0:0:1", "2001:db8::1"])
  await live.sent
  doAssert "2001:db8::1" in live.pings and not operation.finished
  live.answers[(DhtBootstrapHosts[3], AF_INET)].complete(
    @["192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4"])
  live.answers[(DhtBootstrapHosts[4], AF_INET)].complete(@["192.0.2.4"])
  let success = await operation
  let elapsed = (getMonoTime() - startTime).inMilliseconds
  doAssert success and elapsed < 1500
  doAssert live.client.dhtNodeCount == 2 and live.pings.len == 5
  doAssert live.client.dhtRoutingTable.totalNodes == 1
  doAssert live.client.dhtRoutingTable6.totalNodes == 1
  doAssert live.pings["192.0.2.3"].isCancelled
  live.clean()
  echo "PASS: concurrent DNS and dual-stack probes finished in ", elapsed, " ms"

  let failed = fixture()
  for lookup in failed.answers.values: lookup.fail(newException(CatchableError, "unreachable"))
  let failedResult = await failed.start()
  doAssert not failedResult and failed.pings.len == 0
  failed.clean()
  echo "PASS: all failed lookups exit without waiting for the deadline"

  let silent = fixture()
  silent.answers[(DhtBootstrapHosts[0], AF_INET)].complete(@["192.0.2.3"])
  let deadlineStart = getMonoTime()
  let timedOut = await silent.start(50)
  let duration = (getMonoTime() - deadlineStart).inMilliseconds
  doAssert not timedOut and duration >= 35 and duration < 1500
  doAssert silent.pings["192.0.2.3"].isCancelled
  silent.clean()
  echo "PASS: unresolved DNS and silent routers share one ", duration, " ms deadline"

  let stopping = fixture()
  let pending = stopping.start()
  stopping.answers[(DhtBootstrapHosts[2], AF_INET)].complete(@["192.0.2.3"])
  await stopping.sent
  let stopTime = getMonoTime()
  stopping.client.stop()
  stopping.client.dhtCleanup()
  let stopped = await pending
  doAssert not stopped and (getMonoTime() - stopTime).inMilliseconds < 1000
  stopping.clean()
  doAssert stopping.client.dhtNodeCount == 0
  echo "PASS: client stop interrupts pending DNS and pings"

  let cancelled = fixture()
  let run = cancelled.start()
  cancelled.answers[(DhtBootstrapHosts[1], AF_INET)].complete(@["192.0.2.3"])
  await cancelled.sent
  run.cancel()
  await waitAllOrTimeout([cancelled.pings["192.0.2.3"]], 500)
  cancelled.clean()
  doAssert cancelled.pings["192.0.2.3"].isCancelled
  echo "PASS: cancelling the collector releases pending lookups and pings"

  let gated = fixture()
  gated.client.isPrivate = true
  gated.client.applyPrivateProtocolGating()
  let unexpected: BootstrapResolver = proc(host: string, family: Domain): Answer =
    raise newException(AssertionDefect, "private torrent attempted a bootstrap lookup")
  let privateResult = await gated.client.dhtBootstrap(unexpected)
  doAssert not privateResult
  echo "PASS: private torrents skip all bootstrap lookups"

when defined(testDhtMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  let done = withTimeout(runTests(), 6000)
  runCps(done)
  done.read()
finally:
  when defined(testDhtMt): shutdownMtRuntime(loop)
