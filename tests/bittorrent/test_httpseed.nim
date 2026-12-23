## Real BEP 17 and BEP 19 requests against loopback-only fixtures. No
## external discovery, DNS, gateway operations or user storage.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import cps/io/buffered
import std/tempfiles
include v2_fixture

proc checked(future: CpsVoidFuture) =
  let timed = withTimeout(future, 9000)
  runCps(timed)
  timed.read()

const Script = "/seed.php?token=a%2Fb"
proc base(listener: TcpListener): string =
  "http://127.0.0.1:" & $listener.localPort

proc scriptQuery(info: TorrentInfo, i = 0): string =
  Script & "&info_hash=" & info.infoHashUrlEncoded & "&piece=" & $i

proc identityAndRoots() =
  let node = bDict()
  node["info"] = bDict()
  node["info"]["name"] = bStr("shared")
  node["info"]["files"] = bList(v1File("shared", 8))
  node["info"]["piece length"] = bInt(8)
  node["info"]["pieces"] = bStr(newString(20))
  node["url-list"] = bStr("http://fixture.invalid/root/?token=a%2Fb")
  let meta = parseTorrent(encode(node))
  let mirror = webSeedSources(meta)[0]
  doAssert meta.info.multiFile
  doAssert mirror.buildRangeUrl(meta.info, 0, 0, 8).url ==
    "http://fixture.invalid/root/shared/shared?token=a%2Fb"
  # A v2-only link can select the secondary identity of a hybrid. Legacy
  # scripts still address the v1 torrent and its padded piece space.
  var hybrid = parseTorrent(encode(v2Fixture(true))).info
  let legacyHash = hybrid.infoHashUrlEncoded
  hybrid.infoHash = hybrid.infoHashV2.truncated
  let script = newWebSeed("http://fixture.invalid/get#ignored", wskHttpSeed)
  var ranges = @[script.buildRangeUrl(hybrid, 0, 0, 3)]
  var pos = 0
  let request = nextHttpSeedRange(hybrid, 0, ranges, pos, BlockSize)
  doAssert request.url == "http://fixture.invalid/get?info_hash=" & legacyHash &
    "&piece=0&ranges=0-2"

proc expect(reader: BufferedReader, path: string, byteRange: string = ""): CpsVoidFuture {.cps.} =
  let line = await reader.readLine()
  doAssert line == "GET " & path & " HTTP/1.1", line
  var found = ""
  var host = false
  while true:
    let header = await reader.readLine()
    if header.len == 0: break
    if header.startsWith("Host: 127.0.0.1:"): host = true
    if header.toLowerAscii().startsWith("range:"):
      doAssert found.len == 0
      found = header
  doAssert host and found == byteRange, found

proc reply(stream: AsyncStream, status, data: string, close = true): CpsVoidFuture =
  let conn = if close: "Connection: close\r\n" else: ""
  stream.write("HTTP/1.1 " & status & "\r\n" & conn & "Content-Length: " &
    $data.len & "\r\n\r\n" & data)

proc oneScript(listener: TcpListener, path, status, data: string): CpsVoidFuture {.cps.} =
  let socket = await listener.accept()
  let stream = socket.AsyncStream
  let reader = newBufferedReader(stream, 4096)
  await reader.expect(path)
  await stream.reply(status, data)
  stream.close()

proc fixture(root, payload: string, listener: TcpListener): TorrentClient =
  let info = bDict()
  info["name"] = bStr("demo folder")
  info["piece length"] = bInt(V2Size)
  info["files"] = bList(v1File("sub/a b", 3), v1File("c%2", payload.len - 3))
  var digest: string
  for b in sha1mod.sha1(payload): digest.add(char(b))
  info["pieces"] = bStr(digest)
  let node = bDict()
  node["info"] = info
  node["url-list"] = bList(bStr(listener.base & "/mirror/?k=v%3D#ignored"),
    bStr("ftp://unused.invalid/"))
  node["httpseeds"] = bList(bStr(listener.base & Script & "#ignored"),
    bStr(listener.base & Script))
  let meta = parseTorrent(encode(node))
  result = newTorrentClient(meta)
  doAssert result.webSeeds.len == 2 and result.webSeeds[0].kind == wskUrlList and
    result.webSeeds[1].kind == wskHttpSeed
  result.storageMgr = newStorageManager(meta.info, root)
  result.storageMgr.openFiles()
  result.state = csDownloading

proc failures(root: string): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let tc = fixture(root, "abcdefgh", listener)
  let script = tc.webSeeds[1]
  let path = tc.metainfo.info.scriptQuery()
  try:
    for bad in [("503 Busy", "7\r\n"), ("503 Busy", "-5"), ("206 Partial", "abcdefgh"),
                ("200 OK", "abcdefghx"), ("200 OK", "abc"), ("200 OK", "bad-hash")]:
      let serving = oneScript(listener, path, bad[0], bad[1])
      let ok = await tc.downloadWebPiece(script)
      await serving
      doAssert not ok and script.state == wssFailed
      doAssert tc.pieceMgr.verifiedCount == 0 and tc.pieceMgr.downloaded == 0
      doAssert tc.pieceMgr.getNeededBlocks(0).len == 1 and tc.webSeedPiece == 0
      doAssert tc.webSeedConn == nil and tc.webSeedCharge == nil
      let delay = script.retryDelayMs()
      if bad[1] == "7\r\n":
        doAssert delay in 6000..7000, script.lastError
      else:
        doAssert delay > 25_000, script.lastError
    doAssert script.failCount == 6 and tc.webSeedFailures == 6
    doAssert script.retryDelayMs() > 200_000
    let recovery = oneScript(listener, path, "200 OK", "abcdefgh")
    let recovered = await tc.downloadWebPiece(script)
    await recovery
    doAssert recovered and script.failCount == 0 and script.retryDelayMs() == 0
    doAssert tc.state == csSeeding and tc.pieceMgr.verifiedCount == 1
    doAssert readFile(root / "sub/a b") == "abc" and readFile(root / "c%2") == "defgh"
  finally:
    listener.close()
    tc.storageMgr.closeFiles()

proc disjoint(root: string): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let a = repeat('a', BlockSize)
  let b = repeat('b', BlockSize)
  let c = repeat('c', BlockSize)
  let d = repeat('d', BlockSize)
  let tc: TorrentClient = fixture(root, a & b & c & d, listener)
  let pm: PieceManager = tc.pieceMgr
  let script: WebSeed = tc.webSeeds[1]
  try:
    doAssert not pm.receiveBlock(0, BlockSize, b)
    doAssert not pm.receiveBlock(0, 3 * BlockSize, d)
    let path = pm.info.scriptQuery() & "&ranges=0-16383,32768-49151"
    let serving = oneScript(listener, path, "200 OK", a & c)
    let ok = await tc.downloadWebPiece(script)
    await serving
    doAssert ok and pm.verifiedCount == 1 and tc.webSeedBytes == 2 * BlockSize
    doAssert readFile(root / "sub/a b") & readFile(root / "c%2") == a & b & c & d
    var pending = @[buildRangeUrl(script, pm.info, 0, 0, V2Size)]
    var pos = 0
    let first: WebSeedRange = nextHttpSeedRange(pm.info, 0, pending, pos, BlockSize)
    doAssert pos == 0 and first.url.endsWith("&ranges=0-16383")
    let tail: WebSeedRange = nextHttpSeedRange(pm.info, 0, pending, pos, V2Size)
    doAssert pos == 1 and tail.url.endsWith("&ranges=16384-65535")
  finally:
    listener.close()
    tc.storageMgr.closeFiles()

proc urlList(root: string): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let tc = fixture(root, "abcdefgh", listener)
  let mirror = tc.webSeeds[0]
  try:
    let downloading = tc.downloadWebPiece(mirror)
    let socket = await listener.accept()
    let stream = socket.AsyncStream
    let reader = newBufferedReader(stream, 4096)
    await reader.expect("/mirror/demo%20folder/sub/a%20b?k=v%3D", "Range: bytes=0-2")
    await stream.reply("206 Partial", "abc", false)
    await reader.expect("/mirror/demo%20folder/c%252?k=v%3D", "Range: bytes=0-4")
    await stream.reply("206 Partial", "defgh")
    stream.close()
    let ok = await downloading
    doAssert ok and tc.pieceMgr.verifiedCount == 1 and tc.webSeedBytes == 8
  finally:
    listener.close()
    tc.storageMgr.closeFiles()

proc scheduler(root: string, hybrid: bool): CpsVoidFuture {.cps.} =
  let listener = tcpListen("127.0.0.1", 0)
  let local = tcpListen("127.0.0.1", 0)
  let node = v2Fixture(hybrid)
  node["httpseeds"] = bList(bStr(listener.base & Script))
  let meta = parseTorrent(encode(node))
  let config = ClientConfig(downloadDir: root, sharedListener: local, maxPeers: 2,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    enableWebSeed: true, enableDiskPipeline: true, diskQueueBytes: 2 * V2Size,
    diskHashWorkers: 2, maxRacersPerBlock: 1)
  let tc = newTorrentClient(meta, config)
  let running = tc.start()
  try:
    if hybrid:
      await oneScript(listener, meta.info.scriptQuery() & "&ranges=0-2", "503 Busy", "1")
    let retry = getMonoTime().ticks
    let socket = await listener.accept()
    if hybrid: doAssert getMonoTime().ticks - retry >= 800_000_000
    let stream = socket.AsyncStream
    let reader = newBufferedReader(stream, 4096)
    for i in 0 ..< meta.info.pieceCount:
      let data = v2Bytes(i)
      var path = meta.info.scriptQuery(i)
      if hybrid and data.len < V2Size: path.add("&ranges=0-" & $(data.len - 1))
      await reader.expect(path)
      if i == 1:
        await stream.write("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" &
          "8000;foo=bar\r\n" & data[0..<32768] & "\r\n8000\r\n" & data[32768..^1] &
          "\r\n0\r\nX-Result: done\r\n\r\n")
      else:
        await stream.reply("200 OK", data, i == 4)
    stream.close()
    while tc.state == csDownloading: await cpsSleep(5)
    doAssert tc.state == csSeeding and tc.pieceMgr.isComplete
    doAssert tc.webSeedBytes == meta.info.totalLength
    doAssert tc.webSeedFailures == int(hybrid) and tc.webSeeds[0].failCount == 0
    tc.stop()
    await running
    doAssert readFile(root / "demo/a") == "abc"
    doAssert readFile(root / "demo/b") == repeat('x', 2 * V2Size + 213)
    doAssert readFile(root / "demo/sub/c") == repeat('y', V2Size - 100)
    doAssert not dirExists(root / "demo/.pad")
  finally:
    tc.stop()
    listener.close()
    local.close()

when defined(testHttpSeedMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
let root = createTempDir("cps-httpseeds-", "")
try:
  identityAndRoots()
  checked(failures(root / "retry"))
  checked(disjoint(root / "mixed"))
  echo "PASS: BEP 17 retries, exact responses, hashes, disjoint spans and live range budget"
  checked(urlList(root / "mirror"))
  echo "PASS: BEP 19 rooted mirror paths, query preservation and per-file offsets"
  checked(scheduler(root / "hybrid", true))
  checked(scheduler(root / "v2", false))
  echo "PASS: BEP 17 scheduler, busy delay, chunked HTTP and verified hybrid/v2 disk writes"
finally:
  when defined(testHttpSeedMt): shutdownMtRuntime(loop)
  removeDir(root)
