## Metadata-only exact-source bootstrap. All default tests are offline.
proc getLocalIpv6(): string = ""
include cps/bittorrent/client
include v2_fixture
import std/[tempfiles, options]

const
  Source = "https://downloads.example.org/file.torrent"
  Direct = "https://original.example.org/announce"
  Udp = "udp://tracker.example.org:6969/announce"
  Web = "wss://tracker.example.org"
  Seed = "https://mirror.example.org/files/"
  Sintel = "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel&ws=https%3A%2F%2Fwebtorrent.io%2Ftorrents%2F&xs=https%3A%2F%2Fwebtorrent.io%2Ftorrents%2Fsintel.torrent"

proc fixture(private = false): string =
  let root = v2Fixture(true)
  if private: root["info"]["private"] = bInt(1)
  root["announce"] = bStr(Udp)
  root["announce-list"] = bList(bList(bStr(Udp), bStr(Direct), bStr(Web)),
    bList(bStr("http://127.0.0.1/announce"), bStr("http://tracker.example.org/?secret")),
    bList(bStr("ws://tracker.example.org"), bStr("wss://localhost")),
    bList(bStr("udp://tracker.example.org:6969/announce")))
  root["url-list"] = bList(bStr(Seed), bStr("https://127.0.0.1/"), bStr("http://mirror.example.org"))
  root["httpseeds"] = bList(bStr("http://127.0.0.1/"))
  encode(root)

proc linkFor(meta: TorrentMetainfo): MagnetLink =
  parseMagnet("magnet:?xt=urn:btih:" & meta.info.infoHashHex &
    "&xt=urn:btmh:1220" & meta.info.infoHashV2.hashBytes.toHex &
    "&xs=" & Source & "&tr=" & Direct & "&ws=" & Seed & "&so=0,2&x.pe=example.org:51413")

block parse:
  let link = parseMagnet(Sintel & "&xs=%GG&ws=bad%0dvalue&xs=https%3A%2F%2Fwebtorrent.io%2Ftorrents%2Fsintel.torrent")
  doAssert link.trackers.len == 0 and link.exactSources == @["https://webtorrent.io/torrents/sintel.torrent"]
  doAssert link.webSeeds == @["https://webtorrent.io/torrents/"]
  let nested = parseMagnet(Sintel & "&xs=https://files.example.org/%252F")
  doAssert nested.exactSources[1].endsWith("/%2F")
  var many = Sintel
  for i in 1..100: many.add("&xs=" & Source & $i & "&ws=" & Seed & $i)
  let bounded = parseMagnet(many)
  doAssert bounded.exactSources.len == MaxMagnetSources and bounded.webSeeds.len == MaxMagnetSeeds
  echo "PASS: exact sources, mirrors, trackers and peers have distinct meanings and bounds"

block identity:
  let data = fixture()
  let expected = parseTorrent(data)
  let link = linkFor(expected)
  let meta = parseMagnetSource(link, Source, data)
  doAssert meta.trackersFromMagnet and meta.announce == Direct
  doAssert meta.announceList == @[@[Direct], @[Udp, Web]]
  doAssert meta.rawInfoDict == expected.rawInfoDict and meta.rawPieceLayers == expected.rawPieceLayers
  doAssert meta.urlList == @[Seed] and meta.httpSeeds.len == 0
  doAssert meta.sourceTrackerOnly(Udp) and meta.sourceTrackerOnly(Web)
  doAssert not validTrackerUrl(Web, exchange = true)
  for v2 in [true, false]:
    var wrong = link
    if v2: wrong.infoHashV2[31] = wrong.infoHashV2[31] xor 1
    else: wrong.infoHash[0] = wrong.infoHash[0] xor 1
    try:
      discard parseMagnetSource(wrong, Source, data)
      doAssert false
    except MetainfoError: discard
  var v2only = link
  v2only.hasV1 = false
  v2only.infoHash = link.infoHashV2.truncated
  doAssert parseMagnetSource(v2only, Source, data).info.infoHash == v2only.infoHash
  echo "PASS: both identities, safe hints, v2 routing and authenticated layers"

block sourceTierPrecedence:
  let doc = v2Fixture(true)
  let old = "https://legacy.example.org/announce"
  doc["announce"] = bStr(old)
  let link = linkFor(parseTorrent(encode(doc)))
  let fallback = parseMagnetSource(link, Source, encode(doc))
  doAssert fallback.announceList == @[@[Direct], @[old]]
  doc["announce-list"] = bList(bList(bStr(Udp), bStr(Web)))
  let listed = parseMagnetSource(link, Source, encode(doc))
  doAssert listed.announceList == @[@[Direct], @[Udp, Web]]
  doAssert not listed.sourceTrackerOnly(old)
  echo "PASS: exact-source tiers override legacy announce and preserve explicit magnet hints"

block lifecycle:
  let data = fixture()
  let link = linkFor(parseTorrent(data))
  var meta: ref TorrentMetainfo
  new(meta)
  meta[] = parseMagnetSource(link, Source, data)
  let tc = newMagnetClient(link, ClientConfig(overrideTrackers: true,
    trackerTiers: @[@["https://manual.example.org/announce"]]))
  tc.installExactSource(meta)
  doAssert tc.pieceMgr != nil and tc.routesKnown.finished and tc.metadataExchange == nil
  doAssert tc.selectedFiles == [0, 2].toHashSet and tc.webSeeds.len == 1
  doAssert tc.metainfo.announce == "https://manual.example.org/announce"
  doAssert tc.restoreTrackers() and tc.metainfo.announceList == @[@[Direct], @[Udp, Web]]
  let priv = fixture(true)
  let privateLink = linkFor(parseTorrent(priv))
  let p = parseMagnetSource(privateLink, Source, priv)
  doAssert p.announceList == @[@[Direct]] and p.urlList.len == 0 and p.magnetHints.sourceKey.len == 0
  let offline = newMagnetClient(link, ClientConfig(disableMagnetSources: true))
  doAssert offline.magnetSource == nil and offline.metadataExchange != nil
  let proxy = newMagnetClient(link, ClientConfig(route: NetworkRoute(proxyKind: pkSocks5,
    proxyHost: "127.0.0.1", proxyPort: 1080)))
  doAssert proxy.magnetSource == nil
  echo "PASS: selection, manual override, private metadata, disabled and proxied fallback"

when defined(testPublicMagnet):
  proc checkPreview(): CpsVoidFuture {.cps.} =
    let root = createTempDir("cps-xs-", "")
    defer: removeDir(root)
    let link = parseMagnet(Sintel)
    let client = newMagnetClient(link, ClientConfig(metadataOnly: true, downloadDir: root / "payload",
      disableIncomingPeers: true, sharedNatMgr: NatManager(protocol: npNone)))
    let running = client.start()
    try:
      await waitAllOrTimeout([running], 11000)
      doAssert running.finished and not running.hasError
      doAssert client.metainfo.rawInfoDict.len > 0 and client.metainfo.info.infoHash == link.infoHash
      doAssert client.metainfo.announceList.len == 8 and client.webSeeds.len == 1
      doAssert not dirExists(root / "payload") and client.storageMgr == nil
      var ready = 0
      while not client.events.isEmpty:
        if client.events.tryRecv().get().kind == cekMetadataReady: inc ready
      doAssert ready == 1
      echo "PASS: Sintel preview verified ", client.metainfo.info.infoHashHex, " with 8 tracker tiers and one seed"
    finally:
      client.stop()
  when defined(testMagnetMt):
    let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
  try:
    let task = checkPreview()
    runCps(task)
    task.read()
  finally:
    when defined(testMagnetMt): shutdownMtRuntime(mt)
