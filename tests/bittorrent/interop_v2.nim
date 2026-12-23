## Optional libtorrent interoperability checks. Driven by interop_v2.py.
include cps/bittorrent/client

proc transfer(mode: string, port: uint16, uri: string): CpsVoidFuture {.cps.} =
  let meta = parseTorrentFile("local.torrent")
  doAssert meta.announce == "" and meta.announceList.len == 0 and
           meta.urlList.len == 0 and meta.httpSeeds.len == 0
  let listener = tcpListen("127.0.0.1", 0)
  let config = ClientConfig(downloadDir: "cps", sharedListener: listener,
    encryptionMode: (if mode == "alternate": emRequireEncrypted else: emPreferPlaintext),
    maxPeers: 4, maxRacersPerBlock: 1,
    metadataOnly: mode == "preview", sharedNatMgr: NatManager(protocol: npNone))
  let tc = if mode in ["seed", "file"]: newTorrentClient(meta, config)
           else: newMagnetClient(parseMagnet(uri), config)
  doAssert tc.metainfo.announce == "" and tc.metainfo.announceList.len == 0
  let stopped = tc.start()
  let started = await tc.events.recv()
  doAssert started.kind == cekStarted
  if mode == "seed":
    doAssert tc.state == csSeeding
    writeFile("port", $listener.localPort())
    let stream = await listener.accept()
    tc.handleIncomingPeer(stream, "127.0.0.1", port)
    while not fileExists("verified"): await cpsSleep(10)
  else:
    if mode == "alternate":
      doAssert tc.metainfo.info.infoHash == meta.info.infoHashV1
      doAssert tc.swarmHash(srAlternate) == meta.info.infoHashV2.truncated
      doAssert tc.queuePeerIfNeeded("127.0.0.1", port, srcLsd, swarm = srAlternate)
    else:
      let added = await tc.addPeer("127.0.0.1", port, srcTracker)
      doAssert added
    if mode == "preview":
      while true:
        let event = await tc.events.recv()
        if event.kind == cekMetadataReady: break
        doAssert event.kind notin {cekError, cekStopped}
      doAssert tc.pieceMgr == nil and tc.storageMgr == nil and not dirExists("cps")
    else:
      while tc.state == csDownloading: await cpsSleep(10)
      doAssert tc.state == csSeeding and tc.pieceMgr.isComplete
    doAssert tc.metainfo.rawInfoDict == meta.rawInfoDict
    if mode == "alternate":
      doAssert tc.metainfo.info.infoHash == meta.info.infoHashV1
      doAssert tc.metainfo.info.infoHashV2 == meta.info.infoHashV2
    if mode == "legacy":
      doAssert tc.metainfo.info.usesV1Fallback
    else:
      doAssert tc.metainfo.info.layersComplete
      doAssert tc.metainfo.rawPieceLayers == meta.rawPieceLayers
  tc.stop()
  await stopped
  listener.close()

let test = transfer(paramStr(1), paramStr(2).parseInt.uint16, paramStr(3))
runCps(withTimeout(test, 15000))
test.read()
