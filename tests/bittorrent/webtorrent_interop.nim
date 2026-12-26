## Companion to tests/webtorrent/interop.mjs. Only a loopback WebSocket
## tracker and WebRTC can provide metadata, peers or data in these runs.
when not defined(cpsWebTorrent):
  {.error: "Compile with -d:cpsWebTorrent".}
import std/[os, strutils, monotimes, times, tables]
import cps/[runtime, eventloop, transform]
import cps/mt/mtruntime
import cps/io/[tcp, nat, timeouts]
import cps/bittorrent/[client, metadata, metainfo, peer, pieces, mse]

proc exercise(mode, uri, torrentPath, root: string): CpsVoidFuture {.cps.} =
  let download = mode == "download"
  let link = parseMagnet(uri)
  doAssert link.trackers.len == 1 and link.trackers[0].startsWith("ws://127.0.0.1:")
  doAssert link.exactSources.len == 0 and link.peerHints.len == 0 and link.webSeeds.len == 0
  let listener = tcpListen("127.0.0.1", 0)
  let config = ClientConfig(downloadDir: root, sharedListener: listener, maxPeers: 4,
    sharedNatMgr: NatManager(protocol: npNone), encryptionMode: emPreferPlaintext,
    disableIncomingPeers: download, enableWebTorrent: true, allowLocalWebTorrent: true)
  let tc = if download: newMagnetClient(link, config)
           else: newTorrentClient(parseTorrentFile(torrentPath), config)
  doAssert tc.webTorrentEnabled() and tc.trackerTiers() == @[link.trackers]
  let startTime = getMonoTime()
  let running = tc.start()
  var seen = false
  var success = false
  var lastStatus = ""
  while (getMonoTime() - startTime).inSeconds < 48 and not running.finished:
    for peer in tc.activePeers:
      doAssert peer.transport == ptWebRtc and peer.ip == "127.0.0.1"
      doAssert peer.inbound != download
      seen = true
    if download and tc.state == csSeeding and tc.pieceMgr != nil and tc.pieceMgr.isComplete:
      success = true
      break
    if not download and fileExists("stop"):
      success = true
      break
    for state in tc.trackerRuntime.values:
      let status = state.status & " " & state.errorText
      if status != lastStatus:
        echo "CPS ", mode, " tracker ", status
        lastStatus = status
    await cpsSleep(20)
  echo "CPS ", mode, " connected ", seen, " complete ", success
  if not seen or not success:
    for event in tc.recentPeerEvents(): echo event.transport, " ", event.phase, " ", event.detail
  tc.stop()
  await running
  listener.close()
  doAssert success and seen and tc.state == csStopped
  doAssert tc.metainfo.info.infoHash == link.infoHash and tc.rawInfoDict.len > 0

when isMainModule:
  doAssert paramCount() == 4 and paramStr(1) in ["download", "seed"]
  when defined(testWebRtcMt):
    let mt = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
  try:
    let task = exercise(paramStr(1), paramStr(2), paramStr(3), paramStr(4))
    runCps(task)
    task.read()
  finally:
    when defined(testWebRtcMt): shutdownMtRuntime(mt)
