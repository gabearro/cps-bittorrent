## Run complete client sessions without sockets. Replace discovery and tracker
## transport, including the ability to delay a response until an explicit ack.
import cps/runtime
import cps/bittorrent/tracker
import std/[strutils, tempfiles, options]

const
  Endpoint = "http://session.invalid/announce"
  Unit = 16384

var
  wire: seq[string]
  holdNext: bool
  pending: CpsFuture[TrackerResponse]

proc getLocalIpv6(): string = ""
proc announce(url: string, params: AnnounceParams): CpsFuture[TrackerResponse] =
  doAssert url == Endpoint
  let code = case params.event
    of teStarted: "s"
    of teCompleted: "c"
    of teNone: "u"
    of teStopped: "x"
  wire.add(code & $params.left)
  result = newCpsFuture[TrackerResponse]()
  if holdNext:
    pending = result
    holdNext = false
  else:
    result.complete(TrackerResponse(interval: 3600))

include cps/bittorrent/client
import cps/bittorrent/sha1 as sessionHash

proc priorities(s: string): seq[string] =
  for c in s:
    case c
    of 'n': result.add("normal")
    of 'x': result.add("skip")
    of 'h': result.add("high")
    else: raise newException(ValueError, "unknown file priority")

proc checked(f: CpsVoidFuture) =
  let timed = withTimeout(f, 5000)
  runCps(timed)
  timed.read()

proc deliver(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = p.cachedAddr
  evt.connGeneration = p.connGeneration
  checked(lock(tc.mtx))
  try: checked(tc.handlePeerEvent(evt))
  finally: unlock(tc.mtx)

proc source(tc: TorrentClient): PeerConn =
  let p = newPeerConn("127.0.0.1", 5001, tc.metainfo.info.infoHash, tc.peerId,
                      tc.peerEvents, tc.localExtensions)
  p.state = psActive
  p.peerSupportsFastExt = true
  p.extensions.reqq = 8
  tc.setPeer(p.cachedAddr, p)
  tc.deliver(p, PeerEvent(kind: pekHaveAll))
  tc.deliver(p, PeerEvent(kind: pekUnchoke))
  p

proc logEvents(tc: TorrentClient, log: var string) =
  while true:
    let sample = tc.events.tryRecv()
    if sample.isNone: break
    let evt = sample.get()
    case evt.kind
    of cekStarted: log.add('A')
    of cekError: log.add('E')
    of cekStopped: log.add('S')
    of cekPieceVerified: log.add($evt.pieceIndex)
    of cekCompleted: log.add('C')
    else: discard

proc observeSession(trace: string): string =
  let words = trace.splitWhitespace()
  let root = createTempDir("swell-sessions-", "")
  defer: removeDir(root)
  let registry = newDownloadDestinations()
  let cfg = ClientConfig(downloadDir: root, resumeDir: root / "resume",
    disableIncomingPeers: true, sharedNatMgr: NatManager(protocol: npNone),
    sharedDestinations: registry, maxPeers: 4, maxRacersPerBlock: 1)
  let chunks = [repeat('A', Unit), repeat('B', Unit)]
  var info = TorrentInfo(name: "synthetic", multiFile: true, pieceLength: Unit,
                         totalLength: 2 * Unit)
  let folder = root / info.name
  for i, data in chunks:
    info.files.add(FileEntry(path: "item" & $i, length: Unit))
    for b in sessionHash.sha1(data): info.pieces.add(char(b))
  let meta = TorrentMetainfo(info: info, announce: Endpoint)
  var saved = priorities(words[0])
  var tc: TorrentClient
  var running: CpsVoidFuture
  var p: PeerConn
  var events: string
  wire.setLen(0)
  holdNext = false
  pending = nil
  defer:
    if tc != nil and tc.state != csStopped:
      tc.stop()
      checked(running)
    pending = nil

  for op in words[1..^1]:
    if op in ["start", "late"]:
      tc = newTorrentClient(meta, cfg)
      tc.configureFiles(saved)
      p = nil
      holdNext = op == "late"
      running = tc.start()
      if running.finished and running.hasError: events.add('!')
    elif op in ["stop", "quit"]:
      if op == "quit": tc.stopForShutdown()
      else: tc.stop()
      tc.stop()
      checked(running)
      pending = nil
    elif op == "clash":
      let rival = newTorrentClient(meta, cfg)
      let other = rival.start()
      if not other.finished:
        rival.stop()
        checked(waitAll([other]))
      if other.hasError: events.add('!')
      rival.logEvents(events)
    elif op == "block":
      writeFile(folder, "occupied")
    elif op == "free":
      removeFile(folder)
    elif op == "hold":
      holdNext = true
      if not tc.forceReannounce(): return "no-update"
    elif op == "ack":
      if pending == nil or pending.finished: return "no-reply-pending"
      let reply = move(pending)
      reply.complete(TrackerResponse(interval: 3600))
    elif op == "check":
      checked(tc.recheckAllPieces())
    elif op.startsWith("pick="):
      saved = priorities(op[5..^1])
      checked(tc.setFilePriorities(saved))
    elif op.startsWith("loss") or op.startsWith("put"):
      let i = parseInt($op[^1])
      let path = folder / info.files[i].path
      if op.startsWith("loss"):
        removeFile(path)
      else:
        createDir(folder)
        writeFile(path, chunks[i])
    elif op.startsWith("get") or op.startsWith("bad"):
      let i = parseInt($op[^1])
      if p == nil: p = tc.source()
      if (i, 0) notin p.activeRequests: return "no-request-" & $i
      let data = if op.startsWith("get"): chunks[i] else: repeat('?', Unit)
      tc.deliver(p, PeerEvent(kind: pekBlock, blockIndex: i.uint32, blockData: data))
    else:
      raise newException(ValueError, "unknown event " & op)
    if tc != nil: tc.logEvents(events)

  var rank, have: string
  let verified = tc.pieceMgr.generateBitfield()
  for i in 0..1:
    rank.add(if not tc.selectedPiecesMask[i]: 'x'
             elif tc.highPriorityPiecesMask[i]: 'h' else: 'n')
    have.add(if hasPiece(verified, i): '1' else: '0')
  result = $tc.state & " claims=" & $registry.roots.len & " rank=" & rank &
    " have=" & have & " need=" & $tc.wantedBytesRemaining & " events=" & events &
    " wire=" & wire.join(",")

discard getEventLoop()
for line in stdin.lines:
  echo observeSession(line)
