## Run actual peer handshakes, readers, writers and the download scheduler
## on a single chosen block. No client network loops are started.
include cps/bittorrent/client
import cps/bittorrent/sha1 as sha1mod
import std/tempfiles

const Payload = "one final block"
type
  Session = ref object
    peer: PeerConn
    input: BufferStream
    feed: typeof(AsyncStream().writeProc)
    output: ref string
    running: CpsVoidFuture
  Endpoints = array['A'..'B', seq[Session]]

proc checked(op: CpsVoidFuture) =
  runCps(op)
  op.read()

proc fixture(path: string, web: bool): TorrentClient =
  let total = if web: Payload.len * 2 else: Payload.len
  var info = TorrentInfo(name: "tail", pieceLength: (if web: Payload.len else: BlockSize), totalLength: total,
    files: @[FileEntry(path: "tail", length: total)])
  for b in sha1mod.sha1(Payload): info.pieces.add(char(b))
  if web: info.pieces.add(info.pieces)
  var cfg = defaultConfig()
  cfg.downloadDir = path
  cfg.listenPort = 0
  cfg.enableDht = false
  cfg.enableLsd = false
  cfg.enableUtp = false
  cfg.enableHolepunch = false
  cfg.enablePex = false
  cfg.maxRacersPerBlock = 2
  cfg.enableRacing = true
  cfg.enableOptimisticVerification = false
  result = newTorrentClient(TorrentMetainfo(info: info), cfg)
  result.storageMgr = newStorageManager(info, path)
  result.storageMgr.openFiles()
  result.state = csDownloading

proc deliver(tc: TorrentClient, evt: sink PeerEvent) =
  checked lock(tc.mtx)
  try:
    checked tc.handlePeerEvent(move(evt))
  finally:
    unlock(tc.mtx)

proc drain(tc: TorrentClient) =
  # Frame writes and disk commits are synchronous on this single-thread
  # fixture. Also service deferred handoffs before taking a snapshot.
  for pass in 0..2:
    checked cpsYield()
    while not tc.peerEvents.isEmpty:
      tc.deliver(tc.peerEvents.tryRecv().unsafeGet)

proc connect(tc: TorrentClient, side: char, mode: string): Session =
  let p = newPeerConn("127.0.0.1", uint16(6100 + ord(side)), tc.metainfo.info.infoHash,
                      tc.peerId, tc.peerEvents)
  inc tc.nextConnGeneration
  p.connGeneration = tc.nextConnGeneration
  p.bandwidthLimiter = tc.bandwidthLimiter
  p.inbound = true
  tc.setPeer(p.cachedAddr, p)
  inc tc.halfOpenCount
  var remote: array[20, byte]
  remote[0] = byte(side)
  var greeting = encodeHandshake(p.infoHash, remote, supportExtensions = false)
  if mode.startsWith("plain"): greeting[27] = '\0'
  let inventory =
    if mode == "other": bitfieldMsg(@[0x40'u8])
    elif mode.endsWith("-all"): haveAllMsg()
    elif mode.endsWith("-none"): haveNoneMsg()
    elif mode.endsWith("-empty"): bitfieldMsg(@[0'u8])
    else: bitfieldMsg(@[0x80'u8])
  let input = newBufferStream()
  checked input.write(greeting & encodeMessage(inventory))
  let output = new(string)
  result = Session(peer: p, input: input, feed: input.writeProc, output: output)
  input.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    output[].add(data)
    completedVoidFuture()
  result.running = p.runIncoming(input)

proc finish(s: Session) =
  if not s.running.finished: s.input.signalEof()
  checked s.running

proc frame(action: string): PeerMessage =
  case action
  of "grant": unchokeMsg()
  of "choke": chokeMsg()
  of "allow": allowedFastMsg(0)
  of "have": haveMsg(0)
  of "suggest": suggestPieceMsg(0)
  of "reject": rejectRequestMsg(0, 0, Payload.len)
  of "bad-reject": rejectRequestMsg(0, 0, Payload.len - 1)
  of "block": pieceMsg(0, 0, Payload)
  else: raise newException(ValueError, action)

proc webFixture(tc: TorrentClient): Session =
  # Keep a separate piece in flight so the picker can race the HTTP
  # reservation. Stop at the same reservation boundary as downloadWebPiece.
  result = tc.connect('C', "other")
  tc.drain()
  checked result.feed(result.input, encodeMessage(unchokeMsg()))
  tc.drain()
  let ws = newWebSeed("http://fixture.invalid/tail")
  let pi = tc.reserveWebPiece()
  doAssert pi == 0
  var offsets: seq[int]
  var size: int
  discard tc.webRanges(ws, pi, offsets, size)
  tc.webSeedOwner = ws
  tc.webSeedActiveUrl = ws.url
  ws.state = wssDownloading

proc oldEvent(tc: TorrentClient, s: Session, action: string) =
  # Replay a queued event at the consumer, preserving the old generation.
  var evt = case action
    of "block": PeerEvent(kind: pekBlock, blockData: Payload)
    of "reject": PeerEvent(kind: pekRejectRequest, reqLength: Payload.len)
    of "close": PeerEvent(kind: pekDisconnected)
    of "choke": PeerEvent(kind: pekChoke)
    else: raise newException(ValueError, action)
  evt.peerAddr = s.peer.cachedAddr
  evt.connGeneration = s.peer.connGeneration
  tc.deliver(move(evt))

proc wire(history: seq[Session]): string =
  for s in history:
    let data = s.output[]
    var pos = HandshakeLength
    while pos < data.len:
      let size = readUint32BE(data, pos).int
      pos += 4
      if size == 0: continue
      let msg = decodeMessage(data[pos ..< pos + size])
      pos += size
      if msg.id in {msgRequest, msgCancel}:
        result.add(if msg.id == msgRequest: 'R' else: 'C')
        if msg.reqIndex != 0 or msg.reqBegin != 0 or msg.reqLength != Payload.len:
          result.add("(" & $msg.reqIndex & "," & $msg.reqBegin & "," & $msg.reqLength & ")")
  if result.len == 0: result = "-"

proc nonempty(label: string): string =
  if label.len == 0: "-" else: label

proc snapshot(tc: TorrentClient, peers: Endpoints): string =
  let pm = tc.pieceMgr
  var live, queues, racers: string
  var pending = 0
  for side, history in peers:
    if history.len == 0: continue
    let p = history[^1].peer
    if p.state == psActive and tc.peers.getOrDefault(p.cachedAddr) == p:
      live.add(side)
      pending += p.pendingRequests
      for req in p.activeRequests:
        queues.add(side)
        if req != (0, 0): queues.add($req)
    for key in pm.getRacingPeers(0, 0):
      if key == p.cachedAddr: racers.add(side)
  result = $pm.pieces[0].blockAt(0).state & " free=" & $pm.getNeededBlocks(0).len &
    " web=" & $ord(tc.webSeedPiece == 1) & " bytes=" & $pm.downloaded &
    " accepted=" & $tc.peerBlockBytes & " live=" & nonempty(live) &
    " queues=" & nonempty(queues) & " pending=" & $pending &
    " racers=" & nonempty(racers) & " extra=" & $pm.raceTracker.extraOwners &
    " A=" & wire(peers['A']) & " B=" & wire(peers['B'])

proc runTrace(trace: string): string =
  let path = createTempDir("swell-block-owner-", "")
  defer: removeDir(path)
  let web = trace.startsWith("web")
  let tc = fixture(path, web)
  var peers: Endpoints
  var background: Session
  defer:
    for history in peers:
      for session in history: session.finish()
    if background != nil: background.finish()
    tc.releaseTransfers()
  for token in trace.splitWhitespace():
    if token == "web":
      background = tc.webFixture()
    elif token == "timeout":
      checked lock(tc.mtx)
      try:
        tc.refreshRequests(epochTime() + StaleRequestTimeoutSec + 1)
      finally:
        unlock(tc.mtx)
    else:
      let side = token[0]
      let generation = ord(token[1]) - ord('0')
      let action = token[3..^1]
      if action.startsWith("fast") or action.startsWith("plain"):
        peers[side].add(tc.connect(side, action))
      elif generation < peers[side].len:
        tc.oldEvent(peers[side][generation - 1], action)
      elif action == "close":
        peers[side][^1].finish()
      else:
        let s = peers[side][^1]
        if not s.running.finished and not s.input.closed:
          checked s.feed(s.input, encodeMessage(frame(action)))
    tc.drain()
  tc.snapshot(peers)

discard getEventLoop()
for trace in stdin.lines:
  echo runTrace(trace)
