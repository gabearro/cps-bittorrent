## Synthetic peer events at the client boundary. No peer loop, dial or tracker.
include cps/bittorrent/client
import std/[options, tempfiles]

const
  Pieces = 16
  Span = 128

proc fixture(dir: string, seed: bool, slots: int, rotate: bool): TorrentClient =
  let info = TorrentInfo(name: "payload", pieceLength: Span, totalLength: Span * Pieces,
    pieces: repeat('x', 20 * Pieces), files: @[FileEntry(path: "payload", length: Span * Pieces)])
  let cfg = ClientConfig(downloadDir: dir, enableDiskPipeline: true, uploadSlots: slots,
    uploadPolicy: (if rotate: uspRoundRobin else: uspReciprocal), maxPeers: 80)
  result = newTorrentClient(TorrentMetainfo(info: info), cfg)
  result.storageMgr = newStorageManager(info, dir)
  result.storageMgr.openFiles()
  var verified = newSeq[bool](Pieces)
  for i in 0 ..< Pieces: verified[i] = seed or i != Pieces - 1
  result.restoreVerifiedPieces(verified)
  result.state = if seed: csSeeding else: csDownloading

proc event(tc: TorrentClient, p: PeerConn, evt: PeerEvent): CpsVoidFuture =
  var addressed = evt
  addressed.peerAddr = p.cachedAddr
  addressed.connGeneration = p.connGeneration
  tc.handlePeerEvent(addressed)

proc joinPeer(tc: TorrentClient, index: int, fast: bool): CpsFuture[PeerConn] {.cps.} =
  let p = newPeerConn("127.0.0." & $(index + 1), 6000, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents)
  p.state = psActive
  p.connGeneration = uint32(index + 1)
  p.peerSupportsFastExt = fast
  tc.setPeer(p.cachedAddr, p)
  await tc.event(p, PeerEvent(kind: pekConnected))
  if fast:
    await tc.event(p, PeerEvent(kind: pekHaveNone))
  else:
    await tc.event(p, PeerEvent(kind: pekBitfield, bitfield: newBitfield(Pieces)))
  return p

proc interest(tc: TorrentClient, p: PeerConn, on: bool): CpsVoidFuture =
  tc.event(p, if on: PeerEvent(kind: pekInterested) else: PeerEvent(kind: pekNotInterested))

proc leave(tc: TorrentClient, p: PeerConn): CpsVoidFuture =
  p.state = psDisconnected
  p.commands.close()
  tc.event(p, PeerEvent(kind: pekDisconnected))

proc slots(tc: TorrentClient, crew: seq[PeerConn], words: seq[string]): CpsFuture[string] {.cps.} =
  var now = 100.0
  var samples: seq[string]
  if words[1] == "rotate":
    var visited = initHashSet[string]()
    for p in crew: await tc.interest(p, true)
    var low = high(int)
    var highCount = 0
    for i in 0 ..< parseInt(words[4]):
      tc.refreshUnchokes(now)
      now += 10
      low = min(low, tc.unchokedPeerCount)
      highCount = max(highCount, tc.unchokedPeerCount)
      for p in crew:
        if not p.amChoking: visited.incl(p.cachedAddr)
    return "served=" & $visited.len & " grants=" & $low & "-" & $highCount

  # End provisional seed offers. Observe each subsequent event separately.
  tc.refreshUnchokes(now)
  for i in 4 ..< words.len:
    let w = words[i]
    if w == "tick":
      now += 10
      tc.refreshUnchokes(now)
    elif w[0] == 'x':
      await tc.leave(crew[parseInt(w[1..^1])])
    else:
      await tc.interest(crew[parseInt(w[1..^1])], w[0] == '+')
    let s = tc.seedStats()
    samples.add($s.interested & "/" & $tc.unchokedPeerCount & "/" & $s.waiting)
  return samples.join(" ")

proc request(tc: TorrentClient, p: PeerConn, index, offset: uint32, cancel: bool): CpsVoidFuture =
  if cancel:
    tc.event(p, PeerEvent(kind: pekCancel, reqIndex: index, reqBegin: offset, reqLength: 1))
  else:
    tc.event(p, PeerEvent(kind: pekRequest, reqIndex: index, reqBegin: offset, reqLength: 1))

proc grants(crew: seq[PeerConn]): string =
  for i, p in crew:
    if p.state == psActive and not p.amChoking: result.add(char(ord('A') + i))
  if result.len == 0: result = "-"

proc ordinaryIndex(p: PeerConn): uint32 =
  while result in p.outboundAllowedFast: inc result

proc submitReads(tc: TorrentClient): CpsVoidFuture =
  # Keep --against usable with engines that submitted reads asynchronously.
  when typeof(tc.issueReads()) is CpsVoidFuture:
    tc.issueReads()
  else:
    tc.issueReads()
    completedVoidFuture()

proc exercise(tc: TorrentClient, crew: seq[PeerConn], words: seq[string]): CpsFuture[string] {.cps.} =
  let a = crew[0]
  # Name the requested pieces relative to the real advertised Allowed Fast set.
  let ordinary = a.ordinaryIndex()
  var observations: seq[string]
  var now = 100.0
  for i in 2 ..< words.len:
    let w = words[i]
    if w == "tick":
      tc.refreshUnchokes(now)
      now += 10
      observations.add(grants(crew))
    elif w[0] in {'A', 'B'}:
      let p = crew[ord(w[0]) - ord('A')]
      if w[1] == 'x': await tc.leave(p)
      else: await tc.interest(p, w[1] == '+')
      observations.add(grants(crew))
    elif w == "submit":
      await tc.submitReads()
    elif w.startsWith("fill"):
      for j in 0 ..< parseInt(w[4..^1]):
        await tc.request(a, ordinary, j.uint32, false)
    else:
      let cancel = w[0] == '!'
      let key = w[ord(cancel)..^1]
      let index = if key[0] == 'f': a.outboundAllowedFast[0] else: ordinary
      await tc.request(a, index, parseInt(key[1..^1]).uint32, cancel)
  return observations.join(",")

proc label(p: PeerConn, index, offset: uint32, length: int): string =
  if index == p.ordinaryIndex(): result = "n"
  elif p.outboundAllowedFast.len > 0 and index == p.outboundAllowedFast[0]: result = "f"
  else: result = "unknown(" & $index & ")"
  result.add($offset)
  if length != 1: result.add("/" & $length)

proc replies(p: PeerConn): string =
  var controls: string
  var messages: seq[string]
  while true:
    let next = p.commands.tryRecv()
    if next.isNone: break
    let m = next.get
    case m.id
    of msgUnchoke: controls.add('U')
    of msgChoke: controls.add('C')
    of msgPiece:
      messages.add("P" & p.label(m.blockIndex, m.blockBegin, m.blockData.len))
    of msgRejectRequest:
      messages.add("R" & p.label(m.reqIndex, m.reqBegin, m.reqLength.int))
    else: discard
  messages.sort()
  " A=" & controls & " replies=" & (if messages.len == 0: "-" else: messages.join(","))

proc replay(dir: string, words: seq[string]): CpsFuture[string] {.cps.} =
  let scheduling = words[1] in ["slots", "rotate"]
  let cap = if scheduling: parseInt(words[2]) else: 1
  let peers = if scheduling: parseInt(words[3]) else: 2
  let tc = fixture(dir, words[0] == "seed", cap, words[1] != "slots")
  var crew: seq[PeerConn]
  var observed: string
  # The worker cannot take its next turn while peer events hold the lock.
  # "submit" optionally starts the head read before later events.
  await lock(tc.mtx)
  try:
    for i in 0 ..< peers:
      let p = await tc.joinPeer(i, words[1] == "fast")
      crew.add(p)
    if scheduling: observed = await tc.slots(crew, words)
    else: observed = await tc.exercise(crew, words)
  finally:
    unlock(tc.mtx)
  await tc.drainDisk()
  if tc.storageFailure != nil: raise tc.storageFailure
  if not scheduling: observed.add(replies(crew[0]))
  tc.stop()
  tc.releaseTransfers()
  return observed

let directory = createTempDir("swarm-uploads-", "")
try:
  writeFile(directory / "payload", repeat('x', Span * Pieces))
  for line in stdin.lines:
    echo runCps(replay(directory, line.splitWhitespace()))
finally:
  removeDir(directory)
