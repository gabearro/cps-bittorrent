## A peer interested in our data has a real grant. Observe each requested
## response at the queue handed to its writer, including before BEP 9 ends.
include cps/bittorrent/client
import cps/bittorrent/sha1 as fixtureHash
import std/[tempfiles, options]

proc deliver(tc: TorrentClient, p: PeerConn, evt: sink PeerEvent) =
  evt.peerAddr = p.cachedAddr
  evt.connGeneration = p.connGeneration
  let f = tc.handlePeerEvent(move(evt))
  runCps(f)
  f.read()

proc take(p: PeerConn, raw: string): string =
  var answers: seq[string]
  while p.commands.len > 0:
    let msg = p.commands.tryRecv().get()
    case msg.id
    of msgExtended:
      if msg.extId == ExtHandshakeId: continue
      doAssert msg.extId == p.extensions.remoteId(UtMetadataName)
      let response = decodeMetadataMsg(msg.extPayload)
      doAssert response.piece == 0
      case response.msgType
      of mtReject: answers.add("-info")
      of mtData:
        doAssert response.data == raw and response.totalSize == raw.len
        answers.add("+info")
      else: raise newException(ValueError, "unexpected metadata request")
    of msgRejectRequest:
      doAssert msg.reqBegin == 0 and msg.reqLength == 4
      answers.add("-b" & $msg.reqIndex)
    of msgPiece:
      doAssert msg.blockBegin == 0 and msg.blockData == ["abcd", "efgh"][msg.blockIndex]
      answers.add("+b" & $msg.blockIndex)
    else: discard
  if answers.len == 0: "." else: answers.join(",")

proc observe(line, root, raw: string): string =
  let words = line.splitWhitespace()
  let tc = newMagnetClient(fixtureHash.sha1(raw), @[], "",
    ClientConfig(downloadDir: root / words[1], maxPeers: 4, uploadSlots: 1))
  tc.state = csDownloading
  runCps(lock(tc.mtx))
  defer:
    unlock(tc.mtx)
    tc.stop()
    tc.releaseNetwork()
    tc.releaseTransfers()
  let p = newPeerConn("127.0.0.1", 5790, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  p.state = psActive
  p.source = srcTracker
  p.peerSupportsExtensions = true
  p.peerSupportsFastExt = words[0] == "fast"
  p.connGeneration = 1
  tc.setPeer(p.cachedAddr, p)
  tc.deliver(p, PeerEvent(kind: pekConnected))
  var ext = newExtensionRegistry()
  discard ext.registerExtension(UtMetadataName)
  p.extensions.decodeExtHandshake(ext.encodeExtHandshake())
  tc.deliver(p, PeerEvent(kind: pekExtHandshake, extRegistry: p.extensions))
  tc.deliver(p, PeerEvent(kind: pekInterested))
  doAssert p.take(raw) == "."
  var answers: seq[string]
  for i in 2 ..< words.len:
    let event = words[i]
    if event == "ready":
      let f = tc.receiveMetainfo(raw, epochTime())
      runCps(f)
      f.read()
      doAssert tc.pieceMgr.verifiedCount ==
        (if words[1] == "full": 2 elif words[1] == "first": 1 else: 0)
      doAssert p.take(raw) == "."
      continue
    doAssert p.state == psActive and not p.amChoking
    if event == "info":
      tc.deliver(p, PeerEvent(kind: pekExtMessage, extName: UtMetadataName,
        extPayload: encodeMetadataRequest(0)))
    else:
      let piece = parseInt(event[1 .. ^1])
      tc.deliver(p, PeerEvent(kind: pekRequest, reqIndex: piece.uint32,
        reqBegin: 0, reqLength: 4))
    answers.add(p.take(raw))
  answers.join(" ")

discard getEventLoop()
let directory = createTempDir("model-bootstrap-", "")
try:
  for name in ["missing", "full", "first"]:
    createDir(directory / name / "demo")
  writeFile(directory / "full" / "demo" / "demo", "abcdefgh")
  writeFile(directory / "first" / "demo" / "demo", "abcd----")
  var raw = "d6:lengthi8e4:name4:demo12:piece lengthi4e6:pieces40:"
  for data in ["abcd", "efgh"]:
    for c in fixtureHash.sha1(data): raw.add(char(c))
  raw.add('e')
  for trace in stdin.lines:
    echo observe(trace, directory, raw)
finally:
  removeDir(directory)
