## BEP 52 metainfo, authenticated piece proofs, hybrid layout and storage.
import std/[os, strutils, tables, tempfiles]
import cps/bittorrent/[bencode, hash_exchange, metadata, metainfo, peer_protocol,
                       pieces, storage, webseed, sha1]
include v2_fixture

template rejected(kind: typedesc, action: untyped) =
  block:
    var failed = false
    try:
      action
    except kind:
      failed = true
    doAssert failed

proc checkStorage(info: TorrentInfo) =
  let dir = createTempDir("cps-v2-test-", "")
  var held, borrowed: int
  proc permit(acquire: bool): bool {.gcsafe.} =
    if acquire:
      inc held
      inc borrowed
    else: dec held
    true
  let sm = newStorageManager(info, dir, scanWorker = permit)
  try:
    when defined(posix):
      let fresh = dir / "sparse"
      let cache = dir / "resume"
      createDir(fresh)
      let partial = newStorageManager(info, fresh)
      defer: partial.closeFiles()
      doAssert partial.openAndVerify(cache) == @[false, false, false, false, false]
      # Short intermediate v2 tails fall back to physical verification.
      doAssert partial.resumeStats.bytesHashed == (if info.hasV1: 0 else: 3 + 213)
      partial.writePiece(2, v2Bytes(2))
      partial.closeWithResume(@[0x20'u8])
      doAssert partial.openAndVerify(cache) == @[false, false, true, false, false]
      doAssert partial.resumeStats.hits == 5 and partial.resumeStats.bytesHashed == 0
    sm.openFiles()
    let pm = newPieceManager(info)
    var remaining = info.totalLength
    for i in [3, 0, 4, 1, 2]:
      let body = v2Bytes(i)
      doAssert info.pieceSize(i) == body.len
      let expected = info.pieceCheck(i)
      doAssert expected.checkPiece(body)
      doAssert not expected.checkPiece(body & "x")
      var corrupted = body
      corrupted[^1] = '!'
      doAssert not expected.checkPiece(corrupted)
      for request in pm.getNeededBlocks(i):
        let past = request.offset + request.length
        doAssert past <= body.len
        let complete = pm.receiveBlock(i, request.offset, body[request.offset ..< past])
        doAssert complete == (past == body.len)
      doAssert pm.verifyPiece(i)
      sm.writePiece(i, body)
      remaining -= body.len
      doAssert pm.bytesRemaining == remaining
      let span = info.pieceSpanSize(i)
      doAssert span == (if info.hasV1: V2Size else: body.len)
      doAssert sm.readBlock(i, 0, span) == body & newString(span - body.len)
      if span > body.len:
        doAssert sm.readBlock(i, body.len, span - body.len) == newString(span - body.len)
      rejected(StorageError): discard sm.readBlock(i, 1, span)
    doAssert pm.isComplete and pm.progress == 1
    pm.resetPiece(0)
    doAssert pm.bytesRemaining == 3
    doAssert pm.receiveBlock(0, 0, "abc")
    pm.markOptimistic(0)
    doAssert pm.optimisticBytes == 3 and pm.bytesRemaining == 3
    pm.resetPiece(0)
    doAssert pm.optimisticBytes == 0
    pm.restoreVerifiedPiece(0)
    doAssert pm.bytesRemaining == 0
    doAssert sm.verifyExistingFiles(info) == @[true, true, true, true, true]
    # Only the two complete pieces in file b can run together. The short
    # tails and padding on either side need their own exact geometry.
    when defined(macosx) and defined(gcAtomicArc):
      doAssert borrowed == 1 and held == 0
    doAssert sm.resumeStats.bytesHashed == info.totalLength
    sm.writePiece(2, repeat('!', V2Size))
    doAssert sm.verifyExistingFiles(info) == @[true, true, false, true, true]
    if info.hasV1 and info.metaVersion == 2:
      # Make the v1 digest match the bad bytes. The independent piece
      # layer must still reject them on the parallel inspection path.
      var conflicting = info
      for i, b in sha1(repeat('!', V2Size)): conflicting.pieces[40 + i] = char(b)
      let inspect = newStorageManager(conflicting, dir, scanWorker = permit)
      doAssert inspect.inspectStoredPieces() == @[true, true, false, true, true]
    doAssert held == 0
    sm.writePiece(2, v2Bytes(2))
    sm.closeFiles()
    doAssert readFile(dir / "a") == "abc"
    doAssert readFile(dir / "b") == repeat('x', 2 * V2Size + 213)
    doAssert readFile(dir / "sub/c") == repeat('y', V2Size - 100)
    doAssert getFileSize(dir / "z") == 0
    doAssert not dirExists(dir / ".pad")
  finally:
    sm.closeFiles()
    removeDir(dir)

for hybrid in [false, true]:
  let fixture = v2Fixture(hybrid)
  let meta = parseTorrent(encode(fixture))
  doAssert meta.rawInfoDict == encode(fixture["info"])
  doAssert meta.rawPieceLayers == encode(fixture["piece layers"])
  let info = meta.info
  doAssert info.name == "demo" and info.pieces == fixture["info"].optStr("pieces")
  doAssert info.metaVersion == 2 and info.hasV1 == hybrid
  doAssert info.layersComplete and info.encodePieceLayers() == meta.rawPieceLayers
  doAssert info.totalLength == 3 + 2 * V2Size + 213 + V2Size - 100
  doAssert info.pieceCount == 5 and info.files.len == 4
  doAssert info.fileOffset(1) == V2Size and info.fileOffset(2) == V2Size * 4
  doAssert info.files[0].padLength == 65533 and info.files[1].padLength == 65323
  doAssert info.lastPieceLength == V2Size - 100
  doAssert info.fileForPiece(0) == 0 and info.fileForPiece(3) == 1
  doAssert info.fileForPiece(4) == 2 and info.fileForPiece(5) == -1
  doAssert info.infoHashV2 == sha256(meta.rawInfoDict)
  if hybrid:
    doAssert info.infoHashV2.hashBytes == parseHexStr(V2HybridHash)
    doAssert info.infoHash == info.infoHashV1
    doAssert info.alternateInfoHash == info.infoHashV2.truncated
  else:
    doAssert info.infoHash == info.infoHashV2.truncated
    doAssert info.alternateInfoHash == info.infoHash
  let ranges = buildPieceRanges("https://example.invalid/", info, 3, 213)
  doAssert ranges.len == 1 and ranges[0].url.endsWith("/b")
  doAssert ranges[0].rangeStart == V2Size * 2 and ranges[0].rangeEnd == V2Size * 2 + 212
  info.checkStorage()
echo "PASS: libtorrent v2 and hybrid oracle, short tails, disk rechecks, virtual padding and byte counts"

block paddedV1:
  let meta = parseTorrent(encode(paddedV1Fixture()))
  let info = parseRawInfoDict(meta.rawInfoDict, meta.info.infoHash)
  doAssert info == meta.info and info.hasV1 and info.metaVersion == 0
  doAssert info.infoHash == info.infoHashV1 and info.infoHashV2 == default(Hash256)
  doAssert info.alternateInfoHash == info.infoHash and info.encodePieceLayers() == ""
  doAssert info.files.len == 4 and info.pieceCount == 5
  doAssert info.totalLength == 3 + 2 * V2Size + 213 + V2Size - 100
  doAssert info.fileOffset(1) == V2Size and info.fileOffset(2) == 4 * V2Size
  doAssert info.lastPieceLength == V2Size - 100
  doAssert info.pieceCheck(0).v1 and not info.pieceCheck(0).v2
  doAssert info.pieceCheck(0).padding == V2Size - 3
  info.checkStorage()
  echo "PASS: repeated v1 padding paths, payload accounting, SHA-1 and zero-filled uploads"

block sharedV1:
  let torrent = paddedV1Fixture()
  let legacy = torrent["info"]
  legacy["pieces"] = bStr(parseHexStr(V2LegacyPieces[0 ..< 40]))
  let pad = v1File(".pad/65533", V2Size - 3, true)
  legacy["files"] = bList(v1File(".pad", 1), v1File("shared", 2), pad)
  let info = parseTorrent(encode(torrent)).info
  let ranges = buildPieceRanges("https://example.invalid/root", info, 0, info.pieceSize(0))
  doAssert ranges.len == 2 and ranges[0].url.endsWith("/.pad") and ranges[1].url.endsWith("/shared")
  let dir = createTempDir("cps-v1-test-", "")
  let sm = newStorageManager(info, dir)
  try:
    sm.openFiles()
    sm.writePiece(0, "abc")
    doAssert sm.verifyExistingFiles(info) == @[true]
    doAssert sm.readBlock(0, 1, 4) == "bc\0\0"
    sm.closeFiles()
    doAssert readFile(dir / ".pad") == "a" and readFile(dir / "shared") == "bc"
  finally:
    sm.closeFiles()
    removeDir(dir)
  pad.dictVal.del("path")
  legacy["files"] = bList(v1File("dir/file", 3), pad)
  let single = parseTorrent(encode(torrent)).info
  let request = buildRangeUrl("https://example.invalid/root", single, 0, 0, 3)
  doAssert request.url.endsWith("/root/dir/file") and single.pieceCheck(0).checkPiece("abc")
  echo "PASS: unflagged .pad, shared file regions and web seed URLs with synthetic gaps"

block malformed:
  template invalid(edit: untyped) =
    block:
      let t {.inject.} = v2Fixture(true)
      edit
      rejected(MetainfoError): discard parseTorrent(encode(t))
  invalid: t["info"]["meta version"] = bInt(3)
  invalid: t["info"]["piece length"] = bInt(8192)
  invalid: t["info"]["piece length"] = bInt(65535)
  let huge = v2Fixture()
  huge["info"]["piece length"] = bInt(256 * 1024 * 1024)
  huge["piece layers"] = bDict()
  rejected(MetainfoError): discard parseTorrent(encode(huge))
  invalid: t["info"]["file tree"]["a"] = v2Leaf(3)
  invalid: t["info"]["file tree"]["a"]["nested"] = v2Leaf(3, V2RootA)
  invalid: t["info"]["file tree"]["z"] = v2Leaf(0, V2RootA)
  invalid: t["info"]["file tree"][".."] = v2Leaf(3, V2RootA)
  invalid: t["info"]["file tree"]["a"][""]["attr"] = bStr("l")
  invalid: t["info"]["files"].listVal[0]["path"] = bList(bStr("different"))
  invalid: t["info"]["files"].listVal[1]["length"] = bInt(65532)
  invalid: t["info"]["files"].listVal[1]["attr"] = bStr("")
  invalid: t.dictVal.del("piece layers")
  invalid: t["piece layers"] = bDict()
  invalid: t["piece layers"][parseHexStr(V2RootA)] = bStr(parseHexStr(V2RootA))
  invalid: t["piece layers"][parseHexStr(V2RootB)] = bStr(newString(3 * 32))
  invalid: t["piece layers"][parseHexStr(V2RootB)] = bStr(newString(2 * 32))
  let legacyMismatch = v2Fixture(true)
  legacyMismatch["info"]["pieces"].strVal[0] = '\0'
  let mismatch = parseTorrent(encode(legacyMismatch)).info
  doAssert not mismatch.pieceCheck(0).checkPiece("abc")
  let raw = encode(v2Fixture()["info"])
  rejected(MetainfoError): discard parseTorrent("d4:info" & raw & "4:info" & raw & "e")
  rejected(MetainfoError): discard parseRawInfoDict(raw, default(array[20, byte]))
  echo "PASS: reject inconsistent hybrids, unknown versions and unauthenticated layers"

block identities:
  let meta = parseTorrent(encode(v2Fixture(true)))
  let topic = "urn:btmh:1220" & V2HybridHash
  let uri = "magnet:?xt=" & topic
  let pure = parseMagnet(uri)
  doAssert not pure.hasV1 and pure.infoHashV2 == meta.info.infoHashV2
  doAssert pure.infoHash == meta.info.infoHashV2.truncated
  let hybrid = parseMagnet(uri & "&xt=urn:btih:" & meta.info.infoHashHex & "&so=0,2-3")
  doAssert hybrid.hasV1 and hybrid.infoHash == meta.info.infoHash
  doAssert hybrid.infoHashV2 == pure.infoHashV2 and hybrid.selectedFiles == @[0, 2, 3]
  let resolved = parseRawInfoDict(meta.rawInfoDict, pure.infoHash)
  doAssert resolved.infoHash == pure.infoHash and resolved.alternateInfoHash == hybrid.infoHash
  rejected(ValueError): discard parseMagnetLink(uri)
  rejected(ValueError): discard parseMagnet(uri & "0")
  rejected(ValueError): discard parseMagnet(uri.replace("1220", "1120"))
  rejected(ValueError): discard parseMagnet(uri & "&xt=" & topic[0 .. ^2] & "9")
  let raw = meta.rawInfoDict
  for both in [false, true]:
    let route = if both: hybrid.infoHash else: pure.infoHash
    var expected = pure.infoHashV2
    expected[^1] = expected[^1] xor 1
    let bad = newMetadataExchange(route, expected, both)
    bad.initFromSize(raw.len)
    doAssert bad.receivePiece(0, raw)
    doAssert bad.assembleAndVerify() == "" and not bad.complete and bad.receivedCount == 0
    let good = newMetadataExchange(route, pure.infoHashV2, both)
    good.initFromSize(raw.len)
    doAssert good.receivePiece(0, raw) and good.assembleAndVerify() == raw
  echo "PASS: both exact topics bind full digests beyond the 20-byte routing key"

block protocol:
  let info = parseTorrent(encode(v2Fixture(true))).info
  let hs = decodeHandshake(encodeHandshake(info.infoHash, default(array[20, byte]),
                                          upgradeV2 = true))
  doAssert hs.supportsUpgrade and hs.supportsExtensions
  let q = HashRequest(root: info.files[1].piecesRoot, baseLayer: 2, length: 4, proofLayers: 1)
  let answer = info.hashReply(q)
  doAssert answer == parseHexStr(V2LayerB) & zeroNode(2).hashBytes
  for message in [PeerMessage(id: msgHashRequest, hashRequest: q),
                  PeerMessage(id: msgHashes, hashRequest: q, hashes: answer),
                  PeerMessage(id: msgHashReject, hashRequest: q)]:
    let frame = encodeMessage(message)
    doAssert frame.len == 53 + message.hashes.len and frame[4].ord == message.id.int
    let decoded = decodeMessage(frame[4 .. ^1])
    doAssert decoded.id == message.id and decoded.hashRequest == q
    doAssert decoded.hashes == message.hashes
    rejected(ValueError): discard decodeMessage(frame[4 .. ^2])
    rejected(ValueError): discard decodeMessage(frame[4 .. ^1] & "x")
  for length in [0'u32, 1, 3, 8, high(uint32)]:
    var bad = q
    bad.length = length
    doAssert not info.hashRange(bad).valid
  for index in [1'u32, 2, 4, high(uint32)]:
    var bad = q
    bad.index = index
    doAssert not info.hashRange(bad).valid
  for layer in [1'u32, 3, 4, high(uint32)]:
    var bad = q
    bad.baseLayer = layer
    doAssert not info.hashRange(bad).valid
  var bad = q
  bad.proofLayers = high(uint32)
  doAssert not info.hashRange(bad).valid
  echo "PASS: hash wire messages, upgrade bit, exact framing and validated ranges"

block largeLayer:
  # More batches than the live request window, with a final singleton and
  # two files sharing one layer. No payload file or giant piece buffer.
  let count = HashBatchSize * LayerWindowSize + 1
  var layer = newStringOfCap(count * 32)
  for i in 0 ..< count: layer.add(sha256($i).hashBytes)
  let root = layerRoot(layer, 2)
  let t = v2Fixture()
  let tree = bDict()
  tree["a"] = v2Leaf(count * V2Size, root.hashBytes.toHex)
  tree["b"] = v2Leaf(count * V2Size, root.hashBytes.toHex)
  t["info"]["file tree"] = tree
  t["piece layers"] = bDict()
  t["piece layers"][root.hashBytes] = bStr(layer)
  let meta = parseTorrent(encode(t))
  var target = parseRawInfoDict(meta.rawInfoDict, meta.info.infoHash)
  doAssert not target.layersComplete
  rejected(MetainfoError): discard target.pieceCheck(0)
  let window = newLayerExchange(target)
  doAssert window.slots.len == LayerWindowSize
  var completed = 0
  while window.slots.len != 0:
    doAssert window.slots.len <= LayerWindowSize
    let q = window.slots[^1].request
    window.slots[^1].source = "trusted"
    window.slots[^1].generation = 7
    let reply = meta.info.hashReply(q)
    doAssert window.acceptLayerReply(target, "other", 7, q, reply) == lrIgnored
    doAssert window.acceptLayerReply(target, "trusted", 6, q, reply) == lrIgnored
    doAssert window.slots[^1].source == "trusted"
    var damaged = reply
    damaged[^1] = char(ord(damaged[^1]) xor 1)
    doAssert window.acceptLayerReply(target, "trusted", 7, q, damaged) == lrRejected
    doAssert window.slots[^1].source == ""
    window.slots[^1].source = "replacement"
    doAssert window.acceptLayerReply(target, "replacement", 7, q, reply) == lrAccepted
    doAssert window.acceptLayerReply(target, "replacement", 7, q, reply) == lrIgnored
    inc completed
    doAssert window.receivedBatches == completed
  doAssert completed == LayerWindowSize + 1 and target.layersComplete
  doAssert window.batches == completed
  doAssert target.encodePieceLayers() == meta.rawPieceLayers
  doAssert target.pieceCheck(2 * count - 1).piecesRoot == sha256($(count - 1))
  echo "PASS: bounded out-of-order proofs, stale/replayed responses, retries and shared file roots"
