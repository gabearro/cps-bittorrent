## Loopback seeder failures and piece-selection regressions. Real upload
## scheduling, including optimistic rotation and interval rates, is tested
## by test_unchoke.nim.

import std/[tempfiles, os, strutils, sets]
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/tcp
import cps/io/buffered
import cps/io/timeouts
import cps/bittorrent/metainfo
import cps/bittorrent/peer_protocol
import cps/bittorrent/fast_extension
import cps/bittorrent/pieces
import cps/bittorrent/sha1
import cps/bittorrent/utils
import cps/bittorrent/client
import cps/bittorrent/storage
import cps/io/nat

# ============================================================
# Test helpers
# ============================================================

proc makeSeedFixture(pieceCount: int = 16): tuple[meta: TorrentMetainfo, data: string] =
  const PieceLen = 16384
  result.meta.info.name = "swarm-issue-test"
  result.meta.info.pieceLength = PieceLen
  result.meta.info.totalLength = PieceLen * pieceCount
  result.meta.info.files = @[
    FileEntry(path: "payload.bin", length: result.meta.info.totalLength)
  ]
  result.data = newString(result.meta.info.totalLength)
  for i in 0 ..< result.data.len:
    result.data[i] = char((i * 31 + 7) mod 256)
  var piecesRaw = ""
  for p in 0 ..< pieceCount:
    let start = p * PieceLen
    let hash = sha1(result.data[start ..< start + PieceLen])
    for b in hash:
      piecesRaw.add(char(b))
  result.meta.info.pieces = piecesRaw
  result.meta.info.infoHash = sha1(piecesRaw)

proc seedingConfig(): ClientConfig =
  var cfg = defaultConfig()
  cfg.listenPort = 0
  cfg.maxPeers = 8
  cfg.enableDht = false
  cfg.enablePex = false
  cfg.enableLsd = false
  cfg.enableUtp = false
  cfg.enableWebSeed = false
  cfg.enableTrackerScrape = false
  cfg.enableHolepunch = false
  # Provide a dummy NatManager to skip NAT discovery (PCP/NAT-PMP/UPnP each have 3s timeouts)
  cfg.sharedNatMgr = NatManager(protocol: npNone)
  cfg

proc setupSeeder(fixture: tuple[meta: TorrentMetainfo, data: string],
                 tempDir: string): TorrentClient =
  let torrentDir = tempDir / fixture.meta.info.name
  createDir(torrentDir)
  writeFile(torrentDir / fixture.meta.info.files[0].path, fixture.data)
  var cfg = seedingConfig()
  cfg.downloadDir = tempDir
  result = newTorrentClient(fixture.meta, cfg)

# ============================================================
# Issue 1: pekRequest silently drops requests when storageMgr.readBlock
#          raises StorageError — peer hangs, no REJECT sent.
#
# Reproduction: Connect to a seeder, request a valid piece from a
# valid index, but arrange for the underlying file to be truncated.
# Before fix: peer hangs forever waiting for PIECE, gets no REJECT.
# After fix: the peer receives a BEP 6 REJECT, and the seeder reports
#             the failed storage read before it stops.
# ============================================================

proc issueStorageErrorDropsRequest(): CpsVoidFuture {.cps.} =
  let fixture = makeSeedFixture()
  let tempDir = createTempDir("cps-bt-issue-storage-", "")
  var client: TorrentClient = nil
  var clientFut: CpsVoidFuture = nil
  var leecher: TcpStream = nil

  try:
    client = setupSeeder(fixture, tempDir)
    clientFut = start(client)

    # Wait for seeding state
    var spins = 0
    while spins < 200:
      if client.state == csSeeding and client.config.listenPort > 0:
        break
      await cpsSleep(50)
      inc spins
    assert client.state == csSeeding, "seeder did not become ready"

    # Connect as leecher FIRST, before corrupting storage
    leecher = await withTimeout(tcpConnect("127.0.0.1", client.config.listenPort.int), 3000)
    let stream = leecher.AsyncStream
    let reader = newBufferedReader(stream, 65536)

    var leecherId: array[20, byte]
    for i in 0 ..< 20:
      leecherId[i] = byte(0xA0 + i)
    await stream.write(encodeHandshake(fixture.meta.info.infoHash, leecherId, supportExtensions = true))

    let hsData = await withTimeout(reader.readExact(HandshakeLength), 3000)
    discard decodeHandshake(hsData)

    # Drain initial messages (bitfield, allowed_fast, etc.)
    var allowedPiece = -1
    var sawAvailability = false
    var msgCount = 0
    while msgCount < 64:
      let lenData = await withTimeout(reader.readExact(4), 3000)
      let msgLen = int(readUint32BE(lenData, 0))
      if msgLen == 0:
        inc msgCount
        continue
      let payload = await withTimeout(reader.readExact(msgLen), 3000)
      let msg = decodeMessage(payload)
      if msg.id == msgHaveAll:
        sawAvailability = true
      if msg.id == msgAllowedFast:
        assert sawAvailability, "HAVE_ALL should precede ALLOWED_FAST"
        allowedPiece = msg.fastPieceIndex.int
        break
      inc msgCount

    assert allowedPiece >= 0, "need allowed_fast piece"

    # NOW corrupt storage — after connection is established and initial messages drained.
    # Close files and delete the payload to make readBlock fail with a CatchableError.
    # The close+delete guarantees the next open attempt and fd-based reads both fail.
    client.storageMgr.closeFiles()
    let payloadPath = tempDir / fixture.meta.info.name / "payload.bin"
    removeFile(payloadPath)

    # Request piece — readBlock should fail with IOError.
    # Before fix: IOError crashes the event loop, peer gets TCP RST (no REJECT).
    # After fix: try/except in pekRequest handler sends REJECT cleanly.
    let reqLen = fixture.meta.info.pieceLength
    await stream.write(encodeMessage(requestMsg(uint32(allowedPiece), 0, uint32(reqLen))))

    # A clean disconnect alone is not a BEP 6 rejection.
    var gotReject = false
    var gotPiece = false
    var gotDisconnect = false
    var readCount = 0
    while readCount < 32 and not gotReject and not gotPiece and not gotDisconnect:
      try:
        let lenData = await withTimeout(reader.readExact(4), 2000)
        let msgLen = int(readUint32BE(lenData, 0))
        if msgLen == 0:
          inc readCount
          continue
        let payload = await withTimeout(reader.readExact(msgLen), 2000)
        let msg = decodeMessage(payload)
        if msg.id == msgRejectRequest:
          gotReject = true
        elif msg.id == msgPiece:
          gotPiece = true
      except TimeoutError:
        raise newException(TimeoutError, "peer timed out waiting for a storage rejection")
      except CatchableError:
        gotDisconnect = true
      inc readCount

    # After fix: pekRequest handler catches disk I/O errors and sends REJECT
    # instead of crashing the entire event loop.
    assert not gotPiece, "should not receive piece from closed files"
    assert gotReject, "should send REJECT when disk read fails, got: reject=" &
      $gotReject & " disconnect=" & $gotDisconnect
    # A receiver must not hang and the seeder must not keep advertising the
    # unreadable payload. The client's completion reports this I/O failure.
    await waitAllOrTimeout([clientFut], 3000)
    if not clientFut.finished:
      raise newException(TimeoutError, "seeder did not stop after the failed read")
    let failure = if clientFut.hasError: clientFut.getError() else: nil
    clientFut = nil
    doAssert failure of StorageError and
      ("Could not read verified piece " & $allowedPiece & " — ") in failure.msg and
      client.state == csStopped,
      "storage loss should stop the seeder with the specific unreadable piece"

  finally:
    if leecher != nil:
      leecher.close()
    if client != nil:
      client.stop()
    if clientFut != nil:
      await withTimeout(clientFut, 3000)
    if dirExists(tempDir):
      removeDir(tempDir)

# ============================================================
# A peer without the fast extension cannot receive REJECT. A valid
# follow-up request must still be served after an out-of-bounds request.
# ============================================================

proc issueNonBep6InvalidBoundsHang(): CpsVoidFuture {.cps.} =
  let fixture = makeSeedFixture()
  let tempDir = createTempDir("cps-bt-issue-bounds-", "")
  var client: TorrentClient = nil
  var clientFut: CpsVoidFuture = nil
  var leecher: TcpStream = nil

  try:
    client = setupSeeder(fixture, tempDir)
    clientFut = start(client)

    var spins = 0
    while spins < 200:
      if client.state == csSeeding and client.config.listenPort > 0:
        break
      await cpsSleep(50)
      inc spins
    assert client.state == csSeeding

    # Connect without BEP 6 support.
    leecher = await withTimeout(tcpConnect("127.0.0.1", client.config.listenPort.int), 3000)
    let stream = leecher.AsyncStream
    let reader = newBufferedReader(stream, 65536)

    var leecherId: array[20, byte]
    for i in 0 ..< 20:
      leecherId[i] = byte(0xB0 + i)
    # supportExtensions controls BEP 10. Clear the separate BEP 6 flag too.
    var handshake = encodeHandshake(fixture.meta.info.infoHash, leecherId,
                                    supportExtensions = false)
    const lastReservedByte = ProtocolString.len + 8
    handshake[lastReservedByte] = char(handshake[lastReservedByte].byte and not FastExtensionBit)
    assert not supportsFastExtension(decodeHandshake(handshake).reserved)
    await stream.write(handshake)

    let hsData = await withTimeout(reader.readExact(HandshakeLength), 3000)
    discard decodeHandshake(hsData)

    # Drain initial messages
    var sawBitfield = false
    var msgCount = 0
    while msgCount < 64 and not sawBitfield:
      let lenData = await withTimeout(reader.readExact(4), 3000)
      let msgLen = int(readUint32BE(lenData, 0))
      if msgLen == 0:
        inc msgCount
        continue
      let payload = await withTimeout(reader.readExact(msgLen), 3000)
      let msg = decodeMessage(payload)
      assert msg.id notin {msgHaveAll, msgHaveNone, msgAllowedFast},
        "a non-fast peer must receive a bitfield"
      if msg.id == msgBitfield:
        sawBitfield = true
      inc msgCount

    assert sawBitfield, "non-fast peer did not receive a bitfield"

    # Send INTERESTED + wait for UNCHOKE (or rely on optimistic unchoke)
    await stream.write(encodeMessage(interestedMsg()))

    var gotUnchoke = false
    msgCount = 0
    while msgCount < 128 and not gotUnchoke:
      let lenData = await withTimeout(reader.readExact(4), 3000)
      let msgLen = int(readUint32BE(lenData, 0))
      if msgLen == 0:
        inc msgCount
        continue
      let payload = await withTimeout(reader.readExact(msgLen), 3000)
      let msg = decodeMessage(payload)
      if msg.id == msgUnchoke:
        gotUnchoke = true
      inc msgCount

    assert gotUnchoke, "peer should be unchoked after expressing interest"

    # Send request with INVALID bounds (offset beyond piece length).
    # Before fix: silently dropped for non-BEP6 peers, they hang forever.
    # After fix: the peer should NOT hang — either close connection or
    #            we simply proceed (non-BEP6 spec says ignore is acceptable,
    #            but we should at least not crash).
    await stream.write(encodeMessage(requestMsg(0, uint32(fixture.meta.info.pieceLength + 1000), 16384)))

    # Now send a VALID request to verify the connection still works.
    await stream.write(encodeMessage(requestMsg(0, 0, 16384)))

    var gotValidPiece = false
    var readCount = 0
    while readCount < 32 and not gotValidPiece:
      try:
        let lenData = await withTimeout(reader.readExact(4), 3000)
        let msgLen = int(readUint32BE(lenData, 0))
        if msgLen == 0:
          inc readCount
          continue
        let payload = await withTimeout(reader.readExact(msgLen), 3000)
        let msg = decodeMessage(payload)
        if msg.id == msgPiece and msg.blockIndex == 0 and msg.blockBegin == 0:
          gotValidPiece = true
      except CatchableError:
        break
      inc readCount

    assert gotValidPiece,
      "valid request after invalid bounds should still receive piece data"

  finally:
    if leecher != nil:
      leecher.close()
    if client != nil:
      client.stop()
    if clientFut != nil:
      await withTimeout(clientFut, 3000)
    if dirExists(tempDir):
      removeDir(tempDir)

# ============================================================
# Fully requested pieces become eligible again when their requests expire.
# ============================================================

block test_all_blocks_requested_then_reset:
  var info: TorrentInfo
  info.pieceLength = 32768  # 2 blocks per piece
  info.totalLength = 32768 * 4
  info.name = "test"
  info.files = @[FileEntry(path: "test", length: info.totalLength)]
  info.pieces = newString(20 * 4)
  let pm = newPieceManager(info)

  var bf = newBitfield(4)
  for i in 0 ..< 4:
    setPiece(bf, i)
  var avail = @[2, 2, 2, 2]

  # Mark ALL blocks of ALL pieces as requested
  for i in 0 ..< 4:
    for blk in pm.pieces[i].blocks:
      pm.markBlockRequested(i, blk.offset)

  # selectPiece should return -1 (all requested, none empty)
  let sel1 = pm.selectPiece(bf, avail)
  assert sel1 == -1, "should return -1 when all blocks are bsRequested"

  # Simulate the last requester releasing every block.
  for i in 0 ..< 4:
    for blk in pm.pieces[i].blocks:
      pm.cancelBlockRequest(i, blk.offset)

  # Now selectPiece should return a valid piece
  let sel2 = pm.selectPiece(bf, avail)
  assert sel2 >= 0, "after reset, should find a piece to request"

  echo "PASS: fully requested pieces become eligible after a reset"

# ============================================================
# A complete seeder should have no pieces to request.
# ============================================================

block test_complete_seeder_selection:
  ## No pieces should be in-flight when seeding (we have all pieces).
  var info: TorrentInfo
  info.pieceLength = 16384
  info.totalLength = 16384 * 2
  info.name = "test"
  info.files = @[FileEntry(path: "test", length: info.totalLength)]
  info.pieces = newString(20 * 2)
  let pm = newPieceManager(info)

  # Mark all verified (seeding state)
  for i in 0 ..< 2:
    pm.restoreVerifiedPiece(i)

  assert pm.isComplete, "should be complete when all verified"

  # In seeding state, selectPiece should always return -1
  var bf = newBitfield(2)
  setPiece(bf, 0)
  setPiece(bf, 1)
  var avail = @[1, 1]
  assert pm.selectPiece(bf, avail) == -1, "no pieces needed when seeding"

  echo "PASS: complete seeders request no pieces"

# ============================================================
# requestBlocks breaks when getNeededBlocks returns 0
#          for a selected piece, stalling the request pipeline
#          instead of trying the next available piece.
#
# This happens via selectHighPriorityPiece or suggested pieces
# which don't filter by hasEmptyBlocks. When all blocks of the
# selected piece are bsRequested, requestBlocks should skip it
# and try another piece, not break the entire loop.
#
# After fix: selectPiece/selectHighPriorityPiece accept an
# exclude list.  requestBlocks tracks skipped pieces and
# continues the loop.
# ============================================================

block test_skip_fully_requested_piece_selects_alternate:
  ## Verify that selectPiece with exclude skips a piece and picks
  ## an alternate with empty blocks.
  var info: TorrentInfo
  info.pieceLength = 32768  # 2 blocks per piece (16384 each)
  info.totalLength = 32768 * 4
  info.name = "test"
  info.files = @[FileEntry(path: "test", length: info.totalLength)]
  info.pieces = newString(20 * 4)
  let pm = newPieceManager(info)

  var bf = newBitfield(4)
  for i in 0 ..< 4:
    setPiece(bf, i)
  var avail = @[1, 3, 2, 2]  # piece 0 is rarest

  # All pieces empty with all blocks bsEmpty
  # Without exclude: selectPiece picks piece 0 (rarest)
  let sel1 = pm.selectPiece(bf, avail)
  assert sel1 == 0, "without exclude, should pick rarest piece (0), got: " & $sel1

  # With exclude=[0]: should pick from remaining (piece 2 or 3, tied at rarity 2)
  let sel2 = pm.selectPiece(bf, avail, exclude = toHashSet([0]))
  assert sel2 >= 1 and sel2 <= 3,
    "with exclude=[0], should pick an alternate piece, got: " & $sel2

  # Exclude all → returns -1
  let sel3 = pm.selectPiece(bf, avail, exclude = toHashSet([0, 1, 2, 3]))
  assert sel3 == -1, "excluding all pieces should return -1"

  # Simulate the scenario: mark all blocks of piece 0 as bsRequested.
  # The request index filters this even without an explicit exclusion.
  for blk in pm.pieces[0].blocks:
    pm.markBlockRequested(0, blk.offset)
  let blocks0 = pm.getNeededBlocks(0)
  assert blocks0.len == 0, "piece 0 should have no empty blocks"

  # selectPiece already skips piece 0 without exclude
  let sel4 = pm.selectPiece(bf, avail)
  assert sel4 != 0, "selectPiece should skip piece 0 (no empty blocks)"
  assert sel4 >= 1, "should pick an available piece"

  echo "PASS: exclude list skips pieces and selects alternates"

# ============================================================
# Run E2E tests
# ============================================================

# Pre-warm event loop (initializes runtime for subsequent runCps calls)
proc warmup(): CpsVoidFuture {.cps.} =
  await cpsSleep(1)
runCps(warmup())

block test_storage_error_sends_reject:
  let storageFut = withTimeout(issueStorageErrorDropsRequest(), 20_000)
  runCps(storageFut)
  assert not storageFut.hasError, "storage error test failed: " &
    (if storageFut.hasError: storageFut.getError.msg else: "")
  echo "PASS: storage error sends REJECT instead of crashing"

block test_non_bep6_invalid_bounds:
  let boundsFut = withTimeout(issueNonBep6InvalidBoundsHang(), 20_000)
  runCps(boundsFut)
  assert not boundsFut.hasError, "non-BEP6 bounds test failed: " &
    (if boundsFut.hasError: boundsFut.getError.msg else: "")
  echo "PASS: non-BEP6 peer invalid bounds doesn't hang"

echo ""
echo "All swarm issue reproduction tests passed!"
