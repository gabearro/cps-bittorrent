## Differential request index checks. No sockets or disk access.
import std/[random, strutils]
import cps/bittorrent/[metainfo, pieces, peer_protocol]

proc manager(count: int): PieceManager =
  let length = BlockSize * 2 + 7
  newPieceManager(TorrentInfo(pieceLength: length, pieces: newString(count * 20),
    totalLength: count * length - 4))

block interestCursor:
  let pm = manager(17)
  let bits = @[0x04'u8, 0x02, 0x80]
  doAssert pm.findNeededPiece(bits, @[]) == 5
  doAssert pm.findNeededPiece(bits, @[], 6) == 14
  doAssert pm.findNeededPiece(bits, @[], 15) == 16
  doAssert pm.findNeededPiece(bits, @[], 17) == 5
  var selected = newSeq[bool](17)
  selected[5] = true
  doAssert pm.findNeededPiece(bits, selected, 15) == 5
  doAssert pm.findNeededPiece(@[], selected, 16) == -1
  selected[5] = false
  doAssert pm.findNeededPiece(bits, selected, 16) == -1

block raceOwners:
  let pm = manager(1)
  let peer = @[0x80'u8]
  for b in pm.pieces[0].blocks:
    pm.markBlockRequested(0, b.offset)
    pm.registerRacer(0, b.offset, "a")
  pm.markBlockRequested(0, 0)
  pm.registerRacer(0, 0, "b")
  pm.pieces[0].sampleMask = 1
  pm.unregisterRacer(0, 0, "a")
  pm.cancelBlockRequest(0, 0)
  doAssert pm.pieces[0].sampleMask == 0
  doAssert pm.selectPieceSimple(peer) < 0 and pm.inEndgame()
  doAssert pm.hasNeededPiece(peer, @[])
  pm.unregisterRacer(0, 0, "b")
  pm.cancelBlockRequest(0, 0)
  pm.cancelBlockRequest(0, 0)
  doAssert pm.selectPieceSimple(peer) == 0 and not pm.inEndgame()
  pm.markBlockRequested(0, 0)
  doAssert pm.selectPieceSimple(peer) < 0
  pm.clearPieceRaceEntries(0)
  pm.resetPiece(0)  # No data yet, state remains psEmpty
  doAssert pm.selectPieceSimple(peer) == 0
  for b in pm.pieces[0].blocks:
    discard pm.receiveBlock(0, b.offset, repeat('x', b.length))
  pm.markOptimistic(0)
  doAssert not pm.hasNeededPiece(peer, @[]) and pm.selectPieceSimple(peer) < 0
  pm.applyVerification(0, false)
  doAssert pm.selectPieceSimple(peer) < 0
  pm.resetPiece(0)
  doAssert pm.selectPieceSimple(peer) == 0
  pm.restoreVerifiedPiece(0)
  doAssert not pm.hasNeededPiece(peer, @[]) and pm.selectPieceSimple(peer) < 0
  echo "PASS: index tracks last race owner, empty resets, optimistic failure and restore"

block differential:
  const count = 113
  var rng = initRand(153)
  let pm = manager(count)
  var bf = newBitfield(count)
  var available = newSeq[int](count)
  var wanted, highPriority, sequential = newSeq[bool](count)
  for i in 0 ..< count:
    bf.setPiece(i)
    available[i] = 1 + (i * 43 mod count)
    wanted[i] = i mod 4 != 0
    highPriority[i] = i mod 5 == 0
    sequential[i] = i mod 19 == 0
  for turn in 0 ..< 1_500:
    let pi = rng.rand(count - 1)
    let b = pm.pieces[pi].blocks[rng.rand(2)]
    case rng.rand(10)
    of 0, 1: pm.markBlockRequested(pi, b.offset)
    of 2: pm.cancelBlockRequest(pi, b.offset)
    of 3: pm.resetPiece(pi)
    of 4: pm.failAndResetPiece(pi)
    of 5: pm.restoreVerifiedPiece(pi)
    of 6: bf.clearPiece(pi)
    of 7: bf.setPiece(pi)
    else: discard pm.receiveBlock(pi, b.offset, repeat('a', b.length))
    if pm.pieces[pi].state == psComplete:
      pm.markOptimistic(pi)
      pm.applyVerification(pi, turn mod 2 == 0)

    var expected, actual, availableRange, actualRange: seq[int]
    let start = rng.rand(count)
    let past = rng.rand(start .. count)
    var best: tuple[priority, progress, scarcity: int]
    var choice = -1
    for i, piece in pm.pieces:
      if piece.state notin {psPartial, psEmpty}: continue
      var free = false
      for blk in piece.blocks:
        if blk.state == bsEmpty: free = true
      if not free: continue
      expected.add(i)
      if not bf.hasPiece(i): continue
      if i >= start and i < past:
        availableRange.add(i)
      elif wanted[i]:
        let rank = if sequential[i]: (2, 0, -i)
                   else: (ord(highPriority[i]), piece.receivedBytes, -available[i])
        if choice == -1 or best < rank:
          best = rank
          choice = i
    for i in pm.requestablePieces(): actual.add(i)
    for i in pm.requestablePieces(bf, start, past): actualRange.add(i)
    doAssert actual == expected and availableRange == actualRange
    doAssert pm.requestablePieceCount == expected.len
    doAssert pm.inEndgame == (expected.len == 0)
    var pendingSelection = false
    for i in expected:
      if wanted[i]: pendingSelection = true
    doAssert pm.inEndgame(wanted) == not pendingSelection
    doAssert pm.selectPiece(bf, available, wanted = wanted, highPriority = highPriority,
      sequential = sequential, skipFirst = start, skipPast = past) == choice
    let batch = pm.selectPieces(bf, available, 5, wanted, highPriority, sequential, start, past)
    if choice == -1: doAssert batch.len == 0
    else: doAssert batch[0] == choice
  echo "PASS: indexed selection matches a full scan across 1500 deterministic mutations"
