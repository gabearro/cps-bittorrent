## Piece manager for BitTorrent downloads.
##
## Manages piece state, block requests, verification, and rarest-first selection.

import std/[atomics, sets, tables, times, heapqueue]
import metainfo
import peer_protocol

import utils

const
  BlockSize* = 16384  ## Standard block size (16 KiB)
  MaxBlockSize* = 32768  ## Maximum allowed block size
  MaxPieceRegions* = 768  ## Upper bound on ordered regions in a piece snapshot
  DefaultPartialBytes* = 32 * 1024 * 1024  ## Client working set for pieces with requests in flight
  MaxIdlePartials = 512
  DenseThreshold = 4 * BlockSize

proc blockIndex*(offset: int): int {.inline.} =
  ## Compute block index from byte offset. O(1) since blocks are fixed-size.
  offset div BlockSize

type
  PieceState* = enum
    psEmpty       ## No blocks downloaded
    psPartial     ## Some blocks downloaded
    psComplete    ## All blocks downloaded, not verified
    psOptimistic  ## Peer agreement observed. Awaiting hash and storage, never available.
    psVerified    ## SHA1 verified
    psFailed      ## SHA1 mismatch

  BlockState* = enum
    bsEmpty
    bsRequested
    bsReceived

  BlockInfo* = object
    offset*: int
    length*: int
    state*: BlockState
    webReserved: bool  ## A live HTTP range can share this slot with peer requests.

  BlockAgreement* = object
    crc*: uint32           ## Diagnostic only. Agreement requires an exact byte comparison.
    agreeCount*: int       ## Number of additional peers whose data matched
    voters: seq[array[20, byte]]  ## Original and distinct matching handshake IDs

  PieceConsensus* = object
    blockAgreements*: seq[BlockAgreement]  ## One per block in the piece
    agreedBlockCount*: int                 ## Blocks with agreeCount >= 1
    sampledBlockCount*: int                ## Blocks reserved for an existing race

  PieceData* = object
    ## Mutable .blocks creates a stable sequence on first access. For
    ## manual construction supply totalLength and assign .blocks afterwards.
    ## Use blockCount, blockAt and blockEntries for allocation-free inspection.
    index*: int
    state*: PieceState
    optimisticVerified*: bool  ## Current verified copy came from a successful background commit
    sampleMask*: uint8         ## Initial blocks deliberately raced (up to eight)
    sampleMatched*: bool       ## At least one proactive race produced a matching vote
    emptyBlocks: int32         ## Requests in flight are not free slots
    keepBlocks: bool           ## A caller may still be iterating the mutable sequence
    requested: int32           ## Unique requested blocks, including HTTP reservations
    blockStorage: seq[BlockInfo]  ## Expanded only for active pieces or mutable inspection
    data*: string          ## Contiguous buffer once assembled. Sparse partials have no dense buffer.
    totalLength*: int
    receivedBytes*: int
    lastBlockTime*: float  ## Last time a new block was received for this piece
    consensus*: PieceConsensus  ## Per-block agreement from racing peers

  BlockKey* = tuple[pieceIdx: int, offset: int]

  BlockRaceInfo* = object
    requesters*: seq[string]   ## Peer keys that have requested this block
    firstRequestTime*: float   ## First request, measured on the lead requester's clock

  BlockRaceTracker* = object
    raced*: Table[BlockKey, BlockRaceInfo]
    maxRacers*: int            ## Max concurrent requesters per block
    extraOwners*: int          ## Live peer reservations beyond one per block

  PieceRegion* = object
    ## Counts for one contiguous interval of piece indices.
    total*: int
    verified*: int             ## Includes optimisticVerified
    optimisticVerified*: int   ## Verified by the background commit path
    pending*: int              ## Awaiting background verification or storage
    partial*: int              ## Includes assembled pieces awaiting ordinary commit
    failed*: int

  BitfieldStatus = enum
    bfCold, bfPublishing, bfReady

  PieceCandidates* = object
    ## Unreserved, rarity-ordered choices for a single peer and piece manager.
    revision: uint64
    indices: seq[int]

  PieceManager* = ref object
    info*: TorrentInfo
    pieces*: seq[PieceData]    ## Inspect directly, mutate via the manager to update indexes
    completedCount*: int       ## Assembled pieces (including pending hashes), for picking only
    verifiedCount*: int        ## Pieces in psVerified
    optimisticCount*: int      ## Pieces in psOptimistic
    optimisticAccepted*: int   ## Lifetime pieces scheduled for background verification
    optimisticVerified*: int   ## Lifetime candidates verified and successfully stored
    sampledVerified*: int      ## Optimistic commits with a proactive matching vote
    optimisticFailed*: int     ## Lifetime failed hashes or writes, excluding cancellations
    totalPieces*: int
    downloaded*: int64         ## Buffered and stored unique bytes, including partial pieces
    uploaded*: int64
    alignedVerified, alignedPending: int64  ## BEP 47 and BEP 52 may have multiple short tails
    raceTracker*: BlockRaceTracker
    trackAgreement*: bool      ## Track samples from competing block requests
    spareBlocks: seq[BlockInfo] ## One all-empty sequence for repeated cancellations
    requestable: seq[byte]     ## Wire bit order, intersect directly with each peer
    requestableCount: int      ## Number of pieces with an unclaimed block
    unassembled: seq[byte]     ## Also includes pieces with all missing blocks in flight
    partial: seq[byte]         ## Only these require looking up buffered byte counts
    candidateRevision: uint64  ## New candidates or changed availability invalidate rankings
    sparse: Table[int, seq[string]]  ## Out-of-order blocks for large, lightly filled pieces
    active: seq[byte]          ## Pieces already reserved, plus single-block pieces
    activeCount, activeLimit: int
    idle: Table[int, int]      ## Unowned partials and their storage charges
    idleBytes, idleLimit, buffered: int
    revision: uint64
    regions: seq[PieceRegion]  ## Allocated only for clients requesting snapshots
    changePages: seq[uint64]   ## Last transition per page, allocated on first range query
    verifiedVersion: uint64
    verifiedBits: seq[byte]    ## Lazy wire-order index of psVerified membership
    bitfieldStatus: Atomic[BitfieldStatus]

const CompletedStates* = {psComplete, psOptimistic, psVerified}

template validPieceIdx(pm: PieceManager, idx: int): bool =
  idx >= 0 and idx < pm.totalPieces

proc blockCount*(piece: PieceData): int {.inline.} =
  ## Number of real blocks, including the possibly short tail.
  if piece.totalLength <= 0: 0 else: (piece.totalLength - 1) div BlockSize + 1

proc unrequestedBlockCount*(piece: PieceData): int {.inline.} =
  ## Number of missing blocks without an active reservation. O(1), even
  ## before the lazy per-block storage has been allocated.
  piece.emptyBlocks.int

proc implicitBlock(piece: PieceData, index: int): BlockInfo {.inline.} =
  result.offset = index * BlockSize
  result.length = min(BlockSize, piece.totalLength - result.offset)
  result.state = if piece.state == psVerified: bsReceived else: bsEmpty

proc blockAt*(piece: PieceData, index: int): BlockInfo {.inline.} =
  ## Inspect an individual block without creating storage for the whole piece.
  if piece.blockStorage.len != 0: return piece.blockStorage[index]
  if index < 0 or index >= piece.blockCount:
    raise newException(IndexDefect, "block index out of bounds")
  piece.implicitBlock(index)

iterator blockEntries*(piece: PieceData): BlockInfo =
  ## Inspect by the fixed piece geometry. The loop body may cancel the
  ## final request and retire the sequence before the iteration finishes.
  for i in 0 ..< piece.blockCount:
    yield piece.blockAt(i)

proc expandBlocks(piece: PieceData): seq[BlockInfo] =
  result = newSeq[BlockInfo](piece.blockCount)
  for i in 0 ..< result.len: result[i] = piece.implicitBlock(i)

proc activeBlocks(piece: var PieceData): var seq[BlockInfo] {.inline.} =
  if piece.blockStorage.len == 0: piece.blockStorage = piece.expandBlocks()
  piece.blockStorage

proc blocks*(piece: var PieceData): var seq[BlockInfo] {.inline.} =
  ## Maintain the public sequence's length and storage across cancellation,
  ## verification and reset, including calls from inside an iterator.
  piece.keepBlocks = true
  piece.activeBlocks()

proc blocks*(piece: ptr PieceData): var seq[BlockInfo] {.inline.} =
  ## Provide the same mutable view through a borrowed piece pointer.
  piece[].blocks

proc blocks*(piece: PieceData): seq[BlockInfo] =
  ## Snapshot the blocks of an immutable piece.
  if piece.blockStorage.len == 0: piece.expandBlocks() else: piece.blockStorage

proc `blocks=`*(piece: var PieceData, values: sink seq[BlockInfo]) =
  ## Assign a sequence to a manually built piece.
  piece.keepBlocks = true
  piece.blockStorage = move(values)

proc newPieceManager*(info: TorrentInfo, maxRacers: int = 3,
                      trackAgreement: bool = false,
                      partialBytes: int = DefaultPartialBytes): PieceManager =
  ## Create a piece manager. Size the client's active multi-block working
  ## set by nominal piece length. Keep a separate half-size cache of idle
  ## partials. Each pool can always accommodate at least one piece.
  ## Non-positive partialBytes selects the 32 MiB default.
  let numPieces = info.pieceCount
  let budget = if partialBytes > 0: partialBytes else: DefaultPartialBytes
  result = PieceManager(
    info: info,
    pieces: newSeq[PieceData](numPieces),
    requestable: newBitfield(numPieces),
    unassembled: newBitfield(numPieces),
    partial: newBitfield(numPieces),
    active: newBitfield(numPieces),
    activeLimit: max(1, min(numPieces, budget div max(1, info.pieceLength))),
    idleLimit: budget div 2,
    totalPieces: numPieces,
    raceTracker: BlockRaceTracker(
      raced: initTable[BlockKey, BlockRaceInfo](),
      maxRacers: maxRacers
    ),
    trackAgreement: trackAgreement
  )

  for i in 0 ..< numPieces:
    let pieceLen = info.pieceSize(i)
    let count = if pieceLen <= 0: 0 else: (pieceLen - 1) div BlockSize + 1
    if count > 0:
      result.requestable.setPiece(i)
      inc result.requestableCount
    if count == 1: result.active.setPiece(i)
    result.unassembled.setPiece(i)
    result.pieces[i] = PieceData(
      index: i,
      state: psEmpty,
      emptyBlocks: int32(count),
      totalLength: pieceLen,
      receivedBytes: 0
    )

proc partialBufferBytes*(pm: PieceManager): int {.inline.} =
  ## Bytes of retained payload storage across all incomplete pieces.
  ## Excludes block metadata and assembled pieces handed to verification.
  pm.buffered

proc atPartialLimit*(pm: PieceManager, urgent = false): bool {.inline.} =
  ## True when new multi-block work should wait for an active piece to drain.
  ## One extra slot can serve a seek without cancelling unrelated progress.
  pm.activeCount >= pm.activeLimit + ord(urgent)

proc canOverlapPiece*(pm: PieceManager): bool {.inline.} =
  ## Allow a second source to share the seek slot when one large piece
  ## would otherwise monopolize the working set.
  pm.activeLimit == 1 and pm.activeCount == 1

proc canStartPiece*(pm: PieceManager, pi: int, urgent = false): bool {.inline.} =
  ## True if the client may issue a request without opening another
  ## working set slot beyond its limit. Races share their original slot.
  pm.validPieceIdx(pi) and (not pm.atPartialLimit(urgent) or hasPiece(pm.active, pi))

proc forgetIdle(pm: PieceManager, pi: int) {.inline.} =
  var charge: int
  if pm.idle.pop(pi, charge): pm.idleBytes -= charge

proc releaseSlot(pm: PieceManager, pi: int) {.inline.} =
  if pm.pieces[pi].totalLength > BlockSize:
    dec pm.activeCount
    pm.active.clearPiece(pi)

proc payloadSize(piece: PieceData): int {.inline.} =
  if piece.data.len != 0: piece.data.len else: piece.receivedBytes

proc pieceRevision*(pm: PieceManager): uint64 {.inline.} =
  ## Changes on piece state transitions, even before the first region snapshot.
  ## Compare revisions only within the same manager. Zero is a valid revision.
  pm.revision

const PiecesPerPage = 128

iterator changedPieceRanges*(pm: PieceManager, since: uint64): Slice[int] =
  ## Yield disjoint ranges covering all piece state changes since a previous
  ## pieceRevision from this manager. Pass high(uint64) for the initial copy.
  ## Call under client.mtx on a live client. The first call can report all
  ## pieces. Reading does not consume changes, so independent consumers can
  ## skip samples or request updates at different rates.
  if pm.totalPieces > 0:
    if pm.changePages.len == 0:
      pm.changePages = newSeq[uint64](1 + (pm.totalPieces - 1) div PiecesPerPage)
      # Earlier changes could be anywhere. Retain the current revision as
      # the initial value for an observer which joined before tracking began.
      for page in pm.changePages.mitems: page = pm.revision
    if since > pm.revision or since == high(uint64):
      yield 0 .. pm.totalPieces - 1
    elif since != pm.revision:
      var first = -1
      for i, revision in pm.changePages:
        if revision > since:
          if first < 0: first = i * PiecesPerPage
        elif first >= 0:
          yield first .. i * PiecesPerPage - 1
          first = -1
      if first >= 0: yield first .. pm.totalPieces - 1

proc verifiedRevision*(pm: PieceManager): uint64 {.inline.} =
  ## Changes only when a piece enters or leaves psVerified. Replacing a
  ## verified piece with another changes the revision even at equal counts.
  ## Zero is valid. Compare within one manager, under client.mtx on a live client.
  pm.verifiedVersion

proc regionIndex(pm: PieceManager, pi: int): int {.inline.} =
  int(pi.int64 * pm.regions.len div pm.totalPieces)

proc adjust(region: var PieceRegion, state: PieceState, optimistic: bool, delta: int) {.inline.} =
  case state
  of psEmpty: discard
  of psPartial, psComplete: region.partial += delta
  of psOptimistic: region.pending += delta
  of psVerified:
    region.verified += delta
    if optimistic: region.optimisticVerified += delta
  of psFailed: region.failed += delta

proc pieceRegions*(pm: PieceManager): seq[PieceRegion] =
  ## Return an independent snapshot in torrent order. Piece i belongs to
  ## region i * result.len div totalPieces. The first call indexes existing
  ## states once. Later calls copy at most MaxPieceRegions counters.
  ## On a live client read this and pieceRevision while holding client.mtx.
  if pm.regions.len == 0 and pm.totalPieces > 0:
    pm.regions = newSeq[PieceRegion](min(pm.totalPieces, MaxPieceRegions))
    for pi in 0 ..< pm.totalPieces:
      let r = addr pm.regions[pm.regionIndex(pi)]
      let piece = addr pm.pieces[pi]
      inc r.total
      r[].adjust(piece.state, piece.optimisticVerified, 1)
  result = pm.regions

proc invalidateCandidates*(pm: PieceManager) {.inline.} =
  ## Call when peer availability changes. New work can outrank an earlier
  ## selection. Removing work only requires checking the live bitfield.
  inc pm.candidateRevision

proc setRequestable(pm: PieceManager, pi: int, available: bool) {.inline.} =
  if hasPiece(pm.requestable, pi) == available: return
  if available:
    inc pm.requestableCount
    pm.requestable.setPiece(pi)
  else:
    dec pm.requestableCount
    pm.requestable.clearPiece(pi)

proc requestablePieceCount*(pm: PieceManager): int {.inline.} =
  ## Includes skipped pieces and work waiting for partial-buffer capacity.
  pm.requestableCount

proc transition(pm: PieceManager, pi: int, state: PieceState, optimistic = false) {.inline.} =
  # All piece-state writes, including bulk disk restoration, come through
  # this path. More blocks of an already partial piece need no update.
  let piece = addr pm.pieces[pi]
  # Resetting a fully requested piece before the first reply is an
  # empty -> empty transition. Reopen its slots even without a new revision.
  if state != psPartial and piece.requested != 0:
    pm.releaseSlot(pi)
    piece.requested = 0
  if state in {psEmpty, psFailed, psVerified}:
    if piece.state == psPartial:
      pm.buffered -= piece[].payloadSize
      pm.sparse.del(pi)
      pm.forgetIdle(pi)
    piece.sampleMask = 0
    piece.sampleMatched = false
    if piece.keepBlocks:
      let uniform = if state == psVerified: bsReceived else: bsEmpty
      for slot in piece.blockStorage.mitems:
        slot.state = uniform
        slot.webReserved = false
    else:
      reset(piece.blockStorage)
  if state == psEmpty:
    pm.invalidateCandidates()
    piece.emptyBlocks = int32(piece[].blockCount)
    pm.setRequestable(pi, piece.emptyBlocks > 0)
    pm.unassembled.setPiece(pi)
  elif state != psPartial:
    piece.emptyBlocks = 0
    pm.setRequestable(pi, false)
    pm.unassembled.clearPiece(pi)
  if piece.state == state and piece.optimisticVerified == optimistic: return
  if (piece.state == psVerified) != (state == psVerified):
    inc pm.verifiedVersion
    if pm.bitfieldStatus.load(moAcquire) == bfReady:
      if state == psVerified: pm.verifiedBits.setPiece(pi)
      else: pm.verifiedBits.clearPiece(pi)
  if state == psPartial: pm.partial.setPiece(pi)
  elif piece.state == psPartial: pm.partial.clearPiece(pi)
  if pm.info.hasShortTails:
    if piece.state == psVerified: pm.alignedVerified -= piece.totalLength
    if piece.state == psOptimistic: pm.alignedPending -= piece.totalLength
    if state == psVerified: pm.alignedVerified += piece.totalLength
    if state == psOptimistic: pm.alignedPending += piece.totalLength
  if pm.regions.len != 0:
    let r = addr pm.regions[pm.regionIndex(pi)]
    r[].adjust(piece.state, piece.optimisticVerified, -1)
    r[].adjust(state, optimistic, 1)
  piece.state = state
  piece.optimisticVerified = optimistic
  inc pm.revision
  if pm.changePages.len != 0:
    pm.changePages[pi div PiecesPerPage] = pm.revision

proc restoreVerifiedPiece*(pm: PieceManager, pi: int) =
  ## Restore one empty piece after a successful disk hash on startup or recheck.
  if not pm.validPieceIdx(pi) or pm.pieces[pi].state != psEmpty: return
  let piece = addr pm.pieces[pi]
  piece.receivedBytes = piece.totalLength
  pm.transition(pi, psVerified)
  inc pm.completedCount
  inc pm.verifiedCount
  pm.downloaded += piece.totalLength

proc isComplete*(pm: PieceManager): bool =
  ## Return whether every torrent piece is complete.
  pm.verifiedCount == pm.totalPieces

proc optimisticBytes*(pm: PieceManager): int64 =
  ## Pending payload bytes, excluding all alignment gaps.
  if pm.info.hasShortTails: return pm.alignedPending
  result = pm.optimisticCount.int64 * pm.info.pieceLength
  if pm.totalPieces > 0 and pm.pieces[^1].state == psOptimistic:
    result -= pm.info.pieceLength - pm.pieces[^1].totalLength

proc completedBytes(pm: PieceManager): int64 =
  if pm.info.hasShortTails: return pm.alignedVerified
  # Without alignment gaps only the last piece can be short.
  result = pm.verifiedCount.int64 * pm.info.pieceLength
  if pm.totalPieces > 0 and pm.pieces[^1].state == psVerified:
    result -= pm.info.pieceLength - pm.pieces[^1].totalLength

proc progress*(pm: PieceManager): float =
  ## Return completed piece bytes as a fraction of the torrent size.
  if pm.info.totalLength == 0: 1.0
  else: pm.completedBytes.float / pm.info.totalLength.float

proc bytesRemaining*(pm: PieceManager): int64 =
  ## Bytes still needed for a complete torrent, including unverified pieces.
  pm.info.totalLength - pm.completedBytes

proc initConsensus*(piece: var PieceData) =
  ## Initialize per-block agreement tracking. Called on first block receipt.
  piece.consensus = PieceConsensus(
    blockAgreements: newSeq[BlockAgreement](piece.blockCount),
    agreedBlockCount: 0
  )

proc recordBlockCrc*(piece: var PieceData, blockIdx: int, data: openArray[byte]) =
  ## Record the CRC32C of an accepted sample for diagnostics.
  if blockIdx >= 0 and blockIdx < piece.consensus.blockAgreements.len:
    piece.consensus.blockAgreements[blockIdx].crc = crc32c(data)

proc blockNeedsAgreement*(piece: PieceData, bi: int, minAgreePeers = 2): bool {.inline.} =
  ## A CRC of zero is a valid checksum. Use the actual sample state.
  bi >= 0 and bi < piece.consensus.blockAgreements.len and
    piece.consensus.blockAgreements[bi].voters.len > 0 and
    piece.consensus.blockAgreements[bi].voters.len < max(2, minAgreePeers)

proc isBlockEligibleForRacing*(pm: PieceManager, pieceIdx: int, offset: int,
                                peerKey: string): bool =
  ## True if the block can accept another racing requester from peerKey.
  let key: BlockKey = (pieceIdx, offset)
  pm.raceTracker.raced.withValue(key, info):
    if info.requesters.len >= pm.raceTracker.maxRacers:
      return false
    for r in info.requesters:
      if r == peerKey:
        return false
  return true

proc claimEmpty(pm: PieceManager, pi: int) {.inline.} =
  dec pm.pieces[pi].emptyBlocks
  if pm.pieces[pi].emptyBlocks == 0: pm.setRequestable(pi, false)

proc activateSlot(pm: PieceManager, piece: ptr PieceData, index: int): ptr BlockInfo {.inline.} =
  # A peer can reject every first request or disconnect while pipelined.
  # Recycle one array without retaining a full array for every such piece.
  if piece.blockStorage.len == 0 and pm.spareBlocks.len != 0 and
      pm.spareBlocks[^1].offset + pm.spareBlocks[^1].length == piece.totalLength:
    piece.blockStorage = move(pm.spareBlocks)
  addr piece[].activeBlocks()[index]

proc resetPiece*(pm: PieceManager, pieceIdx: int) =
  ## Release partial, complete or verified data and allow a fresh download.
  var piece = addr pm.pieces[pieceIdx]
  pm.downloaded -= int64(piece.receivedBytes)
  if piece.state == psVerified:
    pm.verifiedCount -= 1
  elif piece.state == psOptimistic:
    pm.optimisticCount -= 1
  if piece.state in CompletedStates:
    pm.completedCount -= 1
  pm.transition(pieceIdx, psEmpty)
  piece.receivedBytes = 0
  piece.data = ""
  piece.consensus = PieceConsensus()

proc cacheIdle(pm: PieceManager, pi: int) =
  # A disconnect or a short request train need not lose useful progress.
  # Include the tables behind a sparse block in the retention budget: a
  # large piece with a single short reply can have more metadata than data.
  let piece = addr pm.pieces[pi]
  var charge = piece[].payloadSize + piece.blockStorage.len * sizeof(BlockInfo) +
               piece.consensus.blockAgreements.len * sizeof(BlockAgreement)
  if piece.data.len == 0: charge += piece[].blockCount * sizeof(string)
  pm.idleBytes += charge - pm.idle.getOrDefault(pi)
  pm.idle[pi] = charge
  # Always keep the latest piece. Even an oversized piece must be able to
  # finish with reqq=1, where every block ends a request train.
  while pm.idle.len > 1 and (pm.idle.len > MaxIdlePartials or pm.idleBytes > pm.idleLimit):
    var victim = -1
    for other in pm.idle.keys:
      if other == pi: continue
      if victim < 0 or pm.pieces[other].lastBlockTime < pm.pieces[victim].lastBlockTime:
        victim = other
    if victim < 0: break
    pm.resetPiece(victim)

proc releaseRequest(pm: PieceManager, pi: int) {.inline.} =
  let piece = addr pm.pieces[pi]
  if piece.requested > 0:
    dec piece.requested
    if piece.requested == 0: pm.releaseSlot(pi)

proc receiveBlock*(pm: PieceManager, pieceIdx: int, offset: int, data: sink string,
                   sourceId = default(array[20, byte]), sample = true): bool =
  ## Store a received block. Large pieces retain sparse replies until half
  ## full. A true result guarantees one contiguous buffer for verification.
  if not pm.validPieceIdx(pieceIdx):
    return false

  var piece = addr pm.pieces[pieceIdx]
  if piece.state notin {psEmpty, psPartial}:
    return false

  # O(1) block lookup via computed index
  let bi = blockIndex(offset)
  if offset < 0 or offset >= piece.totalLength or offset mod BlockSize != 0 or
     min(BlockSize, piece.totalLength - offset) != data.len:
    return false
  let slot = pm.activateSlot(piece, bi)
  if slot.state == bsReceived: return false
  if slot.state == bsEmpty: pm.claimEmpty(pieceIdx)
  elif (pieceIdx, offset) notin pm.raceTracker.raced:
    # A sampled duplicate can still have an owner after the first response.
    pm.releaseRequest(pieceIdx)
  slot.state = bsReceived
  slot.webReserved = false
  piece.lastBlockTime = epochTime()
  if piece.state == psPartial: pm.buffered -= piece[].payloadSize
  piece.receivedBytes += data.len
  pm.downloaded += data.len
  # Production only samples blocks with another request already in flight.
  # The common single-source path needs no secondary checksum or voter list.
  if pm.trackAgreement and sample:
    if piece.consensus.blockAgreements.len == 0: piece[].initConsensus()
    piece[].recordBlockCrc(bi, data.toOpenArrayByte(0, data.len - 1))
    if sourceId != default(array[20, byte]):
      piece.consensus.blockAgreements[bi].voters.add(sourceId)
      inc piece.consensus.sampledBlockCount

  if piece.totalLength == data.len:
    piece.data = move(data)
  elif piece.totalLength > DenseThreshold and piece.receivedBytes * 2 < piece.totalLength:
    if pieceIdx notin pm.sparse: pm.sparse[pieceIdx] = newSeq[string](piece[].blockCount)
    pm.sparse[pieceIdx][bi] = move(data)
  else:
    if piece.data.len == 0:
      piece.data = newString(piece.totalLength)
      var chunks: seq[string]
      if pm.sparse.pop(pieceIdx, chunks):
        for i, chunk in chunks:
          if chunk.len > 0:
            copyMem(addr piece.data[i * BlockSize], unsafeAddr chunk[0], chunk.len)
    copyMem(addr piece.data[offset], unsafeAddr data[0], data.len)

  # Completion check: receivedBytes == totalLength iff all blocks received
  # (duplicates are rejected above, so bytes accumulate exactly once per block)
  if piece.receivedBytes == piece.totalLength:
    if pm.idle.len != 0: pm.forgetIdle(pieceIdx)
    pm.transition(pieceIdx, psComplete)
    pm.completedCount += 1
    return true
  elif piece.state != psPartial:
    pm.transition(pieceIdx, psPartial)
  pm.buffered += piece[].payloadSize
  if piece.requested == 0: pm.cacheIdle(pieceIdx)
  return false

proc receiveWholePiece*(pm: PieceManager, pi: int, data: sink string): bool =
  ## Accept a complete HTTP buffer without slicing it into individual blocks.
  ## Fall back to receiveBlock for overlapping arrivals or partial ranges.
  ## As with individual blocks, no availability is published before commit.
  if not pm.validPieceIdx(pi): return false
  let piece = addr pm.pieces[pi]
  if piece.state != psEmpty or piece.totalLength != data.len or data.len == 0: return false
  for slot in piece[].activeBlocks().mitems:
    slot.state = bsReceived
    slot.webReserved = false
  piece.lastBlockTime = epochTime()
  piece.receivedBytes = data.len
  pm.downloaded += data.len
  piece.data = move(data)
  pm.transition(pi, psComplete)
  inc pm.completedCount
  true

proc failPiece*(pm: PieceManager, pieceIdx: int) =
  ## Common failure path: reset blocks, adjust accounting, deallocate buffer.
  ## Handles counter adjustments based on the piece's current state.
  var piece = addr pm.pieces[pieceIdx]
  let oldState = piece.state
  pm.transition(pieceIdx, psFailed)
  pm.downloaded -= int64(piece.receivedBytes)
  piece.receivedBytes = 0
  if oldState in CompletedStates:
    pm.completedCount -= 1
  if oldState == psVerified:
    pm.verifiedCount -= 1
  elif oldState == psOptimistic:
    pm.optimisticCount -= 1
  piece.data = ""
  piece.consensus = PieceConsensus()

proc applyVerification*(pm: PieceManager, pieceIdx: int, hashMatch: bool) =
  ## Apply the result of a SHA1 hash check to piece state.
  ## Called after computing SHA1 (possibly on a blocking thread).
  if not pm.validPieceIdx(pieceIdx) or pm.pieces[pieceIdx].state notin {psComplete, psOptimistic}:
    return
  let optimistic = pm.pieces[pieceIdx].state == psOptimistic
  if optimistic:
    if hashMatch:
      dec pm.optimisticCount
      inc pm.optimisticVerified
      if pm.pieces[pieceIdx].sampleMatched: inc pm.sampledVerified
    else:
      inc pm.optimisticFailed
  if hashMatch:
    pm.transition(pieceIdx, psVerified, optimistic)
    pm.pieces[pieceIdx].consensus = PieceConsensus()
    pm.verifiedCount += 1
  else:
    pm.failPiece(pieceIdx)

proc verifyPiece*(pm: PieceManager, pieceIdx: int): bool =
  ## Verify all applicable hashes of a completed piece.
  if not pm.validPieceIdx(pieceIdx):
    return false

  let piece = addr pm.pieces[pieceIdx]
  if piece.state != psComplete:
    return false

  let hashMatch = pm.info.pieceCheck(pieceIdx).checkPiece(piece.data)
  pm.applyVerification(pieceIdx, hashMatch)
  result = hashMatch

proc discardUnfinished*(pm: PieceManager) =
  ## Release partial buffers and abandoned request slots after all sources
  ## have been stopped. Preserve verified state for resume and snapshots.
  reset(pm.raceTracker.raced)
  pm.raceTracker.extraOwners = 0
  for pi in 0 ..< pm.totalPieces:
    if pm.pieces[pi].state == psPartial or pm.pieces[pi].requested > 0:
      pm.resetPiece(pi)
  reset(pm.spareBlocks)
  reset(pm.idle)
  reset(pm.sparse)

proc failAndResetPiece*(pm: PieceManager, pieceIdx: int) =
  ## Fail a piece and immediately transition to psEmpty for re-download.
  ## Single-pass accounting — avoids fragile failPiece + resetPiece chains.
  if not pm.validPieceIdx(pieceIdx): return
  var piece = addr pm.pieces[pieceIdx]
  let oldState = piece.state
  pm.downloaded -= int64(piece.receivedBytes)
  if oldState == psVerified:
    pm.verifiedCount -= 1
  elif oldState == psOptimistic:
    pm.optimisticCount -= 1
  if oldState in CompletedStates:
    pm.completedCount -= 1
  pm.transition(pieceIdx, psEmpty)
  piece.receivedBytes = 0
  piece.data = ""
  piece.consensus = PieceConsensus()

proc getNeededBlocks*(pm: PieceManager, pieceIdx: int, maxBlocks: int = 5): seq[tuple[offset: int, length: int]] =
  ## Get unrequested blocks for a piece.
  if maxBlocks <= 0 or not pm.validPieceIdx(pieceIdx):
    return @[]

  let piece = addr pm.pieces[pieceIdx]
  if piece.state notin {psPartial, psEmpty} or piece.emptyBlocks == 0:
    return @[]

  result = newSeqOfCap[tuple[offset, length: int]](min(maxBlocks, piece.emptyBlocks.int))
  for blk in piece[].blockEntries:
    if blk.state == bsEmpty:
      result.add((blk.offset, blk.length))
      if result.len >= maxBlocks:
        break

proc markBlockRequested*(pm: PieceManager, pieceIdx: int, offset: int, web = false) =
  ## Mark a block as requested. The single HTTP owner is independent of
  ## the peer race list and shares the same partial-piece slot.
  if not pm.validPieceIdx(pieceIdx) or pm.pieces[pieceIdx].state notin {psEmpty, psPartial}: return
  let piece = addr pm.pieces[pieceIdx]
  if offset < 0 or offset >= piece.totalLength or offset mod BlockSize != 0: return
  let slot = pm.activateSlot(piece, blockIndex(offset))
  if slot.state == bsEmpty:
    if piece.requested == 0 and piece.totalLength > BlockSize:
      inc pm.activeCount
      pm.active.setPiece(pieceIdx)
      if piece.state == psPartial: pm.forgetIdle(pieceIdx)
    inc piece.requested
    pm.claimEmpty(pieceIdx)
    slot.state = bsRequested
  if web and slot.state == bsRequested: slot.webReserved = true

proc cancelBlockRequest*(pm: PieceManager, pieceIdx: int, offset: int, web = false) =
  ## Release the block only when neither a peer nor HTTP still owns it.
  if not pm.validPieceIdx(pieceIdx): return
  let piece = addr pm.pieces[pieceIdx]
  let bi = blockIndex(offset)
  if bi < 0 or bi >= piece.blockStorage.len or piece.blockStorage[bi].offset != offset or
     piece.blockStorage[bi].state != bsRequested: return
  if web:
    # A reset or verification failure may already have reopened this slot.
    if not piece.blockStorage[bi].webReserved: return
    piece.blockStorage[bi].webReserved = false
  let key: BlockKey = (pieceIdx, offset)
  var remaining = 0
  pm.raceTracker.raced.withValue(key, info):
    remaining = info.requesters.len
  # A later natural race must not inherit credit for a cancelled sample.
  if bi < 8 and remaining < 2:
    piece.sampleMask = piece.sampleMask and not (1'u8 shl bi)
  if remaining > 0 or piece.blockStorage[bi].webReserved: return
  piece.blockStorage[bi].state = bsEmpty
  if piece.emptyBlocks == 0: pm.invalidateCandidates()
  inc piece.emptyBlocks
  pm.releaseRequest(pieceIdx)
  if piece.state == psPartial and piece.requested == 0: pm.cacheIdle(pieceIdx)
  if not piece.keepBlocks and piece.state == psEmpty and piece.emptyBlocks.int == piece[].blockCount:
    pm.spareBlocks = move(piece.blockStorage)
  pm.setRequestable(pieceIdx, true)

proc cancelPeerRequests*(pm: PieceManager, requests: seq[tuple[pieceIdx: int, offset: int]]) =
  ## Cancel all block requests from a disconnected/choked peer.
  for req in requests:
    pm.cancelBlockRequest(req.pieceIdx, req.offset)

iterator indexedPieces(index, peer: seq[byte], filterPeer: static bool,
                       first = 0, past = high(int)): int =
  # Iterate the MSB-first intersection in increasing order for sequential
  # selection and playback. Empty bytes skip eight PieceData and block loads.
  let bytes = when filterPeer: min(index.len, peer.len) else: index.len
  let stop = max(0, min(bytes * 8, past))
  let start = max(0, first)
  for j in (start shr 3) ..< ((stop + 7) shr 3):
    var mask = index[j]
    when filterPeer: mask = mask and peer[j]
    if mask == 0: continue
    for bit in 0..7:
      if (mask and (0x80'u8 shr bit)) != 0:
        let pi = (j shl 3) or bit
        if pi >= start and pi < stop: yield pi

iterator requestablePieces*(pm: PieceManager, first = 0, past = high(int), urgent = false): int =
  ## Pieces in [first, past) with at least one free block, in index order.
  if pm.atPartialLimit(urgent):
    for pi in indexedPieces(pm.requestable, pm.active, true, first, past): yield pi
  else:
    for pi in indexedPieces(pm.requestable, @[], false, first, past): yield pi

iterator requestablePieces*(pm: PieceManager, peer: seq[byte], first = 0,
                            past = high(int), urgent = false): int =
  ## Intersect the live candidate index with a remote peer's bitfield.
  if pm.atPartialLimit(urgent):
    for pi in indexedPieces(pm.active, peer, true, first, past):
      if hasPiece(pm.requestable, pi): yield pi
  else:
    for pi in indexedPieces(pm.requestable, peer, true, first, past): yield pi

iterator partialPieces*(pm: PieceManager): int =
  ## Indices with incomplete payloads. Safe to reset a yielded piece.
  for pi in indexedPieces(pm.partial, @[], false):
    yield pi

proc firstUnassembled*(pm: PieceManager, first, past: int): int =
  ## First missing piece, including fully reserved work. -1 if assembled.
  for pi in indexedPieces(pm.unassembled, @[], false, first, past): return pi
  -1

proc firstUnassembled*(pm: PieceManager, peer: seq[byte], first, past: int): int =
  ## First missing piece the peer might still deliver, or -1.
  for pi in indexedPieces(pm.unassembled, peer, true, first, past): return pi
  -1

proc hasRequests*(piece: PieceData): bool {.inline.} =
  ## Includes both HTTP and peer reservations, without counting duplicate owners.
  piece.requested > 0

template selected(mask: seq[bool], index: int): bool =
  mask.len == 0 or (index < mask.len and mask[index])

proc findNeededPiece*(pm: PieceManager, peer: seq[byte], wanted: seq[bool],
                      first = 0): int =
  ## Find a selected, unassembled piece offered by this peer, or -1. Start
  ## at the supplied position and wrap once to include earlier HAVEs.
  let start = clamp(first, 0, pm.totalPieces)
  for i in indexedPieces(pm.unassembled, peer, true, start):
    if selected(wanted, i): return i
  if start > 0:
    for i in indexedPieces(pm.unassembled, peer, true, 0, start):
      if selected(wanted, i): return i
  -1

proc hasNeededPiece*(pm: PieceManager, peer: seq[byte], wanted: seq[bool]): bool =
  ## Remain interested while requested blocks could still enter endgame.
  pm.findNeededPiece(peer, wanted) >= 0

type PieceRank = tuple[priority, received, scarcity: int]

iterator rankedPieces(pm: PieceManager, peerBitfield: seq[byte],
                      availability: seq[int], exclude: HashSet[int],
                      wanted, highPriority, sequential: seq[bool],
                      skipFirst, skipPast: int, urgent = false): tuple[pi: int, rank: PieceRank] =
  # Specialize the common unfiltered transfer once per refill. Only load
  # PieceData for actual partial pieces, even in a large, fresh torrent.
  template scan(filtered: static bool) =
    # Jump over a playback interval instead of scanning the file that the
    # background quota explicitly excludes.
    let split = when filtered: skipFirst < skipPast else: false
    for part in 0 .. ord(split):
      let first = if part == 0: 0 else: skipPast
      let past = if split and part == 0: skipFirst else: pm.totalPieces
      for i in pm.requestablePieces(peerBitfield, first, past, urgent):
        when filtered:
          if not selected(wanted, i) or (exclude.len > 0 and i in exclude): continue
          let priority = if i < sequential.len and sequential[i]: 2
                         else: ord(i < highPriority.len and highPriority[i])
        else:
          const priority = 0
        let received = if pm.partial[i shr 3] != 0 and hasPiece(pm.partial, i):
                         pm.pieces[i].receivedBytes
                       else: 0
        let rarity = if i < availability.len: availability[i] else: 0
        yield (i, (priority, received, -rarity))
  if wanted.len == 0 and highPriority.len == 0 and sequential.len == 0 and
      skipFirst >= skipPast and exclude.len == 0:
    scan(false)
  else:
    scan(true)

proc selectPiece*(pm: PieceManager, peerBitfield: seq[byte],
                  availability: seq[int],
                  exclude: HashSet[int] = default(HashSet[int]),
                  wanted: seq[bool] = @[], highPriority: seq[bool] = @[],
                  sequential: seq[bool] = @[], skipFirst = 0, skipPast = 0,
                  maxCandidates: static int = 0, urgent = false): int =
  ## Pick a requestable piece in one pass. Sequential files take precedence,
  ## then high priority, then normal. Within a rarity tier sample uniformly
  ## without allocating a candidate list. An empty wanted mask selects all.
  ## A positive maxCandidates limits opportunistic work to a shortlist.
  ## Set urgent only when the caller can use the extra working set slot.
  result = -1
  var best: PieceRank
  var ties = 0
  when maxCandidates > 0:
    var remaining = maxCandidates
  for i, rank in pm.rankedPieces(peerBitfield, availability, exclude,
                                 wanted, highPriority, sequential, skipFirst, skipPast, urgent):
    if rank.priority == 2: return i
    if result < 0 or best < rank:
      best = rank
      ties = 1
      result = i
    elif best == rank:
      inc ties
      if btRand(ties) == 0: result = i
    when maxCandidates > 0:
      dec remaining
      if remaining == 0: break

proc selectPieces*(pm: PieceManager, peerBitfield: seq[byte],
                   availability: seq[int], limit: int,
                   wanted: seq[bool] = @[], highPriority: seq[bool] = @[],
                   sequential: seq[bool] = @[], skipFirst = 0, skipPast = 0): seq[int] =
  ## Return up to limit distinct requestable pieces in scheduling order.
  ## Scan once per pipeline refill and keep at most limit candidates. Break
  ## equal ranks randomly so peers do not all start at the same piece.
  if limit <= 0: return
  if limit == 1:
    let pi = pm.selectPiece(peerBitfield, availability, wanted = wanted,
                            highPriority = highPriority, sequential = sequential,
                            skipFirst = skipFirst, skipPast = skipPast)
    if pi >= 0: result.add(pi)
    return
  type Candidate = tuple[rank: PieceRank, tie: uint32, pi: int]
  var best: HeapQueue[Candidate]
  # Most candidates in a large swarm fail the same cutoff. Read the
  # weakest retained candidate only when a mutation can change it.
  var weakest: Candidate
  var room = limit
  let exclude = default(HashSet[int])
  for i, rank in pm.rankedPieces(peerBitfield, availability, exclude,
                                 wanted, highPriority, sequential, skipFirst, skipPast):
    if rank.priority == 2:
      # Sequential candidates arrive in file order and outrank the heap.
      result.add(i)
      if result.len == limit: return
      if room > 0: dec room
      else: discard best.pop()
      if room == 0: weakest = best[0]
    elif room > 0:
      best.push((rank, btRandU32(), i))
      dec room
      if room == 0: weakest = best[0]
    elif not (rank < weakest.rank):
      let item: Candidate = (rank, btRandU32(), i)
      if weakest < item:
        discard best.replace(item)
        weakest = best[0]
  let sequentialCount = result.len
  result.setLen(sequentialCount + best.len)
  while best.len > 0:
    let idx = sequentialCount + best.len - 1
    result[idx] = best.pop().pi

proc selectForRequests*(pm: PieceManager, peerBitfield: seq[byte],
                        availability: seq[int], slots: int,
                        cache: var PieceCandidates): seq[int] =
  ## Fill an unfiltered peer queue. Keep only a bounded prefix of empty
  ## pieces and recheck availability and free blocks on every use. File
  ## priorities, playback and allowed-fast selection use their own paths.
  if slots <= 0: return
  if pm.atPartialLimit or slots > 512:
    return pm.selectPieces(peerBitfield, availability, slots)

  # Partials outrank all empty pieces. A single partial often supplies
  # the entire refill. Never use cached ranks for changing byte counts.
  var lone = -1
  if pm.buffered > 0:
    var count = 0
    var best = -1
    var rank: tuple[received, scarcity: int]
    var ties = 0
    for i in indexedPieces(pm.partial, peerBitfield, true):
      if not hasPiece(pm.requestable, i): continue
      inc count
      let candidate = (pm.pieces[i].receivedBytes,
                       if i < availability.len: -availability[i] else: 0)
      if best < 0 or rank < candidate:
        rank = candidate
        best = i
        ties = 1
      elif rank == candidate:
        inc ties
        if btRand(ties) == 0: best = i
    if best >= 0:
      if pm.pieces[best].unrequestedBlockCount >= slots: return @[best]
      if count > 1:
        return pm.selectPieces(peerBitfield, availability, slots)
      # Only empty pieces compete for the rest of this refill.
      lone = best

  # While the revision is stable, any empty piece outside this prefix
  # ranks no higher than its surviving members. Keeping the tie order
  # also finishes a reservation across short refills, before the first
  # reply has made it a partial. This helps even on small torrents.
  var prefix = 32
  if cache.revision == pm.candidateRevision:
    var needed = slots
    if lone >= 0:
      result.add(lone)
      needed -= pm.pieces[lone].unrequestedBlockCount
    for i in cache.indices:
      if i != lone and hasPiece(pm.requestable, i) and hasPiece(peerBitfield, i):
        result.add(i)
        needed -= pm.pieces[i].unrequestedBlockCount
        if needed <= 0: return
    result.setLen(0)
    # Grow only after consuming a stable prefix. Churn and new peers
    # keep the smaller cold scan. A large refill can still exceed 128.
    prefix = clamp(2 * cache.indices.len, 32, 128)
  cache.indices = pm.selectPieces(peerBitfield, availability, max(prefix, slots))
  cache.revision = pm.candidateRevision
  var remaining = slots
  for i in cache.indices:
    result.add(i)
    remaining -= pm.pieces[i].unrequestedBlockCount
    if remaining <= 0: break

proc selectPieceSimple*(pm: PieceManager, peerBitfield: seq[byte]): int =
  ## Simple sequential piece selection (no rarity tracking).
  ## Prefers partially downloaded pieces.

  result = -1
  for i in pm.requestablePieces(peerBitfield):
    if pm.pieces[i].state == psPartial: return i
    if result < 0 and pm.pieces[i].state == psEmpty: result = i

proc piecesRemaining*(pm: PieceManager): int =
  ## Number of pieces still awaiting verification, including pending candidates.
  pm.totalPieces - pm.verifiedCount

proc isStuckPartial*(piece: PieceData, timeoutSec: float): bool =
  ## Returns true if a partial piece hasn't received a new block within
  ## timeoutSec. The piece must have at least one received block and at
  ## least one outstanding (requested) block.
  if piece.state != psPartial:
    return false
  if piece.lastBlockTime <= 0.0:
    return false
  if (epochTime() - piece.lastBlockTime) < timeoutSec:
    return false
  # Must have at least one bsRequested block to steal
  for blk in piece.blockStorage:
    if blk.state == bsRequested:
      return true
  return false

proc inEndgame*(pm: PieceManager, wanted: seq[bool] = @[]): bool =
  ## Every missing selected block has an owner. A swarm can exhaust
  ## unique work with many small pieces still in flight.
  if pm.requestableCount == 0: return true
  if wanted.len == 0: return false
  for i in indexedPieces(pm.requestable, @[], false):
    if selected(wanted, i): return false
  true

iterator endgameBlocks*(pm: PieceManager, peerBitfield: seq[byte],
                        wanted: seq[bool], peerKey: string, choked: bool,
                        allowedFast: seq[uint32], preferFirst, preferPast: int):
                        tuple[pieceIdx: int, offset: int, length: int] =
  ## Stream eligible blocks in playback order. Callers can reject a slow
  ## backup or an already satisfied vote without consuming a queue slot.
  # Every block already has an owner. Give the first duplicate slots to
  # the nearest playback deadlines without dropping any ordinary requests.
  for pass in countdown(ord(preferPast > preferFirst), 0):
    for i in indexedPieces(pm.unassembled, peerBitfield, true):
      if (i >= preferFirst and i < preferPast) != (pass == 1) or
         pm.pieces[i].state in CompletedStates or not selected(wanted, i) or
         (choked and uint32(i) notin allowedFast):
        continue
      for blk in pm.pieces[i].blockStorage:
        if blk.state == bsRequested and pm.isBlockEligibleForRacing(i, blk.offset, peerKey):
          yield (i, blk.offset, blk.length)

proc getEndgameBlocks*(pm: PieceManager, peerBitfield: seq[byte],
                       maxBlocks: int = 5, wanted: seq[bool] = @[],
                       peerKey = "", choked = false, allowedFast: seq[uint32] = @[],
                       preferFirst = 0, preferPast = 0):
                       seq[tuple[pieceIdx: int, offset: int, length: int]] =
  ## Collect at most maxBlocks eligible endgame requests.
  if maxBlocks <= 0: return
  for item in pm.endgameBlocks(peerBitfield, wanted, peerKey, choked, allowedFast,
                               preferFirst, preferPast):
    result.add(item)
    if result.len == maxBlocks: break

proc getPieceData*(pm: PieceManager, pieceIdx: int): string =
  ## Get the data for a verified piece and release the buffer.
  ## After this call, the piece buffer is deallocated (uploads read from disk).
  if pieceIdx >= 0 and pieceIdx < pm.totalPieces and
     pm.pieces[pieceIdx].state == psVerified:
    result = move(pm.pieces[pieceIdx].data)
    pm.pieces[pieceIdx].data = ""
  else:
    return ""

proc copyBitfield(bits: seq[byte]): seq[byte] =
  # Never lend the mutable index to a peer queue or checkpoint worker.
  if bits.len == 0: return @[]
  when declared(newSeqUninit):
    result = newSeqUninit[byte](bits.len)
  else:
    result = newSeq[byte](bits.len)
  copyMem(addr result[0], unsafeAddr bits[0], bits.len)

proc generateBitfield*(pm: PieceManager): seq[byte] =
  ## Return an owned wire-order snapshot, with zero padding in the last byte.
  ## The first call indexes existing piece states. Later calls only copy
  ## ceil(totalPieces / 8) bytes. Change states through the manager and
  ## hold client.mtx when taking a snapshot of a live client.
  if pm.bitfieldStatus.load(moAcquire) == bfReady:
    return copyBitfield(pm.verifiedBits)
  result = newBitfield(pm.totalPieces)
  for i in 0 ..< pm.totalPieces:
    if pm.pieces[i].state == psVerified:
      setPiece(result, i)
  # Concurrent readers of a quiescent manager can take their own first
  # snapshot without waiting on the reader publishing the index.
  var expected = bfCold
  if pm.bitfieldStatus.compareExchange(expected, bfPublishing, moAcquireRelease, moAcquire):
    pm.verifiedBits = copyBitfield(result)
    pm.bitfieldStatus.store(bfReady, moRelease)

# ============================================================
# Block Racing
# ============================================================

proc registerRacer*(pm: PieceManager, pieceIdx: int, offset: int, peerKey: string,
                    requestedAt: float) =
  ## Record a request using a clock that excludes local backpressure.
  let key: BlockKey = (pieceIdx, offset)
  pm.raceTracker.raced.withValue(key, info):
    for r in info.requesters:
      if r == peerKey:
        return
    if info.requesters.len > 0: inc pm.raceTracker.extraOwners
    info.requesters.add(peerKey)
  do:
    pm.raceTracker.raced[key] = BlockRaceInfo(
      requesters: @[peerKey],
      firstRequestTime: requestedAt
    )

proc registerRacer*(pm: PieceManager, pieceIdx: int, offset: int, peerKey: string) =
  ## Record that peerKey has requested this block. Creates a race entry if needed.
  pm.registerRacer(pieceIdx, offset, peerKey, epochTime())

proc clearRaceEntry*(pm: PieceManager, pieceIdx: int, offset: int) =
  ## Release the last owner of a racing block, including pending samples.
  let key: BlockKey = (pieceIdx, offset)
  var released: BlockRaceInfo
  if not pm.raceTracker.raced.pop(key, released): return
  pm.raceTracker.extraOwners -= max(0, released.requesters.len - 1)
  if pm.validPieceIdx(pieceIdx) and pm.pieces[pieceIdx].state == psPartial:
    let piece = addr pm.pieces[pieceIdx]
    let bi = blockIndex(offset)
    if bi >= 0 and bi < piece.blockStorage.len and piece.blockStorage[bi].state == bsReceived:
      pm.releaseRequest(pieceIdx)
      if piece.requested == 0: pm.cacheIdle(pieceIdx)

proc withdrawRacer*(pm: PieceManager, pieceIdx: int, offset: int, peerKey: string): string =
  ## Remove a requester, returning its successor only if the lead changed.
  let key: BlockKey = (pieceIdx, offset)
  var shouldDelete = false
  pm.raceTracker.raced.withValue(key, info):
    var i = 0
    while i < info.requesters.len:
      if info.requesters[i] == peerKey:
        if info.requesters.len > 1: dec pm.raceTracker.extraOwners
        info.requesters.del(i)
        if i == 0 and info.requesters.len > 0: result = info.requesters[0]
        break
      i += 1
    shouldDelete = info.requesters.len == 0
  if shouldDelete:
    pm.clearRaceEntry(pieceIdx, offset)

proc unregisterRacer*(pm: PieceManager, pieceIdx: int, offset: int, peerKey: string) =
  ## Remove peerKey from the racers of this block.
  discard pm.withdrawRacer(pieceIdx, offset, peerKey)

proc getRacingPeers*(pm: PieceManager, pieceIdx: int, offset: int): seq[string] =
  ## Get all peer keys that have requested this block.
  let key: BlockKey = (pieceIdx, offset)
  pm.raceTracker.raced.withValue(key, info):
    return info.requesters
  return @[]

proc blockLength*(pm: PieceManager, pieceIdx: int, offset: int): int =
  ## Look up block length from piece index and offset. O(1) via index.
  if not pm.validPieceIdx(pieceIdx): return 0
  let length = pm.pieces[pieceIdx].totalLength
  if offset < 0 or offset >= length or offset mod BlockSize != 0: return 0
  min(BlockSize, length - offset)

proc getRaceableBlocks*(pm: PieceManager, pieceIdx: int, peerKey: string,
                        peerBitfield: seq[byte],
                        maxBlocks: int = 5,
                        includeVerifiable: bool = false): seq[tuple[pieceIdx: int, offset: int, length: int]] =
  ## Get blocks from a piece eligible for racing. Returns bsRequested blocks,
  ## and optionally bsReceived blocks needing agreement (when includeVerifiable).
  if maxBlocks <= 0 or not pm.validPieceIdx(pieceIdx):
    return @[]
  if not hasPiece(peerBitfield, pieceIdx):
    return @[]
  let piece = addr pm.pieces[pieceIdx]
  if piece.state in CompletedStates:
    return @[]
  for blk in piece.blockStorage:
    let eligible = (blk.state == bsRequested) or
                   (includeVerifiable and blk.state == bsReceived and
                     piece[].blockNeedsAgreement(blockIndex(blk.offset)))
    if eligible and pm.isBlockEligibleForRacing(pieceIdx, blk.offset, peerKey):
      result.add((pieceIdx, blk.offset, blk.length))
      if result.len >= maxBlocks:
        return

proc getCrossRaceBlocks*(pm: PieceManager, peerKey: string,
                         peerBitfield: seq[byte],
                         maxBlocks: int = 16,
                         excludePieces: seq[int] = @[], wanted: seq[bool] = @[]): seq[tuple[pieceIdx: int, offset: int, length: int]] =
  ## Get blocks from partial pieces for cross-piece agreement building.
  ## Two passes: near-complete pieces (>50% received) first, then any partial.
  for pass in 0 .. 1:
    for pi in 0 ..< pm.totalPieces:
      if result.len >= maxBlocks:
        return
      let piece = addr pm.pieces[pi]
      if piece.state != psPartial or not hasPiece(peerBitfield, pi):
        continue
      if not selected(wanted, pi) or pi in excludePieces:
        continue
      if (pass == 0) != (piece.receivedBytes * 2 >= piece.totalLength):
        continue
      for bi, blk in piece.blockStorage:
        if result.len >= maxBlocks:
          break
        let eligible = (blk.state == bsRequested) or
                       (blk.state == bsReceived and piece[].blockNeedsAgreement(bi))
        if eligible and pm.isBlockEligibleForRacing(pi, blk.offset, peerKey):
          result.add((pi, blk.offset, blk.length))

proc clearPieceRaceEntries*(pm: PieceManager, pieceIdx: int) =
  ## Remove all race tracking entries for a piece (after verification).
  if not pm.validPieceIdx(pieceIdx) or pm.raceTracker.raced.len == 0:
    return
  for blk in pm.pieces[pieceIdx].blockEntries:
    pm.clearRaceEntry(pieceIdx, blk.offset)

# ============================================================
# Optimistic Piece Verification
# ============================================================

proc checkBlockAgreement*(pm: PieceManager, pieceIdx: int, offset: int,
                          data: openArray[byte], sourceId = default(array[20, byte])): bool =
  ## Count an exact match from a distinct, identified peer at most once.
  if not pm.validPieceIdx(pieceIdx) or sourceId == default(array[20, byte]):
    return false
  let piece = addr pm.pieces[pieceIdx]
  let bi = blockIndex(offset)
  if piece.state notin {psPartial, psComplete} or bi < 0 or
     bi >= piece.consensus.blockAgreements.len or piece.blockStorage[bi].state != bsReceived or
     piece.blockStorage[bi].offset != offset or data.len != piece.blockStorage[bi].length:
    return false
  let sample = addr piece.consensus.blockAgreements[bi]
  if sample.voters.len == 0 or sample.voters.len >= pm.raceTracker.maxRacers or
     sourceId in sample.voters:
    return false
  if piece.data.len == piece.totalLength:
    if not equalMem(addr piece.data[offset], unsafeAddr data[0], data.len): return false
  else:
    pm.sparse.withValue(pieceIdx, chunks):
      if chunks[][bi].len != data.len or
         not equalMem(addr chunks[][bi][0], unsafeAddr data[0], data.len): return false
    do:
      return false
  sample.voters.add(sourceId)
  inc sample.agreeCount
  if sample.agreeCount == 1: inc piece.consensus.agreedBlockCount
  true

proc meetsOptimisticThreshold*(pm: PieceManager, pieceIdx: int,
                               minAgreePeers: int = 2,
                               minAgreeBlocks: int = 3): bool =
  ## Check if a completed piece has enough peer consensus for optimistic verification.
  ## `minAgreePeers` is the total peers that must agree (including the original).
  ## `minAgreeBlocks` is the absolute number of blocks that must have agreement.
  if not pm.validPieceIdx(pieceIdx):
    return false
  let piece = addr pm.pieces[pieceIdx]
  if piece.state != psComplete:
    return false
  if minAgreePeers < 2 or minAgreeBlocks < 1 or
     piece.consensus.agreedBlockCount < minAgreeBlocks:
    return false
  if minAgreePeers == 2: return true
  var qualifiedBlocks = 0
  for ba in piece.consensus.blockAgreements:
    # agreeCount is additional peers beyond the first, so threshold is minAgreePeers - 1
    if ba.agreeCount >= minAgreePeers - 1:
      qualifiedBlocks += 1
  return qualifiedBlocks >= minAgreeBlocks

proc markOptimistic*(pm: PieceManager, pieceIdx: int) =
  ## Transition a piece from psComplete to psOptimistic.
  if not pm.validPieceIdx(pieceIdx): return
  var piece = addr pm.pieces[pieceIdx]
  if piece.state != psComplete:
    return
  pm.transition(pieceIdx, psOptimistic)
  piece.consensus = PieceConsensus()
  pm.optimisticCount += 1
  pm.optimisticAccepted += 1

proc applyOptimisticVerification*(pm: PieceManager, pieceIdx: int, hashMatch: bool) =
  ## Finalize an optimistic piece after background SHA1 confirmation.
  ## On success: psOptimistic -> psVerified. On failure: full rollback via failPiece.
  if not pm.validPieceIdx(pieceIdx): return
  if pm.pieces[pieceIdx].state != psOptimistic:
    return
  pm.applyVerification(pieceIdx, hashMatch)
