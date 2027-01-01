## Private disk queue. Included by client.nim. All scheduling and statistics
## live on the torrent executor. Only immutable piece inputs, the stop signal
## and the exclusively held storage handles cross into the blocking pool,
## along with nonblocking access to shared MT scan and hash permits.

const
  DefaultDiskQueueBytes = 32 * 1024 * 1024
  MaxDiskPieces = 32
  MaxWriteBatch = 8
  MaxBatchBytes = 4 * 1024 * 1024
  # Keep the original pressure threshold. A granted peer can send its
  # advertised request window in one burst. Waiting entries are offsets
  # and lengths only, with one active read and a separate payload budget.
  DiskReadPressure = 128
  MaxDiskReads = MaxUploadSlots * MaxQueuedUploads
  DiskReadBurst = 4            # Keep short contiguous runs together on a shared drive.
  MaxReadyReads = 16           # One turn, even for one-byte requests.
  MaxPlaybackReads = 32
  ReadAheadBytes = 128 * 1024
  SharedWindowBytes = 2 * ReadAheadBytes
  MaxRecentPieces = 128

include "./disk_resources.nim.inc"

type
  DiskStats* = object
    ## Pending piece buffers include active hashes and unacknowledged writes.
    queueDepth*, queueBytes*, queueLimit*: int
    readQueueDepth*, hashing*: int
    waitMs*: float                  ## Smoothed delay from submission to hash start.
    hashBytesPerSec*, writeBytesPerSec*, readBytesPerSec*: float
    cacheHits*, cacheMisses*, writeBatches*: int64

  PieceVerification* = object
    ## Recent hash and storage result. A failed or interrupted commit is
    ## never counted as a verified piece by the torrent.
    pieceIndex*: int
    verifiedAt*: float              ## Unix seconds at completion.
    hashMs*, writeMs*, waitMs*: float
    contributors*: seq[string]      ## At most four recent sources.
    valid*, optimistic*: bool

  DiskInput = ref object
    index: int
    expected: PieceCheck
    data: string

  HashOutcome = tuple[matched: bool, waitMs, hashMs: float]
  BatchOutcome = object
    wrote: int
    elapsed: array[MaxWriteBatch, float]
    failure: string

  DiskStage = enum dsQueued, dsHashing, dsReady, dsWriting
  DiskPiece = ref object
    payload: DiskInput
    source: string
    submitted: MonoTime
    stage: DiskStage
    hash: CpsFuture[HashOutcome]
    abandoned: bool
    summary: PieceVerification
    done: CpsVoidFuture             # Web seed waiting for its own commit.

  # A completed future retains its value. Give the sole upload consumer
  # an owned buffer it can move into the cache without copying the window.
  DiskRead = ref object
    data: string

  DiskUpload = ref object
    peer: PeerConn
    index, offset, length: int
    requestedAt: float
    cancelled: bool

  UploadTurn = DoublyLinkedNode[Deque[DiskUpload]]
  DiskUploads = object
    # Each nonempty FIFO retains its peer. Identity, rather than address,
    # keeps a reconnect independent of a read submitted by the old socket.
    peers: Table[pointer, UploadTurn]
    turns: DoublyLinkedList[Deque[DiskUpload]]
    len, burst: int

  PlaybackTicket = ref object
    start: int64
    length: int
    response: CpsFuture[string]

  DiskRate = object
    second, hashed, written, read: int64

  DiskQueue = ref object
    stats: DiskStats
    maxHashes, maxPiece: int
    ordinaryBytes: int             # Selected, complete pieces outside psOptimistic.
    abandonedCandidates: int       # Preserve the optimistic cap during invalidation.
    jobs: seq[DiskPiece]           # Bounded by both count and payload bytes.
    batch: seq[DiskPiece]
    writing: CpsFuture[BatchOutcome]
    uploads: DiskUploads
    reading: CpsFuture[DiskRead]   # The head upload owns this read.
    playback: Deque[PlaybackTicket]
    playing: CpsFuture[string]
    preferRead, preferUpload: bool
    cache: array[8, ReadWindow]
    resources: DiskResources
    owner: WindowOwner
    readAhead, coldReads: int
    lastRead: array[16, tuple[index, past: int]]
    hashGrant, writeGrant: CpsVoidFuture
    # One peer inbox and one web worker can finish pieces concurrently.
    # Tickets never retain the payload or client. Only the locked producer
    # can move a grant into the transient credit and then into a disk job.
    tickets: array[bool, PendingTicket]
    credits: array[bool, int]
    pendingPressure: array[bool, bool]
    wake, space: AsyncEvent
    worker: CpsVoidFuture
    recent: Deque[PieceVerification]
    sources: array[MaxRecentPieces, tuple[index: int, labels: seq[string]]]
    rates: array[4, DiskRate]
    started: MonoTime

iterator items(uploads: DiskUploads): DiskUpload =
  var turn = uploads.turns.head
  while turn != nil:
    for request in turn.value: yield request
    turn = turn.next

proc clear(uploads: var DiskUploads) =
  reset(uploads)

proc peekFirst(uploads: DiskUploads): DiskUpload {.inline.} =
  uploads.turns.head.value.peekFirst()

proc hasUploadRead(q: DiskQueue, peer: PeerConn): bool {.inline.} =
  # A cancelled head still owns the submitted I/O, but no longer represents
  # demand. Other cancellations are removed immediately.
  if q == nil or q.uploads.len == 0: return false
  let turn = q.uploads.peers.getOrDefault(cast[pointer](peer))
  turn != nil and (turn.value.len > 1 or not turn.value.peekFirst().cancelled)

proc canQueueDiskRead(q: DiskQueue, peer: PeerConn): bool =
  if q == nil: return true
  if q.uploads.len >= MaxDiskReads: return false
  # A choked peer may still send allowed-fast requests. Keep the extra
  # capacity for granted peers so two full windows can't choke the rest.
  if peer.amChoking and q.uploads.len >= DiskReadPressure: return false
  let turn = q.uploads.peers.getOrDefault(cast[pointer](peer))
  peer.canAcceptUploadRequest(if turn == nil: 0 else: turn.value.len)

proc addLast(uploads: var DiskUploads, request: DiskUpload) =
  let key = cast[pointer](request.peer)
  var turn = uploads.peers.getOrDefault(key)
  if turn == nil:
    turn = newDoublyLinkedNode(default(Deque[DiskUpload]))
    uploads.peers[key] = turn
    uploads.turns.add(turn)
  turn.value.addLast(request)
  inc uploads.len

proc dropTurn(uploads: var DiskUploads, turn: UploadTurn, peer: PeerConn) =
  if turn == uploads.turns.head: uploads.burst = 0
  uploads.turns.remove(turn)
  uploads.peers.del(cast[pointer](peer))

proc discardReads(q: DiskQueue, peer: PeerConn) =
  # A closed connection cannot consume a reply. Release the entire turn
  # now, retaining only an in-flight head for finishRead to retire.
  if q == nil or q.uploads.len == 0: return
  let turn = q.uploads.peers.getOrDefault(cast[pointer](peer))
  if turn == nil: return
  dec q.uploads.len, turn.value.len
  if q.reading != nil and turn == q.uploads.turns.head:
    turn.value.peekFirst().cancelled = true
    while turn.value.len > 1: discard turn.value.popLast()
    inc q.uploads.len
  else:
    q.uploads.dropTurn(turn, peer)
  q.wake.set()

proc chokeReads(q: DiskQueue, peer: PeerConn) =
  # CHOKE ends the old grant even if UNCHOKE arrives before disk completion.
  # Compact only this connection's bounded FIFO. The submitted head must
  # stay in place until finishRead, including when a CANCEL already won.
  if q == nil or q.uploads.len == 0: return
  let turn = q.uploads.peers.getOrDefault(cast[pointer](peer))
  if turn == nil: return
  let submitted = q.reading != nil and turn == q.uploads.turns.head
  var keep = 0
  for i in 0 ..< turn.value.len:
    let request = turn.value[i]
    if not request.cancelled and
        not (peer.peerSupportsFastExt and request.index.uint32 in peer.outboundAllowedFast):
      request.cancelled = true
      inc peer.timeline.declined
      if peer.peerSupportsFastExt:
        discard peer.commands.trySend(rejectRequestMsg(request.index.uint32,
          request.offset.uint32, request.length.uint32))
    if not request.cancelled or (submitted and i == 0):
      if keep < i: turn.value[keep] = request
      inc keep
  if keep == turn.value.len: return
  dec q.uploads.len, turn.value.len - keep
  while turn.value.len > keep: discard turn.value.popLast()
  if keep == 0: q.uploads.dropTurn(turn, peer)
  q.wake.set()

proc popFirst(uploads: var DiskUploads): DiskUpload =
  # Rotate only when retiring a request. The head owns q.reading across
  # cancellation, new arrivals, and storage fences until finishRead pops it.
  let turn = uploads.turns.head
  result = turn.value.popFirst()
  dec uploads.len
  if turn.value.len == 0:
    uploads.dropTurn(turn, result.peer)
  elif turn.next != nil:
    inc uploads.burst
    let following = turn.value.peekFirst()
    if uploads.burst >= DiskReadBurst or following.index != result.index or
        following.offset != result.offset + result.length:
      uploads.turns.remove(turn)
      uploads.turns.add(turn)
      uploads.burst = 0
  else:
    uploads.burst = 0

proc cancelRead(uploads: var DiskUploads, peer: PeerConn, index, offset, length: int,
                reading: bool): bool =
  let turn = uploads.peers.getOrDefault(cast[pointer](peer))
  if turn == nil: return false
  # Search only this connection's bounded FIFO. The only tombstone we
  # need is the in-flight read, which still owns the file handles.
  for i in 0 ..< turn.value.len:
    let request = turn.value[i]
    if request.cancelled or request.index != index or request.offset != offset or
        request.length != length: continue
    if reading and turn == uploads.turns.head and i == 0:
      request.cancelled = true
    else:
      if i == 0:
        discard turn.value.popFirst()
      else:
        for j in i + 1 ..< turn.value.len:
          turn.value[j - 1] = move(turn.value[j])
        discard turn.value.popLast()
      dec uploads.len
      if turn.value.len == 0: uploads.dropTurn(turn, peer)
    return true

proc newDiskQueue(limit, hashes: int, resources: DiskResources = nil): DiskQueue =
  result = DiskQueue(maxHashes: (if hashes > 0: min(hashes, 8) else: 2),
    wake: newAsyncEvent(), space: newAsyncEvent(), started: getMonoTime(),
    resources: resources, readAhead: ReadAheadBytes)
  if resources != nil: result.owner = resources.newWindowOwner()
  result.stats.queueLimit = if limit > 0: limit else: DefaultDiskQueueBytes
  result.space.set()

proc full(q: DiskQueue): bool {.inline.} =
  q.jobs.len >= MaxDiskPieces or
    (q.jobs.len > 0 and q.stats.queueBytes > q.stats.queueLimit - q.maxPiece)

proc pressure(q: DiskQueue): float =
  if q == nil: return 0
  # Slow the requesting transfer only. Keep at least one request eligible
  # since an unrelated transfer returning space never scans all peers.
  if q.pendingPressure[false] or q.pendingPressure[true]: result = 0.875
  if q.jobs.len == 0: return
  if q.full: return 1
  result = max(result, max(q.jobs.len.float / MaxDiskPieces.float,
      q.stats.queueBytes.float / q.stats.queueLimit.float))

proc dropTicket(q: DiskQueue, web: bool) =
  if q == nil or q.resources == nil: return
  q.resources.withdrawTicket(q.tickets[web])
  q.pendingPressure[web] = false

proc refundCredit(q: DiskQueue, web: bool) {.inline.} =
  if q != nil and q.credits[web] > 0:
    let bytes = q.credits[web]
    q.credits[web] = 0
    q.resources.returnPending(bytes)

proc elapsedMs(started: MonoTime): float {.inline.} =
  (getMonoTime() - started).inNanoseconds.float / 1e6

proc noteRate(q: DiskQueue, hashed = 0, written = 0, read = 0) =
  let second = getMonoTime().ticks div 1_000_000_000
  let slot = addr q.rates[second mod q.rates.len]
  if slot.second != second: slot[] = DiskRate(second: second)
  slot.hashed += hashed
  slot.written += written
  slot.read += read

proc snapshot(q: DiskQueue): DiskStats =
  if q == nil: return
  result = q.stats
  result.queueDepth = q.jobs.len
  result.readQueueDepth = q.uploads.len + q.playback.len
  let second = getMonoTime().ticks div 1_000_000_000
  let span = clamp(elapsedMs(q.started) / 1000, 1.0, float(q.rates.len))
  for bucket in q.rates:
    if second - bucket.second < q.rates.len:
      result.hashBytesPerSec += float(bucket.hashed) / span
      result.writeBytesPerSec += float(bucket.written) / span
      result.readBytesPerSec += float(bucket.read) / span

proc noteSource(q: DiskQueue, index: int, source: string) =
  if q == nil or source.len == 0: return
  let slot = addr q.sources[index mod MaxRecentPieces]
  if slot.index != index:
    slot.index = index
    slot.labels.setLen(0)
  if source notin slot.labels:
    if slot.labels.len == 4: slot.labels.delete(0)
    slot.labels.add(source)

proc remember(q: DiskQueue, job: DiskPiece, success: bool) =
  job.summary.valid = success
  job.summary.verifiedAt = epochTime()
  if q.recent.len == MaxRecentPieces: discard q.recent.popFirst()
  q.recent.addLast(move job.summary)

proc takeDiskSlot(q: DiskQueue, writing: bool): bool =
  let r = q.resources
  if r == nil: return true
  let gate = if writing: r.writes else: r.hashes
  let grant = if writing: addr q.writeGrant else: addr q.hashGrant
  if grant[] == nil:
    if gate.tryAcquire(): return true
    grant[] = gate.acquire()
    if not grant[].finished:
      withSpinLock(r.lock):
        if writing: inc r.stats.writeWaits
        else: inc r.stats.verificationWaits
      let wake = q.wake
      grant[].addCallback(proc() = wake.set())
  if not grant[].finished: return false
  grant[].read()
  grant[] = nil
  true

proc withdrawSlots(q: DiskQueue) =
  q.dropTicket(false)
  q.dropTicket(true)
  if q.hashGrant != nil: q.resources.hashes.withdrawGrant(move q.hashGrant)
  if q.writeGrant != nil: q.resources.writes.withdrawGrant(move q.writeGrant)

proc watchDisk[T](q: DiskQueue, pending: CpsFuture[T], gate: AsyncSemaphore = nil) =
  let wake = q.wake
  pending.addCallback(proc() =
    # Release at physical completion, independent of the client's mutex.
    # A recheck can be holding that mutex while waiting for the same gate.
    if gate != nil: gate.release()
    wake.set())

proc submitHash(input: DiskInput, submitted: MonoTime): CpsFuture[HashOutcome] =
  proc compute(): HashOutcome {.gcsafe.} =
    let started = getMonoTime()
    result.waitMs = (started - submitted).inNanoseconds.float / 1e6
    result.matched = input.expected.checkPiece(input.data)
    result.hashMs = elapsedMs(started)
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread: return spawnBlocking(compute)
    completedFuture(compute())
  except CatchableError as err:
    failedFuture[HashOutcome](err)

proc submitBatch(storage: StorageManager, inputs: sink seq[DiskInput],
                 stopped: CpsVoidFuture): CpsFuture[BatchOutcome] =
  # Preserve writePiece's checked flush, fragment handling and file stamps.
  # One pool dispatch covers several nearby pieces and reports exactly which
  # writes finished, even on a stop or a partial batch failure.
  let batch = move(inputs)
  proc write(): BatchOutcome {.gcsafe.} =
    try:
      for i in 0 ..< batch.len:
        if stopped.finished: break
        let input {.cursor.} = batch[i]
        if storage == nil: raise newException(StorageError, "storage is not available")
        let started = getMonoTime()
        storage.writePiece(input.index, input.data)
        result.elapsed[i] = elapsedMs(started)
        inc result.wrote
    except CatchableError as err:
      result.failure = err.msg
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread: return spawnBlocking(write)
    completedFuture(write())
  except CatchableError as err:
    failedFuture[BatchOutcome](err)

proc submitRead(storage: StorageManager, index, offset, length, span: int,
                readAhead = ReadAheadBytes): CpsFuture[DiskRead] =
  proc read(): DiskRead {.gcsafe.} =
    let ahead = min(readAhead, span - offset)
    if ahead > length:
      try:
        return DiskRead(data: storage.readBlock(index, offset, ahead))
      except CatchableError:
        # A speculative tail can cross into a different file. Only a
        # failure of the requested bytes is a transfer error.
        discard
    DiskRead(data: storage.readBlock(index, offset, length))
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread: return spawnBlocking(read)
    completedFuture(read())
  except CatchableError as err:
    failedFuture[DiskRead](err)

proc cached(q: DiskQueue, request: DiskUpload, countMiss = true): string =
  if q.resources == nil:
    result = q.cache[request.index mod q.cache.len].windowBytes(request.index,
      request.offset, request.length)
  else:
    result = q.resources.cachedBytes(q.owner, request.index, request.offset, request.length,
                                     countMiss)
  # A failed inline lookup leaves both accounting and read-ahead prediction
  # to the worker that actually handles the miss.
  if result.len == 0 and not countMiss: return
  # Interleaved uploaders often walk different pieces sequentially. A
  # collision loses a prediction only. The cache always checks exact ranges.
  let lane = (request.index xor (request.offset div SharedWindowBytes)) mod q.lastRead.len
  let prev = addr q.lastRead[lane]
  if prev.past > 0 and prev.index == request.index and request.offset == prev.past:
    q.coldReads = 0
    q.readAhead = min(SharedWindowBytes, q.readAhead * 2)
  elif result.len > 0:
    q.coldReads = 0
  else:
    inc q.coldReads
    if q.coldReads >= 3:
      q.readAhead = max(BlockSize, q.readAhead div 2)
      q.coldReads = 0
  prev[] = (request.index, request.offset + request.length)

proc speculativeBytes(q: DiskQueue, requested = BlockSize, offset = 0): int =
  # Do not turn a one-byte request into 256 KiB of speculative disk I/O.
  # The private eight-slot cache retains its original 1 MiB upper bound.
  # The speculative tail stays inside its segment. submitRead always
  # fetches the complete requested range, even across a segment boundary.
  let limit = if q.resources == nil: ReadAheadBytes
              else: min(q.resources.stats.cacheLimit, SharedWindowBytes - offset mod SharedWindowBytes)
  min(min(q.readAhead, limit), requested * 16)

proc readExtent(q: DiskQueue, request: DiskUpload, credit: int): int =
  # With retention disabled, combine only adjacent ranges already requested
  # by this peer. Preserve the normal turn boundary and never read a gap.
  if q.resources == nil or q.resources.stats.cacheLimit > 0:
    return q.speculativeBytes(request.length, request.offset)
  let turn = q.uploads.turns.head
  let limit = if turn.next == nil: MaxReadyReads else: DiskReadBurst - q.uploads.burst
  let capacity = min(DiskReadBurst * BlockSize, credit)
  result = request.length
  for i in 1 ..< min(limit, turn.value.len):
    let following = turn.value[i]
    if following.cancelled or following.index != request.index or
        following.offset != request.offset + result or
        result + following.length > capacity: break
    result += following.length

proc cacheWindow(q: DiskQueue, window: sink ReadWindow, served = BlockSize) =
  if q.resources == nil:
    let slot = window.index mod q.cache.len
    q.cache[slot] = move(window)
  else:
    q.resources.storeWindow(q.owner, move(window), served)

proc invalidateWindow(q: DiskQueue, index: int) =
  if q.resources == nil:
    q.cache[index mod q.cache.len] = default(ReadWindow)
  else:
    withSpinLock(q.resources.lock):
      let r = q.resources
      var first: int
      if q.owner.heads.pop(index, first):
        r.removeSegments(q.owner, index, first)
        if q.owner.heads.len == 0: reset(q.owner.heads)
      if r.revisions.len > 0:
        inc r.revisions[r.revisionSlot(q.owner.windowKey(index, 0))]
  for prev in q.lastRead.mitems:
    if prev.index == index: reset(prev)

proc clearReadCache(q: DiskQueue) =
  if q.resources == nil:
    q.cache = default(typeof(q.cache))
  else:
    withSpinLock(q.resources.lock):
      for index, first in q.owner.heads:
        q.resources.removeSegments(q.owner, index, first)
      reset(q.owner.heads)
      # Evicted ranges retain integer identities only. Rotate this owner's
      # identity so a recheck never needs to scan the entire shared history.
      inc q.resources.nextOwner
      q.owner.id = q.resources.nextOwner
      q.owner.initialBytes = 0
      if q.resources.entries.len == 0: q.resources.resetWorkingSet()
  reset(q.lastRead)
  q.coldReads = 0
  q.readAhead = ReadAheadBytes

proc playbackData(storage: StorageManager, start: int64, length: int): CpsFuture[string] =
  proc read(): string {.gcsafe.} =
    var pos = start
    while result.len < length:
      let pi = int(pos div storage.info.pieceLength)
      let off = int(pos mod storage.info.pieceLength)
      let n = min(length - result.len, storage.info.pieceSize(pi) - off)
      if n <= 0: raise newException(StorageError, "Playback range crosses a padding gap")
      result.add(storage.readBlock(pi, off, n))
      pos += n
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread: return spawnBlocking(read)
    completedFuture(read())
  except CatchableError as err:
    failedFuture[string](err)
