## Optional per-session resources. No pool worker parks waiting for a
## disk scheduling permit. A full scan can try idle MT permits directly.

type
  ReadWindow = object
    index, offset: int
    data: string

  WindowOwner = ref object
    id: uint64
    initialBytes: int       # A new torrent can learn independently of a previous scan.
    heads: Table[int, int]  # Piece -> first resident segment. Zero terminates each list.

  WindowKey = tuple[owner: uint64, index, segment: int]
  EvictedRange = object
    key: WindowKey
    first, past: int
    revision: uint64
  WindowEntry = ref object
    owner: WindowOwner
    older, newer: WindowKey
    before, after: int       # Other segments of this piece, independent of LRU order.
    window: ReadWindow
    served: int              # Contiguous prefix requested, excluding speculative data.
    reused: bool
    touched: uint64

  PendingTicket = ref object
    id, older, newer: uint64
    bytes: int
    granted: bool
    ready: CpsVoidFuture

  DiskResourceStats* = object
    cacheLimit*, cacheBytes*, cacheEntries*: int
    cacheHits*, cacheMisses*, cacheEvictions*: int64
    cacheTargetBytes*, cacheProtectedBytes*: int
    cachePromotions*: int64
    pendingLimit*, pendingBytes*, pendingWaiters*: int
    pendingWaits*: int64
    verifyLimit*, writeLimit*, scanLimit*: int
    verifying*, writing*, scanning*: int
    verificationWaits*, writeWaits*: int64

  DiskResources* = ref object
    ## One shared read cache and FIFO work limits per CPS runtime.
    ## Share via ClientConfig.sharedDisk. The limits govern in-flight
    ## piece hashes, startup/recheck verification, and commit batches.
    lock: SpinLock
    stats: DiskResourceStats
    maxEntries, coldLimit, coldFloor, protectedEntries: int
    nextOwner: uint64
    entries: Table[WindowKey, WindowEntry]
    oldest, newest: array[bool, WindowKey]
    history: seq[EvictedRange]   # Bounded eviction hints. Never retains data or owners.
    revisions: seq[uint64]       # One write invalidates all ranges of a piece in O(1).
    insertedBytes: uint64
    waiters: Table[uint64, PendingTicket]
    nextTicket, firstTicket, lastTicket: uint64
    hashes, writes, scans: AsyncSemaphore
    scanRuntime: pointer       # Non-owning, only set for shared MT gates.

proc initialLimit(r: DiskResources): int {.inline.} =
  max(r.coldFloor, min(r.stats.cacheLimit, 16 * 1024 * 1024))

proc resetWorkingSet(r: DiskResources) =
  # Give new readers one turnover to demonstrate reuse. Reserve no payload
  # up front. Afterward a one-pass scan yields space one admission at a time.
  r.insertedBytes = 0
  r.coldLimit = r.initialLimit()

proc newDiskResources*(cacheBytes = 32 * 1024 * 1024, verifyWorkers = 2,
                       writeWorkers = 1, pendingBytes = 64 * 1024 * 1024): DiskResources =
  ## Construct on the same runtime as the participating clients. Zero cache
  ## bytes disables speculative reads and retention. A separate scan gate
  ## reserves one verification lane for incoming data when possible.
  ## Pending bytes cover completed pieces from admission through hash and
  ## write completion. Each transfer keeps its local ceiling. FIFO waiters
  ## can use all free bytes. One oversized piece can proceed alone, so a
  ## zero-byte budget serializes whole pieces without blocking progress.
  result = DiskResources()
  initSpinLock(result.lock)
  result.stats.cacheLimit = max(0, cacheBytes)
  result.stats.pendingLimit = max(0, pendingBytes)
  result.maxEntries = clamp(cacheBytes div BlockSize, 1, 65536)
  # Admit a one-pass scan into a small recent queue. Repeated demand can
  # grow the working set up to the configured ceiling. Small caches retain
  # their full capacity, with the same preference for reused windows.
  result.coldFloor = min(result.stats.cacheLimit, max(4 * 1024 * 1024, cacheBytes div 4))
  result.resetWorkingSet()
  if cacheBytes > 0:
    result.history.setLen(min(result.maxEntries, 4096))
    result.revisions.setLen(result.history.len)
  result.stats.verifyLimit = max(1, verifyWorkers)
  result.stats.writeLimit = max(1, writeWorkers)
  result.stats.scanLimit = max(1, result.stats.verifyLimit - 1)
  result.hashes = newAsyncSemaphore(result.stats.verifyLimit)
  result.writes = newAsyncSemaphore(result.stats.writeLimit)
  result.scans = newAsyncSemaphore(result.stats.scanLimit)
  when defined(macosx) and defined(gcAtomicArc):
    # Only MT semaphores permit a blocking worker to hand slots back.
    let rt {.cursor.} = cast[CpsRuntime](currentRuntimePointer())
    if rt != nil and rt.flavor == rfMultiThread and rt.callbackDispatcher != nil and
        rt.pinnedCallbackDispatcher != nil and result.stats.scanLimit > 1:
      result.scanRuntime = currentRuntimePointer()

proc extraScanWorker(r: DiskResources): ScanWorkerPermit =
  # scanShared owns the first lane. Borrow idle slots only for one short
  # batch and hand them back to FIFO waiters before the next batch.
  when defined(macosx) and defined(gcAtomicArc):
    if r == nil or r.scanRuntime == nil or r.scanRuntime != currentRuntimePointer(): return
    let scans = r.scans
    let hashes = r.hashes
    proc releaseShared(gate: AsyncSemaphore) {.gcsafe.} =
      # On these MT gates, release() routes shared waiter callbacks back
      # to their owning executors via the runtime dispatchers above.
      {.cast(gcsafe).}:
        gate.release()
    result = proc(acquire: bool): bool {.gcsafe.} =
      if not acquire:
        releaseShared(hashes)
        releaseShared(scans)
        return true
      if not scans.tryAcquire(): return false
      if hashes.tryAcquire(): return true
      releaseShared(scans)
      false

proc diskResourceStats*(resources: DiskResources): DiskResourceStats =
  ## Active counts include slots already handed off to a waiting worker.
  ## pendingBytes includes handoffs and excludes partial downloads and the
  ## read cache. pendingWaiters counts producers still waiting for space.
  if resources == nil: return
  withSpinLock(resources.lock):
    result = resources.stats
    result.cacheEntries = resources.entries.len
    result.cacheTargetBytes = min(result.cacheLimit, resources.coldLimit + result.cacheProtectedBytes)
  result.verifying = result.verifyLimit - resources.hashes.availablePermits()
  result.writing = result.writeLimit - resources.writes.availablePermits()
  result.scanning = result.scanLimit - resources.scans.availablePermits()

proc fitsPending(r: DiskResources, bytes: int): bool {.inline.} =
  r.stats.pendingBytes == 0 or bytes <= r.stats.pendingLimit - r.stats.pendingBytes

proc unlinkTicket(r: DiskResources, ticket: PendingTicket) =
  if ticket.older == 0: r.firstTicket = ticket.newer
  else: r.waiters[ticket.older].newer = ticket.newer
  if ticket.newer == 0: r.lastTicket = ticket.older
  else: r.waiters[ticket.newer].older = ticket.older
  r.waiters.del(ticket.id)
  dec r.stats.pendingWaiters

proc grantPending(r: DiskResources, wake: var seq[CpsVoidFuture]) =
  # Reserve before waking. Never let a stream of small completions bypass
  # a large piece at the head. No active or idle transfer list is scanned.
  while r.firstTicket != 0:
    let first = r.waiters[r.firstTicket]
    if not r.fitsPending(first.bytes): break
    r.unlinkTicket(first)
    first.granted = true
    r.stats.pendingBytes += first.bytes
    wake.add(first.ready)

proc returnPending(r: DiskResources, bytes: int) =
  if r == nil or bytes == 0: return
  var wake: seq[CpsVoidFuture]
  withSpinLock(r.lock):
    doAssert r.stats.pendingBytes >= bytes
    r.stats.pendingBytes -= bytes
    r.grantPending(wake)
  for ready in wake: ready.complete()

proc withdrawTicket(r: DiskResources, slot: var PendingTicket) =
  if r == nil: return
  var wake: seq[CpsVoidFuture]
  withSpinLock(r.lock):
    let ticket = move(slot)
    if ticket == nil: return
    if ticket.granted:
      r.stats.pendingBytes -= ticket.bytes
    else:
      r.unlinkTicket(ticket)
      wake.add(ticket.ready)
    r.grantPending(wake)
  # A stop or recheck may race a grant, including a callback about to
  # acquire the client lock. The old callback rechecks its slot and input.
  for ready in wake: ready.complete()

proc reservePending(r: DiskResources, slot: var PendingTicket, bytes: int): CpsVoidFuture =
  # Nil transfers ownership to the caller. A queued producer must come
  # back under its own client lock and claim the reservation first.
  withSpinLock(r.lock):
    if slot != nil:
      doAssert slot.bytes == bytes
      if not slot.granted: return slot.ready
      slot = nil
      return
    if r.firstTicket == 0 and r.fitsPending(bytes):
      r.stats.pendingBytes += bytes
      return
    result = newCpsVoidFuture()
    result.ensureShared()
    inc r.nextTicket
    slot = PendingTicket(id: r.nextTicket, older: r.lastTicket, bytes: bytes, ready: result)
    if r.lastTicket == 0: r.firstTicket = slot.id
    else: r.waiters[r.lastTicket].newer = slot.id
    r.lastTicket = slot.id
    r.waiters[slot.id] = slot
    inc r.stats.pendingWaits
    inc r.stats.pendingWaiters

proc newWindowOwner(r: DiskResources): WindowOwner =
  withSpinLock(r.lock):
    inc r.nextOwner
    result = WindowOwner(id: r.nextOwner)

# Integer links keep both LRU lists acyclic on ARC and atomicARC.
# All operations on shared windows run under the resource lock, never
# across a suspension, file operation or worker submission.
proc unlinkWindow(r: DiskResources, entry: WindowEntry) =
  if entry.older.owner == 0: r.oldest[entry.reused] = entry.newer
  else: r.entries[entry.older].newer = entry.newer
  if entry.newer.owner == 0: r.newest[entry.reused] = entry.older
  else: r.entries[entry.newer].older = entry.older
  if entry.reused:
    dec r.protectedEntries
    r.stats.cacheProtectedBytes -= entry.window.data.len

proc touchWindow(r: DiskResources, key: WindowKey, entry: WindowEntry) =
  entry.older = r.newest[entry.reused]
  entry.newer = default(WindowKey)
  if entry.older.owner == 0: r.oldest[entry.reused] = key
  else: r.entries[entry.older].newer = key
  r.newest[entry.reused] = key
  if entry.reused:
    inc r.protectedEntries
    r.stats.cacheProtectedBytes += entry.window.data.len

proc pieceBucket(key: WindowKey): uint64 {.inline.} =
  key.owner * 0x9E3779B1'u64 + uint64(key.index)

proc revisionSlot(r: DiskResources, key: WindowKey): int {.inline.} =
  int(key.pieceBucket mod uint64(r.revisions.len))

proc historySlot(r: DiskResources, key: WindowKey): int {.inline.} =
  # Hash segments independently. A large piece can exceed the recent
  # budget on its own. Collisions in either table can only lose a hint.
  int((key.pieceBucket + uint64(key.segment - 1) * 0x85EBCA77'u64) mod uint64(r.history.len))

proc demoteOldest(r: DiskResources) =
  let key = r.oldest[true]
  let entry = r.entries[key]
  r.unlinkWindow(entry)
  entry.reused = false
  r.touchWindow(key, entry)

proc protectWindow(r: DiskResources, key: WindowKey, entry: WindowEntry) =
  # Leave room to learn a new working set, even with one-byte requests.
  let limit = r.stats.cacheLimit - max(BlockSize, r.stats.cacheLimit div 4)
  if entry.window.data.len > limit or r.maxEntries < 2: return
  r.unlinkWindow(entry)
  entry.reused = true
  entry.touched = r.insertedBytes
  r.touchWindow(key, entry)
  inc r.stats.cachePromotions
  while r.stats.cacheProtectedBytes > limit or
        r.protectedEntries > r.maxEntries - max(1, r.maxEntries div 4):
    r.demoteOldest()

proc windowKey(owner: WindowOwner, index, offset: int): WindowKey {.inline.} =
  (owner.id, index, 1 + offset div SharedWindowBytes)

proc removeWindow(r: DiskResources, key: WindowKey, clearing = false, replacing = false): int {.discardable.} =
  var entry: WindowEntry
  if not r.entries.pop(key, entry): return
  r.unlinkWindow(entry)
  if not clearing:
    if entry.before != 0:
      r.entries[(key.owner, key.index, entry.before)].after = entry.after
    elif entry.after != 0:
      entry.owner.heads[key.index] = entry.after
    else:
      entry.owner.heads.del(key.index)
      if not replacing and entry.owner.heads.len == 0: reset(entry.owner.heads)
    if entry.after != 0:
      r.entries[(key.owner, key.index, entry.after)].before = entry.before
  r.stats.cacheBytes -= entry.window.data.len
  result = entry.after

proc removeSegments(r: DiskResources, owner: WindowOwner, index, first: int) =
  # Walk only this piece's resident ranges, even for a very large piece.
  # The caller removes the owner index separately so a bulk clear can
  # iterate the table without mutating it.
  var current = first
  while current != 0:
    current = r.removeWindow((owner.id, index, current), clearing = true)

proc trimWindows(r: DiskResources) =
  # Age inactive readers on new admissions, without a timer or table scan.
  # After four cache turnovers, gradually give their space back to scans.
  if r.oldest[true].owner != 0 and
      (r.insertedBytes - r.entries[r.oldest[true]].touched) div 4 >= uint64(r.stats.cacheLimit):
    r.demoteOldest()
  while r.entries.len > r.maxEntries or r.stats.cacheBytes > r.stats.cacheLimit or
      r.stats.cacheBytes - r.stats.cacheProtectedBytes > r.coldLimit:
    # A single large read may need the entire (small) cache. Keep its tail
    # available instead of immediately evicting the only recent window.
    let keepRecent = r.oldest[false] == r.newest[false] and r.oldest[true].owner != 0
    let key = r.oldest[keepRecent]
    let entry = r.entries[key]
    if entry.served > 0:
      r.history[r.historySlot(key)] = EvictedRange(key: key, first: entry.window.offset,
        past: entry.window.offset + entry.served, revision: r.revisions[r.revisionSlot(key)])
    r.removeWindow(key)
    inc r.stats.cacheEvictions

proc storeWindow(r: DiskResources, owner: WindowOwner, window: sink ReadWindow, served: int) =
  let key = owner.windowKey(window.index, window.offset)
  let size = window.data.len
  withSpinLock(r.lock):
    if size == 0 or size > r.stats.cacheLimit:
      r.removeWindow(key)
      return
    # Keep the owner index allocated when sliding along one large piece.
    r.removeWindow(key, replacing = true)
    let slot = r.historySlot(key)
    let old = r.history[slot]
    let repeated = old.key == key and old.revision == r.revisions[r.revisionSlot(key)] and
                   window.offset >= old.first and window.offset < old.past
    if old.key == key: r.history[slot] = default(EvictedRange)
    let entry = WindowEntry(owner: owner, window: move(window), served: min(served, size))
    entry.after = owner.heads.getOrDefault(key.index)
    if entry.after != 0:
      r.entries[(key.owner, key.index, entry.after)].before = key.segment
    owner.heads[key.index] = key.segment
    r.entries[key] = entry
    r.touchWindow(key, entry)
    r.stats.cacheBytes += size
    r.insertedBytes += uint64(size)
    if r.insertedBytes > uint64(r.stats.cacheLimit):
      r.coldLimit = max(r.coldFloor, r.coldLimit - size)
    # A previous torrent can have shrunk the recent queue to its floor.
    # Let the first windows of this torrent demonstrate reuse, up to the
    # same initial limit. Never sum allowances across simultaneous owners.
    let initial = r.initialLimit()
    if owner.initialBytes < initial:
      owner.initialBytes = min(initial, owner.initialBytes + size)
      r.coldLimit = max(r.coldLimit, owner.initialBytes)
    if repeated: r.protectWindow(key, entry)
    r.trimWindows()

proc windowBytes(window: ReadWindow, index, offset, length: int): string {.inline.} =
  let start = offset - window.offset
  if index == window.index and start >= 0 and start <= window.data.len - length:
    result = window.data.substr(start, start + length - 1)

proc cachedBytes(r: DiskResources, owner: WindowOwner, index, offset, length: int,
                 countMiss: bool): string =
  let key = owner.windowKey(index, offset)
  var entry: WindowEntry
  withSpinLock(r.lock):
    entry = r.entries.getOrDefault(key)
    if entry != nil and offset >= entry.window.offset and
       offset - entry.window.offset <= entry.window.data.len - length:
      # Reading the prefetched tail for the first time is a hit but not
      # evidence of reuse. Only overlapping demand protects a window.
      let start = offset - entry.window.offset
      if not entry.reused and start < entry.served:
        r.protectWindow(key, entry)
        r.trimWindows()
      elif key != r.newest[entry.reused]:
        r.unlinkWindow(entry)
        r.touchWindow(key, entry)
      if start <= entry.served: entry.served = max(entry.served, start + length)
      if entry.reused: entry.touched = r.insertedBytes
      inc r.stats.cacheHits
    else:
      if countMiss: inc r.stats.cacheMisses
      return ""
  # The entry's payload is immutable and pinned for this bulk copy.
  entry.window.windowBytes(index, offset, length)

proc withdrawGrant(gate: AsyncSemaphore, grant: CpsVoidFuture) =
  # Cancellation and a FIFO handoff can cross. A permit which was already
  # reserved must be handed back, including a handoff still being published.
  if grant == nil: return
  grant.cancel()
  if grant.finished:
    if not grant.hasError: gate.release()
  else:
    grant.addCallback(proc() =
      if not grant.hasError: gate.release())

proc takeUntilStop(gate: AsyncSemaphore, stopped: CpsVoidFuture): CpsFuture[bool] {.cps.} =
  if stopped.finished: return false
  if gate.tryAcquire(): return true
  let grant = gate.acquire()
  while not grant.finished and not stopped.finished:
    await waitAllOrSignal([grant], 60000, stopped)
  if stopped.finished:
    gate.withdrawGrant(grant)
    return false
  grant.read()
  return true
