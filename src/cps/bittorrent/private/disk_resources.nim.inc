## Optional per-session resources. The blocking pool receives immutable
## inputs only. No pool worker parks waiting for a disk scheduling permit.

type
  ReadWindow = object
    index, offset: int
    data: string

  WindowOwner = ref object
    id: uint64
    indices: HashSet[int]

  WindowKey = tuple[owner: uint64, index: int]
  WindowEntry = ref object
    owner: WindowOwner
    older, newer: WindowKey
    window: ReadWindow

  PendingTicket = ref object
    id, older, newer: uint64
    bytes: int
    granted: bool
    ready: CpsVoidFuture

  DiskResourceStats* = object
    cacheLimit*, cacheBytes*, cacheEntries*: int
    cacheHits*, cacheMisses*, cacheEvictions*: int64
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
    maxEntries: int
    nextOwner: uint64
    entries: Table[WindowKey, WindowEntry]
    oldest, newest: WindowKey
    waiters: Table[uint64, PendingTicket]
    nextTicket, firstTicket, lastTicket: uint64
    hashes, writes, scans: AsyncSemaphore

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
  result.stats.verifyLimit = max(1, verifyWorkers)
  result.stats.writeLimit = max(1, writeWorkers)
  result.stats.scanLimit = max(1, result.stats.verifyLimit - 1)
  result.hashes = newAsyncSemaphore(result.stats.verifyLimit)
  result.writes = newAsyncSemaphore(result.stats.writeLimit)
  result.scans = newAsyncSemaphore(result.stats.scanLimit)

proc diskResourceStats*(resources: DiskResources): DiskResourceStats =
  ## Active counts include slots already handed off to a waiting worker.
  ## pendingBytes includes handoffs and excludes partial downloads and the
  ## read cache. pendingWaiters counts producers still waiting for space.
  if resources == nil: return
  withSpinLock(resources.lock):
    result = resources.stats
    result.cacheEntries = resources.entries.len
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

# Integer links keep LRU ownership acyclic on both ARC and atomicARC.
# All operations on shared windows run under the resource lock, never
# across a suspension, file operation or worker submission.
proc unlinkWindow(r: DiskResources, entry: WindowEntry) =
  if entry.older.owner == 0: r.oldest = entry.newer
  else: r.entries[entry.older].newer = entry.newer
  if entry.newer.owner == 0: r.newest = entry.older
  else: r.entries[entry.newer].older = entry.older

proc touchWindow(r: DiskResources, key: WindowKey, entry: WindowEntry) =
  entry.older = r.newest
  entry.newer = default(WindowKey)
  if r.newest.owner == 0: r.oldest = key
  else: r.entries[r.newest].newer = key
  r.newest = key

proc removeWindow(r: DiskResources, key: WindowKey, clearing = false) =
  var entry: WindowEntry
  if not r.entries.pop(key, entry): return
  r.unlinkWindow(entry)
  if not clearing:
    entry.owner.indices.excl(key.index)
    if entry.owner.indices.len == 0: reset(entry.owner.indices)
  r.stats.cacheBytes -= entry.window.data.len

proc storeWindow(r: DiskResources, owner: WindowOwner, window: sink ReadWindow) =
  let key: WindowKey = (owner.id, window.index)
  let size = window.data.len
  withSpinLock(r.lock):
    if size == 0 or size > r.stats.cacheLimit:
      r.removeWindow(key)
      return
    # Keep the owner index allocated when sliding along one large piece.
    r.removeWindow(key, clearing = true)
    while r.entries.len >= r.maxEntries or r.stats.cacheBytes > r.stats.cacheLimit - size:
      r.removeWindow(r.oldest)
      inc r.stats.cacheEvictions
    let entry = WindowEntry(owner: owner, window: move(window))
    r.entries[key] = entry
    owner.indices.incl(key.index)
    r.touchWindow(key, entry)
    r.stats.cacheBytes += size

proc windowBytes(window: ReadWindow, index, offset, length: int): string {.inline.} =
  let start = offset - window.offset
  if index == window.index and start >= 0 and start <= window.data.len - length:
    result = window.data.substr(start, start + length - 1)

proc cachedBytes(r: DiskResources, owner: WindowOwner, index, offset, length: int): string =
  let key: WindowKey = (owner.id, index)
  var entry: WindowEntry
  withSpinLock(r.lock):
    entry = r.entries.getOrDefault(key)
    if entry != nil and offset >= entry.window.offset and
       offset - entry.window.offset <= entry.window.data.len - length:
      if key != r.newest:
        r.unlinkWindow(entry)
        r.touchWindow(key, entry)
      inc r.stats.cacheHits
    else:
      inc r.stats.cacheMisses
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
