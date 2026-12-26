# Keep a burst of tracker work from filling the macOS deferred close queue.
# Fairness is local to the reactor that owns the requests. Socket credits
# and the physical close backlog are shared by all reactors in the runtime.
import std/[tables, deques]

const
  TrackerAnnounces = 40
  TrackerExtras = 16
  TrackerScrapes = 8
  # Leave room for non-tracker sockets, including DNS and peer teardown.
  TrackerSocketLimit = 128
  TrackerCloseBacklog = 40

type
  TrackerHash = array[20, byte]
  TrackerPool = ref object
    limit, extras, used: int
    active: Table[TrackerHash, int]
    turns: Deque[TrackerHash]
    waiting: Table[TrackerHash, Deque[CpsVoidFuture]]
  TrackerBudget = ref object
    runtimeId: int64
    announces, scrapes: TrackerPool

when defined(macosx) and compileOption("threads") and
    (compileOption("gc", "atomicArc") or compileOption("gc", "arc") or
     compileOption("gc", "orc")):
  from cps/mt/mtruntime import nil

  var trackerGate {.threadvar.}: TrackerBudget

  proc resetTrackerGate() {.gcsafe, raises: [].} =
    {.cast(gcsafe).}: trackerGate = nil

  proc trackerOwner(): EventLoop {.inline.} =
    let loop = getEventLoop()
    # A single-threaded loop can enable cross-thread wakeups without
    # having a worker pool to drain socket releases.
    if loop.mtActive and loop.ownerRuntime != nil and
        loop.ownerRuntime.flavor == rfMultiThread:
      return loop

  proc trackerBudget(): TrackerBudget =
    let loop = trackerOwner()
    if loop == nil: return nil
    let id = loop.ownerRuntime.toHandle().runtimeId()
    if trackerGate == nil or trackerGate.runtimeId != id:
      when declared(onThreadDestruction):
        if trackerGate == nil: onThreadDestruction(resetTrackerGate)
      trackerGate = TrackerBudget(runtimeId: id,
        announces: TrackerPool(limit: TrackerAnnounces, extras: TrackerExtras),
        scrapes: TrackerPool(limit: TrackerScrapes, extras: TrackerScrapes - 1))
    trackerGate

  proc socketReady(owner: EventLoop, reserve: bool): bool =
    if reserve:
      return mtruntime.tryAcquireSocketCredit(owner, TrackerSocketLimit, TrackerCloseBacklog)
    mtruntime.socketReleaseLoad(owner).pending < TrackerCloseBacklog

  proc returnCredit(owner: var EventLoop) =
    if owner != nil:
      mtruntime.releaseSocketCredit(owner)
      owner = nil
else:
  proc trackerOwner(): EventLoop {.inline.} = nil
  proc trackerBudget(): TrackerBudget {.inline.} = nil
  proc socketReady(owner: EventLoop, reserve: bool): bool {.inline.} = true
  proc returnCredit(owner: var EventLoop) {.inline.} = discard

proc tryStart(pool: TrackerPool, key: TrackerHash): bool =
  if pool.used >= pool.limit: return false
  let count = pool.active.getOrDefault(key)
  # Reserve room for the first route of each swarm. If one finishes, its
  # next queued request can immediately use the newly available slot.
  if count > 0 and pool.used - pool.active.len >= pool.extras: return false
  pool.active[key] = count + 1
  inc pool.used
  true

proc joinQueue(pool: TrackerPool, key: TrackerHash): CpsVoidFuture =
  if pool.tryStart(key): return nil
  result = newCpsVoidFuture()
  if key notin pool.waiting: pool.turns.addLast(key)
  pool.waiting.mgetOrPut(key, default(Deque[CpsVoidFuture])).addLast(result)

proc finishTracker(pool: TrackerPool, key: TrackerHash) =
  dec pool.used
  dec pool.active[key]
  if pool.active[key] == 0: pool.active.del(key)
  # One turn per swarm, FIFO within a swarm. Skip cancelled waiters
  # before handing off a slot so a cancellation cannot strand capacity.
  let turns = pool.turns.len
  for i in 0..<turns:
    let next = pool.turns.popFirst()
    var ticket: CpsVoidFuture
    pool.waiting.withValue(next, queue):
      while queue[].len > 0 and queue[].peekFirst().finished:
        discard queue[].popFirst()
      if queue[].len > 0 and pool.tryStart(next):
        ticket = queue[].popFirst()
      if queue[].len > 0: pool.turns.addLast(next)
      else: pool.waiting.del(next)
    if ticket != nil:
      ticket.complete()
      return

proc waitSocketCapacity(owner: EventLoop, stop: CpsVoidFuture, reserve: bool,
                        deadline: MonoTime): CpsVoidFuture {.cps.} =
  var delay = 5
  while true:
    checkRequest(stop)
    let remaining = (deadline - getMonoTime()).inMilliseconds.int
    if remaining <= 0:
      raise newException(TrackerError, "tracker socket capacity timed out")
    if socketReady(owner, reserve): return
    await sleepOrSignal(min(delay, remaining), stop)
    delay = min(delay * 2, 200)

proc admitTracker(pool: TrackerPool, key: TrackerHash,
                  stop: CpsVoidFuture): CpsVoidFuture {.cps.} =
  checkRequest(stop)
  let deadline = getMonoTime() + initDuration(milliseconds = TrackerConnectMs)
  let ticket = pool.joinQueue(key)
  if ticket != nil:
    await waitAllOrSignal([ticket], TrackerConnectMs, stop)
    if not ticket.finished:
      ticket.cancel()
      checkRequest(stop)
      raise newException(TrackerError, "tracker admission timed out")
  # Delay even DNS when physical closes are backed up. The same deadline
  # covers the queue and this wait. The caller owns the slot on success.
  try:
    checkRequest(stop)
    let owner = trackerOwner()
    if owner != nil and not socketReady(owner, false):
      await waitSocketCapacity(owner, stop, false, deadline)
  except CatchableError as err:
    pool.finishTracker(key)
    raise err

proc acquireTrackerSocket(stop: CpsVoidFuture): CpsFuture[EventLoop] {.cps.} =
  checkRequest(stop)
  let owner = trackerOwner()
  if owner != nil and not socketReady(owner, true):
    let deadline = getMonoTime() + initDuration(milliseconds = TrackerConnectMs)
    await waitSocketCapacity(owner, stop, true, deadline)
  return owner
