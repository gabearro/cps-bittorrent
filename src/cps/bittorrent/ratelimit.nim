## Global bandwidth rate limiter for BitTorrent.
##
## Token bucket with debt tracking and percentage-based bandwidth allocation.
## A single BandwidthLimiter is shared across all peer connections, enforcing
## aggregate upload and download rate limits.
##
## A FIFO per direction shares one timer. Optional per-torrent limits admit
## requests to a weighted queue on the shared limiter. Only the head
## deducts tokens. The first debit is protected. A later weighted debit
## can transfer to an earlier virtual finish until its grant is published.
##
## Usage:
##   let limiter = newBandwidthLimiter(
##     uploadBps = 10_000_000,     # 10 MB/s total upload
##     downloadBps = 100_000_000,  # 100 MB/s total download
##     percent = 80                # Use up to 80% of each
##   )
##   # In peer write loop:
##   await limiter.consume(data.len, Upload)
##   # In peer read loop:
##   await limiter.consume(bytesRead, Download)

import std/[monotimes, times, math]
import cps/runtime
import cps/eventloop
import cps/private/spinlock

const
  MinBurstBytes* = 16384    ## Minimum burst size (16 KiB) — prevents micro-sleeps
  MaxBurstBytes* = 4 * 1024 * 1024  ## Maximum burst size (4 MiB) — large enough for high-rate links
  MaxSleepMs* = 1000        ## Cap sleep to 1s to stay responsive
  RequeueNs = 2_000_000      # Bound credit across callbacks from the same refill
  BurstWindowSec = 0.25     ## Burst capacity as fraction of per-second rate

type
  Direction* = enum
    Upload, Download

  TokenBucket* = object
    tokens*: float           ## Current available tokens (bytes); may be negative (debt)
    capacity*: float         ## Max tokens (burst ceiling)
    rate*: float             ## Refill rate (bytes/sec), 0 = unlimited
    baseBps*: int            ## Original user-provided bytes/sec (before percent scaling)
    lastRefill*: MonoTime    ## Monotonic time of last refill

  BudgetState = enum
    bsWaiting, bsCharged, bsGranted, bsReturned

  BandwidthReservation* = ref object
    limiter: BandwidthLimiter
    direction: Direction
    bytes: int
    generation: uint64
    state: BudgetState
    ready: CpsVoidFuture
    next: BandwidthReservation
    previous {.cursor.}: BandwidthReservation
    lane: BandwidthLimiter
    finish, cost: float
    local, shared: BandwidthReservation

  BudgetQueue = object
    head, tail: BandwidthReservation
    timer: CpsVoidFuture
    generation: uint64
    clock: float
    turn: MonoTime             # Refill that woke the last competing transfer

  BandwidthLimiter* = ref object
    queues: array[Direction, BudgetQueue]
    buckets*: array[Direction, TokenBucket]
    percent*: int            ## Percentage of bandwidth to use (1-100)
    lock*: SpinLock          ## Protects buckets from concurrent worker access
    parent: BandwidthLimiter
    weight: int              # parent.lock protects weight and finish
    finish: array[Direction, float]
    serviced: array[Direction, MonoTime] # Protected by parent.lock

proc initTokenBucket*(bps: int, percent: int): TokenBucket =
  ## Create a token bucket for the given bandwidth (bytes/sec) and percentage.
  if bps <= 0 or percent <= 0:
    return TokenBucket(tokens: 0, capacity: 0, rate: 0, baseBps: 0)
  let effectiveRate = float(bps) * float(percent) / 100.0
  let cap = clamp(effectiveRate * BurstWindowSec, MinBurstBytes.float, MaxBurstBytes.float)
  TokenBucket(
    tokens: cap,
    capacity: cap,
    rate: effectiveRate,
    baseBps: bps,
    lastRefill: getMonoTime()
  )

proc refill*(bucket: var TokenBucket) {.inline.} =
  ## Refill tokens based on elapsed time since last refill.
  ## Tokens are clamped to capacity (debt is recovered gradually, not instantly).
  if bucket.rate <= 0:
    return
  let now = getMonoTime()
  let elapsedNs = (now - bucket.lastRefill).inNanoseconds
  if elapsedNs > 0:
    let elapsedSec = elapsedNs.float / 1_000_000_000.0
    bucket.tokens = min(bucket.capacity, bucket.tokens + elapsedSec * bucket.rate)
    bucket.lastRefill = now

proc debtSleepMs*(bucket: TokenBucket): int {.inline.} =
  ## Compute milliseconds to sleep for current debt. Returns 0 if no sleep needed
  ## (tokens non-negative or debt is sub-millisecond — absorbed by next refill).
  if bucket.tokens >= 0:
    return 0
  let ms = (-bucket.tokens) * 1000.0 / bucket.rate
  if ms < 1.0:
    return 0
  int(min(MaxSleepMs.float, ceil(ms)))

proc consumeWithDebt*(bucket: var TokenBucket, bytes: int): int =
  ## Consume tokens unconditionally — tokens may go negative (debt).
  ## Returns the number of milliseconds to sleep before the debt is repaid.
  ## Returns 0 if no wait needed.
  ##
  ## This is the key primitive: by always consuming immediately, each caller
  ## sees the cumulative debt from prior callers and gets a proportionally
  ## longer sleep. No two callers can race on the same positive balance.
  if bucket.rate <= 0:
    return 0  # Unlimited
  bucket.refill()
  bucket.tokens -= bytes.float
  bucket.debtSleepMs()

# ============================================================
# BandwidthLimiter
# ============================================================

proc newBandwidthLimiter*(uploadBps: int = 0, downloadBps: int = 0,
                          percent: int = 80): BandwidthLimiter =
  ## Create a bandwidth limiter.
  ##
  ## - `uploadBps`: Total upload bandwidth in bytes/sec (0 = unlimited)
  ## - `downloadBps`: Total download bandwidth in bytes/sec (0 = unlimited)
  ## - `percent`: Percentage of bandwidth to allocate (1-100)
  let pct = clamp(percent, 1, 100)
  result = BandwidthLimiter(
    buckets: [initTokenBucket(uploadBps, pct), initTokenBucket(downloadBps, pct)],
    percent: pct
  )
  initSpinLock(result.lock)

proc newTransferLimiter*(shared: BandwidthLimiter, uploadBps = 0, downloadBps = 0,
                         weight = 1): BandwidthLimiter =
  ## Limit a torrent independently while consuming the application's budget.
  ## The optional limits are absolute bytes/s, independent of global presets.
  ## Weight affects sharing only when multiple transfers are waiting.
  if shared == nil or shared.parent != nil:
    raise newException(ValueError, "A transfer requires a top-level bandwidth limiter")
  result = newBandwidthLimiter(uploadBps, downloadBps, 100)
  result.parent = shared
  result.weight = clamp(weight, 1, 64)

proc setTransferWeight*(limiter: BandwidthLimiter, weight: int) =
  ## Assign a relative weight to future requests. Existing grants are valid.
  if limiter == nil or limiter.parent == nil: return
  withSpinLock(limiter.parent.lock):
    limiter.weight = clamp(weight, 1, 64)

proc effectiveRate*(limiter: BandwidthLimiter, dir: Direction): float {.inline.} =
  ## Return the rate limit currently available to consumers.
  if limiter == nil: return 0
  withSpinLock(limiter.lock):
    result = limiter.buckets[dir].rate
  if limiter.parent != nil:
    withSpinLock(limiter.parent.lock):
      let total = limiter.parent.buckets[dir].rate
      if result <= 0 or (total > 0 and total < result): result = total

proc isLimited*(limiter: BandwidthLimiter, dir: Direction): bool {.inline.} =
  ## Return whether the rate limiter is currently constraining traffic.
  limiter.effectiveRate(dir) > 0

proc hasBandwidthWaiters*(limiter: BandwidthLimiter, dir: Direction): bool =
  ## Sample actual queued demand at either limit without reserving tokens.
  ## The parent cap is shared. A small rate on one transfer can coincide
  ## with a saturated uplink. Never hold both locks at the same time.
  if limiter == nil: return false
  withSpinLock(limiter.lock):
    result = limiter.queues[dir].head != nil
  if not result and limiter.parent != nil:
    withSpinLock(limiter.parent.lock):
      result = limiter.parent.queues[dir].head != nil

type BudgetChanges = object
  oldTimer, nextTimer: CpsVoidFuture
  ready: seq[CpsVoidFuture]
  resume: bool

proc unlink(queue: var BudgetQueue, ticket: BandwidthReservation) =
  # The queue owns every pending request through its forward links.
  if ticket.next == nil: queue.tail = ticket.previous
  else: ticket.next.previous = ticket.previous
  if ticket.previous == nil: queue.head = ticket.next
  else: ticket.previous.next = ticket.next
  ticket.next = nil
  ticket.previous = nil

proc insertAfter(queue: var BudgetQueue, previous, ticket: BandwidthReservation) =
  ticket.previous = previous
  if previous == nil:
    ticket.next = queue.head
    queue.head = ticket
  else:
    ticket.next = previous.next
    previous.next = ticket
  if ticket.next == nil: queue.tail = ticket
  else: ticket.next.previous = ticket

proc continuesTurn(lane: BandwidthLimiter, queue: ptr BudgetQueue, dir: Direction): bool {.inline.} =
  # A single wake can pay several packets before a resumed peer can ask
  # for its next header. Keep its own finish within this refill only. A
  # newcomer or an idle transfer cannot bank service it never requested.
  lane != nil and queue.turn != default(MonoTime) and lane.serviced[dir] == queue.turn and
    (getMonoTime() - queue.turn).inNanoseconds < RequeueNs

proc withdraw(queue: var BudgetQueue, ticket: BandwidthReservation) =
  # A waiting reservation never consumed its share. Restore the lane's
  # virtual finish and merge its later requests back into the sorted queue.
  # Keep a continuously waiting lane's place even when its first peer
  # leaves. Only an initial protected charge has already moved the clock.
  let lane = ticket.lane
  let credit = if ticket.state == bsCharged and queue.turn == default(MonoTime): 0.0
               else: ticket.cost
  if lane != nil: lane.serviced[ticket.direction] = queue.turn
  var previous = ticket.previous
  var current = ticket.next
  queue.unlink(ticket)
  if lane == nil or credit <= 0: return
  lane.finish[ticket.direction] -= credit
  if current == nil: return
  # A single forward merge keeps FIFO within this lane, including barriers.
  let earliest = ticket.finish - credit
  while previous != nil and previous.state != bsCharged and previous.finish > earliest:
    previous = previous.previous
  while current != nil:
    let following = current.next
    if current.lane == lane:
      current.finish -= credit
      var successor = if previous == nil: queue.head else: previous.next
      while successor != current and successor.finish <= current.finish:
        previous = successor
        successor = previous.next
      if successor != current:
        queue.unlink(current)
        queue.insertAfter(previous, current)
      previous = current
    current = following

proc claim(fut: CpsVoidFuture): bool =
  when declared(tryClaimHandoff):
    fut.tryClaimHandoff()
  else:
    # Older CPS releases arbitrate the race in complete(). A cancellation
    # callback below also refunds a grant that lost that race.
    not fut.finished

proc advance(limiter: BandwidthLimiter, dir: Direction, changes: var BudgetChanges) =
  # Under the limiter lock. Charge one head and advance virtual service
  # only on a successful grant, not when selecting the next debtor.
  let queue = addr limiter.queues[dir]
  let bucket = addr limiter.buckets[dir]
  changes.oldTimer = move(queue.timer)
  bucket[].refill()
  if changes.oldTimer != nil: queue.turn = bucket.lastRefill
  var served: BandwidthLimiter
  while queue.head != nil:
    let ticket = queue.head
    if ticket.state == bsWaiting and ticket.ready.finished:
      # Cancellation can win before its callback takes the limiter lock.
      queue[].withdraw(ticket)
      ticket.state = bsReturned
      continue
    if bucket.rate > 0 and not ticket.ready.finished:
      if ticket.state == bsWaiting:
        bucket.tokens -= ticket.bytes.float
        ticket.state = bsCharged
      let delay = bucket[].debtSleepMs()
      if delay > 0:
        changes.nextTimer = cpsSleep(delay)
        changes.nextTimer.ensureShared()
        queue.timer = changes.nextTimer
        break
      if served != nil and ticket.lane != nil and ticket.lane != served:
        # A burst can already pay another lane. Wake the previous one
        # first so an equally backlogged single-peer transfer can requeue.
        changes.resume = true
        break
    if ticket.ready.claim():
      queue[].unlink(ticket)
      served = ticket.lane
      if served != nil: served.serviced[dir] = queue.turn
      queue.clock = max(queue.clock, ticket.finish)
      ticket.state = bsGranted
      changes.ready.add(ticket.ready)
    else:
      queue[].withdraw(ticket)
      if ticket.state == bsCharged and bucket.rate > 0:
        bucket.tokens = min(bucket.capacity, bucket.tokens + ticket.bytes.float)
      ticket.state = bsReturned

proc publish(changes: BudgetChanges, limiter: BandwidthLimiter, dir: Direction)

proc timerFired(limiter: BandwidthLimiter, dir: Direction, timer: CpsVoidFuture) =
  var changes: BudgetChanges
  withSpinLock(limiter.lock):
    if limiter.queues[dir].timer != timer: return
    limiter.advance(dir, changes)
  changes.publish(limiter, dir)

proc dispatch(changes: BudgetChanges, limiter: BandwidthLimiter, dir: Direction) =
  # Never run waiter callbacks while mutating the queue or holding its lock.
  if changes.oldTimer != nil and not changes.oldTimer.finished:
    changes.oldTimer.cancel()
  let timer = changes.nextTimer
  if timer != nil:
    timer.addCallback(proc() =
      if not timer.isCancelled: limiter.timerFired(dir, timer)
    )
  for fut in changes.ready:
    when declared(completeHandoff): fut.completeHandoff()
    else: fut.complete()

proc resumePaid(limiter: BandwidthLimiter, dir: Direction): BudgetChanges =
  withSpinLock(limiter.lock):
    # A callback may cancel, change the rate, or consume the entire balance.
    let queue = addr limiter.queues[dir]
    if queue.timer == nil and queue.head != nil: limiter.advance(dir, result)

proc schedulePaid(limiter: BandwidthLimiter, dir: Direction) =
  # On a worker the handoff above schedules the consumer asynchronously.
  # Yield only between paid grants, never poll an unpaid head.
  scheduleCallback(proc() = limiter.resumePaid(dir).publish(limiter, dir))

proc publish(changes: BudgetChanges, limiter: BandwidthLimiter, dir: Direction) =
  changes.dispatch(limiter, dir)
  var again = changes.resume
  while again:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      limiter.schedulePaid(dir)
      return
    let pending = limiter.resumePaid(dir)
    pending.dispatch(limiter, dir)
    again = pending.resume

proc refund*(ticket: BandwidthReservation) =
  ## Withdraw an unused reservation exactly once. A waiting owner wakes
  ## normally and must recheck its stream or command before transferring.
  if ticket == nil: return
  let limiter = ticket.limiter
  let dir = ticket.direction
  var changes: BudgetChanges
  if ticket.local != nil:
    # A child still waiting for its own limit must never reserve global
    # bandwidth. A cancellation can race promotion to the shared queue.
    var shared: BandwidthReservation
    withSpinLock(limiter.lock):
      if ticket.state == bsReturned: return
      ticket.state = bsReturned
      shared = ticket.shared
      if ticket.ready.claim(): changes.ready.add(ticket.ready)
    ticket.local.refund()
    shared.refund()
    changes.publish(limiter, dir)
    return
  withSpinLock(limiter.lock):
    if ticket.state == bsReturned: return
    let queue = addr limiter.queues[dir]
    let bucket = addr limiter.buckets[dir]
    let charged = ticket.state in {bsCharged, bsGranted} and
      ticket.generation == queue.generation and bucket.rate > 0
    if charged:
      bucket[].refill()
      bucket.tokens = min(bucket.capacity, bucket.tokens + ticket.bytes.float)
    if ticket.state in {bsWaiting, bsCharged}:
      queue[].withdraw(ticket)
      if ticket.ready.claim(): changes.ready.add(ticket.ready)
    let competing = ticket.state == bsCharged and ticket.lane != nil
    ticket.state = bsReturned
    if charged:
      limiter.advance(dir, changes)
      if competing: ticket.lane.serviced[dir] = queue.turn
  changes.publish(limiter, dir)

proc watchCancellation(ticket: BandwidthReservation) =
  ticket.ready.addCallback(proc() =
    if ticket.ready.isCancelled: ticket.refund()
  )

proc reserve(limiter: BandwidthLimiter, bytes: int, dir: Direction,
             keepGrant: bool, lane: BandwidthLimiter = nil): BandwidthReservation =
  if limiter == nil or bytes < 0: return nil
  var changes: BudgetChanges
  withSpinLock(limiter.lock):
    let bucket = addr limiter.buckets[dir]
    if bucket.rate <= 0: return nil
    let queue = addr limiter.queues[dir]
    let first = queue.head == nil
    let recent = lane.continuesTurn(queue, dir)
    if first and bucket[].consumeWithDebt(bytes) == 0:
      if recent:
        lane.finish[dir] += bytes.float / lane.weight.float
        queue.clock = max(queue.clock, lane.finish[dir])
      if keepGrant:
        result = BandwidthReservation(limiter: limiter, bytes: bytes, direction: dir,
          state: bsGranted, generation: queue.generation)
      return
    # Equal tags retain FIFO order. Only positive-cost weighted work can
    # pass a provisional debit, and each grant advances that lane's tag.
    var previous = queue.tail
    var finish = if previous == nil: queue.clock else: previous.finish
    var cost = 0.0
    if lane != nil:
      cost = bytes.float / lane.weight.float
      finish = (if recent: lane.finish[dir] else: max(lane.finish[dir], queue.clock)) + cost
      lane.finish[dir] = finish
      while previous != queue.head and previous.finish > finish:
        previous = previous.previous
    let promote = previous != nil and previous == queue.head and
      previous.lane != nil and lane != nil and cost > 0 and previous.finish > finish
    var resetTimer = first
    if promote:
      if bytes != previous.bytes:
        bucket[].refill()
        let delta = float(previous.bytes - bytes)
        if bucket.tokens + delta > -bucket.rate / 1000.0:
          # Already affordable out of the queued debit. Leave the old
          # timer and return an immediate grant, e.g. a 4-byte header.
          bucket.tokens -= bytes.float
          queue.clock = max(queue.clock, finish)
          lane.serviced[dir] = queue.turn
          if keepGrant:
            result = BandwidthReservation(limiter: limiter, bytes: bytes, direction: dir,
              state: bsGranted, generation: queue.generation)
          return
        # Transfer only the difference to avoid clipping previously paid
        # credit at burst capacity. Reuse an equal or earlier deadline.
        let oldDelay = bucket[].debtSleepMs()
        bucket.tokens += delta
        resetTimer = bucket[].debtSleepMs() < oldDelay
      previous.state = bsWaiting
      previous = nil
    let ready = newCpsVoidFuture()
    ready.ensureShared()
    ready.pinFutureRuntime()
    result = BandwidthReservation(limiter: limiter, bytes: bytes, direction: dir,
      ready: ready, generation: queue.generation, lane: lane, finish: finish, cost: cost,
      state: (if first or promote: bsCharged else: bsWaiting))
    queue[].insertAfter(previous, result)
    if first and not recent:
      # No active competition. Protect the initial charge even if a
      # higher priority source joins while it is being paid.
      queue.turn = default(MonoTime)
      queue.clock = finish
    if resetTimer: limiter.advance(dir, changes)
  result.watchCancellation()
  changes.publish(limiter, dir)

proc grantCombined(ticket: BandwidthReservation) =
  var changes: BudgetChanges
  withSpinLock(ticket.limiter.lock):
    if ticket.state != bsWaiting: return
    if ticket.ready.claim():
      ticket.state = bsGranted
      changes.ready.add(ticket.ready)
  if changes.ready.len == 0: ticket.refund()
  else: changes.publish(ticket.limiter, ticket.direction)

proc requestShared(ticket: BandwidthReservation) =
  let lane = ticket.limiter
  withSpinLock(lane.lock):
    if ticket.state != bsWaiting: return
  let shared = lane.parent.reserve(ticket.bytes, ticket.direction, true, lane)
  var withdrawn = false
  withSpinLock(lane.lock):
    withdrawn = ticket.state == bsReturned
    if not withdrawn: ticket.shared = shared
  if withdrawn: shared.refund()
  elif shared == nil or shared.ready == nil: ticket.grantCombined()
  else: shared.ready.addCallback(proc() = ticket.grantCombined())

proc reserveBandwidth*(limiter: BandwidthLimiter, bytes: int,
                       dir: Direction): BandwidthReservation =
  ## Reserve a framed transfer that can still be cancelled before I/O.
  ## Wait for its budget, then either transfer the bytes or refund it.
  ## An unlimited direction returns nil, accepted by both operations.
  let local = limiter.reserve(bytes, dir, true)
  if limiter == nil or limiter.parent == nil: return local
  if local == nil: return limiter.parent.reserve(bytes, dir, true, limiter)
  # A locally queued frame reaches the shared budget only after its local
  # grant. A global cap may have been enabled while it waited.
  if local.ready == nil and not limiter.parent.isLimited(dir): return local
  let ready = newCpsVoidFuture()
  ready.ensureShared()
  ready.pinFutureRuntime()
  let combined = BandwidthReservation(limiter: limiter, bytes: bytes,
    direction: dir, local: local, ready: ready, state: bsWaiting)
  combined.watchCancellation()
  if local.ready == nil: combined.requestShared()
  else: local.ready.addCallback(proc() = combined.requestShared())
  combined

proc waitForBudget*(ticket: BandwidthReservation): CpsVoidFuture =
  ## Wait for this transfer's turn. A refunded ticket also wakes its owner.
  if ticket == nil or ticket.ready == nil: completedVoidFuture()
  else: ticket.ready

proc refund*(limiter: BandwidthLimiter, bytes: int, dir: Direction) =
  ## Return unused bytes to a bucket and advance its waiting head.
  if limiter == nil or bytes <= 0: return
  if limiter.parent != nil: limiter.parent.refund(bytes, dir)
  var changes: BudgetChanges
  withSpinLock(limiter.lock):
    let bucket = addr limiter.buckets[dir]
    if bucket.rate <= 0: return
    bucket.tokens = min(bucket.capacity, bucket.tokens + bytes.float)
    if limiter.queues[dir].head != nil: limiter.advance(dir, changes)
  changes.publish(limiter, dir)

proc waitForBudget*(limiter: BandwidthLimiter, dir: Direction): CpsVoidFuture =
  ## Wait for earlier charges without deducting any new bytes.
  if limiter != nil and limiter.parent != nil:
    return limiter.reserveBandwidth(0, dir).waitForBudget()
  limiter.reserve(0, dir, false).waitForBudget()

proc consume*(limiter: BandwidthLimiter, bytes: int, dir: Direction): CpsVoidFuture =
  ## Consume bytes in arrival order. Cancelling a pending wait withdraws
  ## that charge, without delaying unrelated consumers.
  if limiter != nil and limiter.parent != nil:
    return limiter.reserveBandwidth(bytes, dir).waitForBudget()
  limiter.reserve(bytes, dir, false).waitForBudget()

proc updateLimits*(limiter: BandwidthLimiter, uploadBps: int = 0,
                   downloadBps: int = 0, percent: int = 0) =
  ## Update rate limits at runtime. Zero preserves a setting and -1 disables
  ## a direction. A live rate change preserves existing credit or debt.
  var changes: array[Direction, BudgetChanges]
  withSpinLock(limiter.lock):
    let pct = if percent > 0: clamp(percent, 1, 100) else: limiter.percent
    for (dir, requested) in [(Upload, uploadBps), (Download, downloadBps)]:
      let bucket = addr limiter.buckets[dir]
      let bps = if requested == 0: bucket.baseBps else: max(requested, 0)
      if bps == bucket.baseBps and pct == limiter.percent: continue
      var replacement = initTokenBucket(bps, pct)
      if bps == 0:
        # A previous grant cannot credit a later, newly enabled bucket.
        inc limiter.queues[dir].generation
      elif bucket.rate > 0:
        bucket[].refill()
        replacement.tokens = min(replacement.capacity, bucket.tokens)
        replacement.lastRefill = bucket.lastRefill
      bucket[] = replacement
      if limiter.queues[dir].head != nil: limiter.advance(dir, changes[dir])
    limiter.percent = pct
  for dir in Direction: changes[dir].publish(limiter, dir)
