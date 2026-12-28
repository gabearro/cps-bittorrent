## Local caps, fair scheduling and cancellation at both levels.
import cps/[runtime, eventloop]
import cps/bittorrent/ratelimit
import std/[math, importutils, monotimes]

proc run(f: CpsVoidFuture) =
  runCps(f)
  f.read()

block unlimitedParent:
  let shared = newBandwidthLimiter()
  let transfer = newTransferLimiter(shared, 2500, 1000)
  doAssert transfer.effectiveRate(Upload) == 2500
  doAssert transfer.effectiveRate(Download) == 1000
  shared.updateLimits(2000, 0, 50)
  doAssert transfer.effectiveRate(Upload) == 1000
  transfer.updateLimits(-1, -1)
  doAssert transfer.effectiveRate(Download) == 0
  doAssert transfer.reserveBandwidth(123, Download) == nil

block enableSharedDuringLocalWait:
  # Freeze refills and return old reservations to drive each handoff.
  # A previously unlimited parent can become busy before local admission.
  const size = 1024
  for d in Direction:
    for room in [0, size]:
      let root = newBandwidthLimiter(percent = 100)
      let child = newTransferLimiter(root, 1, 1)
      child.buckets[d].lastRefill = high(MonoTime)
      let local = child.reserveBandwidth(MinBurstBytes, d)
      let first = child.reserveBandwidth(size, d)
      let next = child.reserveBandwidth(size, d)
      doAssert not first.waitForBudget().finished and not next.waitForBudget().finished
      root.updateLimits(uploadBps = 1, downloadBps = 1)
      root.buckets[d].lastRefill = high(MonoTime)
      let busy = newTransferLimiter(root).reserveBandwidth(MinBurstBytes - room, d)
      doAssert busy.waitForBudget().finished
      local.refund()
      doAssert first.waitForBudget().finished == (room == size)
      doAssert not next.waitForBudget().finished
      if room == 0: first.waitForBudget().cancel()
      first.refund()
      first.refund()
      doAssert next.waitForBudget().finished == (room == size)
      busy.refund()
      doAssert next.waitForBudget().finished
      for limiter in [root, child]:
        doAssert limiter.buckets[d].tokens == (MinBurstBytes - size).float
      next.refund()
      for limiter in [root, child]:
        doAssert limiter.buckets[d].tokens == MinBurstBytes.float
        doAssert not limiter.hasBandwidthWaiters(d)
  echo "PASS: local waiters respect newly enabled shared limits and refund each charge once"

block admissionAndRefund:
  let root = newBandwidthLimiter(1, 1, 100)
  let a = newTransferLimiter(root, 1, 1)
  let other = newTransferLimiter(root)
  let first = a.reserveBandwidth(MinBurstBytes, Download)
  first.waitForBudget().run()
  let delayed = a.reserveBandwidth(2048, Download)
  let free = other.reserveBandwidth(1024, Download)
  doAssert not free.waitForBudget().finished and not delayed.waitForBudget().finished
  root.refund(1024, Download)
  free.waitForBudget().run()
  doAssert not delayed.waitForBudget().finished
  delayed.refund()
  delayed.refund()
  delayed.waitForBudget().run()
  doAssert root.buckets[Download].tokens < 1
  first.refund()
  first.refund()
  doAssert a.buckets[Download].tokens == MinBurstBytes.float
  doAssert root.buckets[Download].tokens == MinBurstBytes.float

block waitingForGlobal:
  let root = newBandwidthLimiter(1, 1, 100)
  let child = newTransferLimiter(root, 1, 1)
  root.consume(MinBurstBytes, Upload).run()
  let held = child.reserveBandwidth(2048, Upload)
  doAssert not held.waitForBudget().finished
  doAssert child.buckets[Upload].tokens == (MinBurstBytes - 2048).float
  held.waitForBudget().cancel()
  doAssert held.waitForBudget().isCancelled
  doAssert child.buckets[Upload].tokens == MinBurstBytes.float
  doAssert root.buckets[Upload].tokens >= 0 and root.buckets[Upload].tokens < 1
  let next = child.reserveBandwidth(2048, Upload)
  root.updateLimits(uploadBps = -1)
  next.waitForBudget().run()
  next.refund()
  doAssert child.buckets[Upload].tokens == MinBurstBytes.float

block contention:
  let root = newBandwidthLimiter(1, 1, 100)
  let low = newTransferLimiter(root)
  let high = newTransferLimiter(root)
  high.setTransferWeight(4)
  root.consume(MinBurstBytes, Download).run()
  let first = low.reserveBandwidth(1024, Download)
  let second = low.reserveBandwidth(1024, Download)
  var priority: seq[BandwidthReservation]
  for i in 0..<6: priority.add(high.reserveBandwidth(1024, Download))
  root.refund(1024, Download)
  first.waitForBudget().run() # A new priority never preempts the head.
  for i in 0..<3:
    doAssert not second.waitForBudget().finished
    root.refund(1024, Download)
    priority[i].waitForBudget().run()
  root.refund(1024, Download)
  second.waitForBudget().run() # Continuous high priority cannot starve this flow.
  doAssert not priority[3].waitForBudget().finished
  root.updateLimits(downloadBps = -1)
  for ticket in priority: ticket.waitForBudget().run()

block withdrawnService:
  let root = newBandwidthLimiter(1, 1, 100)
  let a = newTransferLimiter(root)
  let b = newTransferLimiter(root)
  root.consume(MinBurstBytes, Download).run()
  let head = root.reserveBandwidth(1024, Download)
  var pending: seq[BandwidthReservation]
  for i in 0 ..< 100: pending.add(a.reserveBandwidth(1024, Download))
  for ticket in pending: ticket.refund()
  let resumed = a.reserveBandwidth(1024, Download)
  let other = b.reserveBandwidth(1024, Download)
  root.refund(2048, Download)
  doAssert head.waitForBudget().finished
  doAssert resumed.waitForBudget().finished and not other.waitForBudget().finished
  root.refund(1024, Download)
  doAssert other.waitForBudget().finished

block middleWithdrawal:
  # A later reservation already in the queue must also recover its position.
  let root = newBandwidthLimiter(1, 1, 100)
  let a = newTransferLimiter(root)
  let b = newTransferLimiter(root)
  root.consume(MinBurstBytes, Upload).run()
  let first = a.reserveBandwidth(1024, Upload)
  let cancelled = a.reserveBandwidth(8192, Upload)
  let second = a.reserveBandwidth(1024, Upload)
  let other = b.reserveBandwidth(2048, Upload)
  cancelled.waitForBudget().cancel()
  root.refund(2048, Upload)
  doAssert first.waitForBudget().finished and second.waitForBudget().finished
  doAssert not other.waitForBudget().finished
  root.refund(2048, Upload)
  doAssert other.waitForBudget().finished

block interleavedWithdrawal:
  let root = newBandwidthLimiter(1, 1, 100)
  let a = newTransferLimiter(root, weight = 2)
  let b = newTransferLimiter(root)
  root.consume(MinBurstBytes, Download).run()
  let head = root.reserveBandwidth(1024, Download)
  let dropped = a.reserveBandwidth(4096, Download)
  let b0 = b.reserveBandwidth(1024, Download)
  let a0 = a.reserveBandwidth(1536, Download)
  let b1 = b.reserveBandwidth(512, Download)
  let a1 = a.reserveBandwidth(1024, Download)
  let b2 = b.reserveBandwidth(1024, Download)
  let a2 = a.reserveBandwidth(2048, Download)
  # Prior tags reflect the weight in effect at the time of reservation.
  a.setTransferWeight(1)
  dropped.refund()
  let order = [head, a0, b0, a1, b1, a2, b2]
  let bytes = [1024, 1536, 1024, 1024, 512, 2048, 1024]
  for i, ticket in order:
    doAssert not ticket.waitForBudget().finished
    root.refund(bytes[i], Download)
    doAssert ticket.waitForBudget().finished

echo "PASS: per-torrent limits, weighted sharing and cancellation on either budget"

type Reader = object
  lane: int
  header: bool
  ticket: BandwidthReservation

proc saturated(weights, peers: openArray[int], split, churn: bool): seq[int] =
  # Pay exactly one outstanding debit at a time instead of sleeping. A
  # reader only requests the next header or payload after receiving its grant.
  let root = newBandwidthLimiter(downloadBps = 1, percent = 100)
  root.consume(MinBurstBytes, Download).run()
  var lanes: seq[BandwidthLimiter]
  var readers: seq[Reader]
  result = newSeq[int](weights.len)
  template issue(r: untyped) =
    let size = if r.header: 4 elif split: MinBurstBytes + 9 else: MinBurstBytes
    r.ticket = lanes[r.lane].reserveBandwidth(size, Download)
  for i, weight in weights:
    lanes.add(newTransferLimiter(root, weight = weight))
    for j in 0 ..< peers[i]:
      var r = Reader(lane: i, header: split)
      issue(r)
      readers.add(r)
  var blocks = 0
  var steps = 0
  while blocks < 340:
    inc steps
    doAssert steps < 4000
    if churn and steps mod 13 == 4:
      let victim = steps mod readers.len
      let old = readers[victim].ticket
      if not old.waitForBudget().finished:
        old.waitForBudget().cancel()
        old.refund()
        issue(readers[victim])
    var progress = false
    for r in readers.mitems:
      if r.ticket.waitForBudget().finished:
        progress = true
        if not r.header:
          inc blocks
          inc result[r.lane]
        if split: r.header = not r.header
        issue(r)
    if not progress:
      let due = int(ceil(-root.buckets[Download].tokens))
      doAssert due > 0
      root.refund(due, Download)
  for r in readers: r.ticket.refund()
  doAssert root.buckets[Download].tokens in 0.0 .. 2.0

block shares:
  for split in [false, true]:
    for peers in [[1, 1], [1, 8], [8, 1]]:
      let counts = saturated([12, 4], peers, split, false)
      doAssert abs(counts[0] - 255) <= 1 and abs(counts[1] - 85) <= 1, $counts
    for peers in [[1, 1, 1], [1, 5, 11], [11, 1, 1]]:
      let counts = saturated([12, 4, 1], peers, split, false)
      for i, target in [240, 80, 20]: doAssert abs(counts[i] - target) <= 1, $counts
  let churn = saturated([12, 4, 1], [1, 5, 11], true, true)
  doAssert abs(churn[0] - 240) <= 1 and abs(churn[1] - 80) <= 1 and
           abs(churn[2] - 20) <= 1, $churn
  echo "PASS: weighted block and split-frame shares survive peer skew and withdrawals"

block normalizedTurns:
  let root = newBandwidthLimiter(uploadBps = 1, percent = 100)
  let a = newTransferLimiter(root, weight = 3)
  let b = newTransferLimiter(root, weight = 1)
  root.consume(MinBurstBytes, Upload).run()
  var big = a.reserveBandwidth(12288, Upload)
  var small = b.reserveBandwidth(4096, Upload)
  for turn in 0 ..< 20:
    root.refund(12288, Upload)
    doAssert big.waitForBudget().finished and not small.waitForBudget().finished
    big = a.reserveBandwidth(12288, Upload)
    root.refund(4096, Upload)
    doAssert small.waitForBudget().finished and not big.waitForBudget().finished
    small = b.reserveBandwidth(4096, Upload)
  small.refund()
  big.refund()
  echo "PASS: requests of equal normalized size alternate without starvation"

block creditAndTimer:
  privateAccess(BandwidthLimiter)
  let root = newBandwidthLimiter(downloadBps = 1, percent = 100)
  privateAccess(typeof(root.queues[Download]))
  let low = newTransferLimiter(root)
  let high = newTransferLimiter(root, weight = 4)
  root.consume(MinBurstBytes, Download).run()
  let first = low.reserveBandwidth(16384, Download)
  let next = low.reserveBandwidth(16384, Download)
  let priority = high.reserveBandwidth(16384, Download)
  root.refund(16384, Download)
  doAssert first.waitForBudget().finished
  root.refund(16384, Download)
  doAssert priority.waitForBudget().finished
  root.refund(4096, Download)
  let timer = root.queues[Download].timer
  let replacement = high.reserveBandwidth(16384, Download)
  doAssert timer != nil and root.queues[Download].timer == timer
  doAssert root.buckets[Download].tokens in -12288.0 .. -12287.0
  replacement.refund()
  doAssert not next.waitForBudget().finished
  let second = root.queues[Download].timer
  let header = high.reserveBandwidth(4, Download)
  doAssert header.waitForBudget().finished and root.queues[Download].timer == second
  doAssert root.buckets[Download].tokens in -12292.0 .. -12291.0
  header.refund()
  header.refund()
  doAssert root.buckets[Download].tokens in -12288.0 .. -12287.0
  let larger = high.reserveBandwidth(32768, Download)
  doAssert root.buckets[Download].tokens in -28672.0 .. -28671.0
  next.refund()
  doAssert root.buckets[Download].tokens in -28672.0 .. -28671.0
  larger.waitForBudget().cancel()
  doAssert root.buckets[Download].tokens in 4096.0 .. 4097.0
  doAssert root.queues[Download].timer == nil
  echo "PASS: reassignment conserves partial payments, reuses timers and refunds once"

block idleLane:
  let root = newBandwidthLimiter(downloadBps = 1, percent = 100)
  let idle = newTransferLimiter(root)
  let active = newTransferLimiter(root)
  root.consume(MinBurstBytes, Download).run()
  let first = idle.reserveBandwidth(4096, Download)
  var current = active.reserveBandwidth(4096, Download)
  root.refund(4096, Download)
  doAssert first.waitForBudget().finished
  for i in 0 ..< 80:
    root.refund(4096, Download)
    doAssert current.waitForBudget().finished
    current = active.reserveBandwidth(4096, Download)
  var returning = idle.reserveBandwidth(4096, Download)
  for i in 0 ..< 8:
    root.refund(4096, Download)
    doAssert current.waitForBudget().finished and not returning.waitForBudget().finished
    current = active.reserveBandwidth(4096, Download)
    root.refund(4096, Download)
    doAssert returning.waitForBudget().finished and not current.waitForBudget().finished
    returning = idle.reserveBandwidth(4096, Download)
  current.refund()
  returning.refund()
  echo "PASS: a rejoining lane cannot claim service from its idle period"

block paidBurst:
  # Enough tokens for multiple grants. A just-woken single consumer must
  # be able to request its next frame before another lane uses all of them.
  let root = newBandwidthLimiter(uploadBps = 1, percent = 100)
  let low = newTransferLimiter(root)
  let high = newTransferLimiter(root, weight = 4)
  root.consume(MinBurstBytes, Upload).run()
  let first = low.reserveBandwidth(1024, Upload)
  let second = low.reserveBandwidth(1024, Upload)
  let priority = high.reserveBandwidth(1024, Upload)
  var repeated: BandwidthReservation
  priority.waitForBudget().addCallback(proc() =
    repeated = high.reserveBandwidth(1024, Upload))
  root.refund(3072, Upload)
  doAssert first.waitForBudget().finished and priority.waitForBudget().finished
  doAssert repeated != nil and repeated.waitForBudget().finished
  doAssert not second.waitForBudget().finished
  root.refund(1024, Upload)
  doAssert second.waitForBudget().finished
  echo "PASS: a burst gives an awakened transfer its next weighted turn"
