## Test that the CPS-based bandwidth limiter actually mutates the shared bucket.
## This verifies that consumeWithDebt's `var TokenBucket` parameter works
## correctly when called from within a CPS proc (through env.limiter.buckets[dir]).

import std/[monotimes, times]
import cps/runtime
import cps/transform
import cps/eventloop
import cps/bittorrent/ratelimit

proc runChecked(future: CpsVoidFuture) =
  runCps(future)
  future.read()

# ============================================================
# Test 1: consume modifies the shared bucket through CPS
# ============================================================

block test_cps_consume_mutates_bucket:
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)
  # capacity = clamp(100000 * 0.25, 16384, 4MiB) = 25000
  let initialTokens = limiter.buckets[Download].tokens
  assert initialTokens == 25000.0,
    "initial tokens: " & $initialTokens

  proc drainBucket(): CpsVoidFuture {.cps.} =
    await limiter.consume(25000, Download)

  runChecked(drainBucket())

  let afterTokens = limiter.buckets[Download].tokens
  assert afterTokens <= 100.0,
    "FAIL: tokens should be ~0 after consume(25000), got " & $afterTokens &
    " — consume did NOT mutate the shared bucket!"
  echo "PASS: CPS consume mutates shared bucket (tokens: " & $afterTokens & ")"

# ============================================================
# Test 2: consume goes into debt through CPS
# ============================================================

proc checkDebtRepayment(before, after: TokenBucket, charge: int) =
  # A late timer legitimately earns more credit. Use the actual refill
  # interval and account for the burst cap both before and after the charge.
  let seconds = (after.lastRefill - before.lastRefill).inNanoseconds.float / 1e9
  let credit = before.tokens + seconds * before.rate
  let minimum = min(before.capacity, credit) - charge.float
  let maximum = min(before.capacity, credit - charge.float)
  assert after.tokens >= minimum - 0.001 and after.tokens <= maximum + 0.001,
    "unexpected token balance after charge: " & $after.tokens
  assert after.debtSleepMs() == 0, "consume returned with unpaid debt"

block test_cps_consume_debt:
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)

  var drained: TokenBucket
  proc goIntoDebt(): CpsVoidFuture {.cps.} =
    await limiter.consume(25000, Download)
    drained = limiter.buckets[Download]
    await limiter.consume(10000, Download)

  runChecked(goIntoDebt())

  let after = limiter.buckets[Download]
  checkDebtRepayment(drained, after, 10000)
  echo "PASS: CPS consume creates debt correctly (tokens: " & $after.tokens & ")"

# ============================================================
# Test 3: multiple CPS procs share the same bucket
# ============================================================

block test_cps_shared_limiter:
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)

  proc consumer1(): CpsVoidFuture {.cps.} =
    await limiter.consume(15000, Download)

  proc consumer2(): CpsVoidFuture {.cps.} =
    await limiter.consume(15000, Download)

  runChecked(consumer1())
  let after1 = limiter.buckets[Download]
  assert after1.tokens == 10000.0

  runChecked(consumer2())
  let after2 = limiter.buckets[Download]
  checkDebtRepayment(after1, after2, 15000)
  echo "PASS: CPS shared limiter works across procs (after1: " & $after1.tokens &
    ", after2: " & $after2.tokens & ")"

# ============================================================
# Test 4: waitForBudget blocks when in debt
# ============================================================

block test_cps_waitForBudget:
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)
  limiter.buckets[Download].tokens = -5000.0

  proc waitAndCheck(): CpsVoidFuture {.cps.} =
    await limiter.waitForBudget(Download)

  let start = getMonoTime()
  runChecked(waitAndCheck())
  let elapsed = (getMonoTime() - start).inMilliseconds

  # With -5000 debt at 100000 rate, wait should be ~50ms
  assert elapsed >= 30,
    "FAIL: waitForBudget should have waited ~50ms, only waited " & $elapsed & "ms"
  echo "PASS: waitForBudget blocks when in debt (waited " & $elapsed & "ms)"

# ============================================================
# Test 5: consume() repays large debt across multiple sleep intervals
# ============================================================

block test_cps_consume_large_debt_waits_full_duration:
  ## Regression test: consume() must continue waiting when debt requires
  ## more than MaxSleepMs (1s). A single capped sleep is insufficient.
  let limiter = newBandwidthLimiter(downloadBps = 50_000, percent = 100)

  proc oneBigConsume(): CpsVoidFuture {.cps.} =
    # Initial burst is MinBurstBytes (16 KiB) at this rate.
    # Consuming 80 KiB creates ~63.6 KiB debt => ~1.27s wait.
    await limiter.consume(80_000, Download)

  let start = getMonoTime()
  runChecked(oneBigConsume())
  let elapsedMs = (getMonoTime() - start).inMilliseconds

  assert elapsedMs >= 1150,
    "FAIL: large-debt consume returned too early (" & $elapsedMs & "ms)"
  assert elapsedMs <= 3000,
    "FAIL: large-debt consume waited unexpectedly long (" & $elapsedMs & "ms)"
  echo "PASS: consume waits for full large-debt repayment (" & $elapsedMs & "ms)"

# ============================================================
# Test 6: unlimited limiter is a no-op
# ============================================================

block test_cps_unlimited:
  let limiter = newBandwidthLimiter(downloadBps = 0, percent = 80)

  proc consumeUnlimited(): CpsVoidFuture {.cps.} =
    await limiter.consume(1_000_000, Download)

  let start = getMonoTime()
  runChecked(consumeUnlimited())
  let elapsed = (getMonoTime() - start).inMilliseconds

  assert elapsed < 5,
    "FAIL: unlimited consume should be instant, took " & $elapsed & "ms"
  echo "PASS: unlimited limiter is no-op"

# ============================================================
# Test 7: measure actual throughput with rate limit
# ============================================================

block test_throughput:
  let rateBps = 200_000  # 200 KB/s
  let limiter = newBandwidthLimiter(downloadBps = rateBps, percent = 100)
  var totalBytes = 0
  let blockSize = 16384

  proc downloadLoop(): CpsVoidFuture {.cps.} =
    var i = 0
    while i < 30:
      await limiter.waitForBudget(Download)
      await limiter.consume(blockSize, Download)
      totalBytes += blockSize
      i += 1

  let start = getMonoTime()
  runChecked(downloadLoop())
  let elapsed = (getMonoTime() - start).inMilliseconds.float / 1000.0

  let actualRate = float(totalBytes) / elapsed
  let expectedRate = float(rateBps)

  let ratio = actualRate / expectedRate
  echo "  Rate limit: " & $rateBps & " B/s"
  echo "  Transferred: " & $totalBytes & " bytes in " & $elapsed & "s"
  echo "  Actual rate: " & $(int(actualRate)) & " B/s"
  echo "  Ratio (actual/expected): " & $ratio
  assert ratio < 2.0,
    "FAIL: actual rate " & $int(actualRate) &
    " is more than 2x the limit " & $rateBps
  assert ratio > 0.3,
    "FAIL: actual rate " & $int(actualRate) &
    " is less than 30% of the limit " & $rateBps
  echo "PASS: throughput is within expected range"

# ============================================================
# Test 8: high-rate throughput (100 MiB/s) — verifies no
# artificial ceiling from sleep rounding at high rates
# ============================================================

block test_high_rate_throughput:
  let rateBps = 100 * 1024 * 1024  # 100 MiB/s
  let limiter = newBandwidthLimiter(downloadBps = rateBps, percent = 80)
  var totalBytes = 0
  let blockSize = 16384

  proc downloadLoop(): CpsVoidFuture {.cps.} =
    var i = 0
    while i < 500:
      await limiter.waitForBudget(Download)
      await limiter.consume(blockSize, Download)
      totalBytes += blockSize
      i += 1

  let start = getMonoTime()
  runChecked(downloadLoop())
  let elapsed = (getMonoTime() - start).inMilliseconds.float / 1000.0
  let effectiveRate = float(rateBps) * 0.80
  let actualRate = float(totalBytes) / elapsed
  let ratio = actualRate / effectiveRate

  echo "  Rate limit: " & $rateBps & " B/s (80% = " & $int(effectiveRate) & " B/s)"
  echo "  Transferred: " & $totalBytes & " bytes in " & $elapsed & "s"
  echo "  Actual rate: " & $(int(actualRate)) & " B/s (" &
    $(int(actualRate.float / (1024*1024))) & " MiB/s)"
  echo "  Ratio (actual/effective): " & $ratio
  # Must exceed 50% of effective rate — old code hit ~19% due to 1ms sleep floor
  assert ratio > 0.5,
    "FAIL: actual rate " & $int(actualRate) & " B/s is less than 50% of effective " &
    $int(effectiveRate) & " B/s — sleep rounding still capping throughput"
  assert ratio < 5.0,
    "FAIL: actual rate " & $int(actualRate) & " B/s is more than 5x effective rate"
  echo "PASS: high-rate throughput within expected range"

# ============================================================
# Test 9: pre-consume + refund pattern
# ============================================================

block test_preconsume_refund:
  ## Refunding the unused portion should leave exactly the actual charge.
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)
  let initialTokens = limiter.buckets[Download].tokens
  let estimate = 16397  # BlockSize + 13
  let actualBytes = 5  # e.g., a small control message

  proc preConsumeAndRefund(): CpsVoidFuture {.cps.} =
    await limiter.consume(estimate, Download)
    limiter.refund(estimate - actualBytes, Download)

  runChecked(preConsumeAndRefund())

  # With no waiters the refund changes the balance without a clock refill.
  let netDeducted = initialTokens - limiter.buckets[Download].tokens
  doAssert netDeducted == actualBytes.float, "incorrect charge: " & $netDeducted
  echo "PASS: pre-consume + refund nets to actual bytes (deducted: " &
    $netDeducted & ")"

# ============================================================
# Test 10: pre-consume with underestimate charges extra
# ============================================================

block test_preconsume_underestimate:
  ## When actual bytes exceed the estimate, the extra is consumed.
  let limiter = newBandwidthLimiter(downloadBps = 100_000, percent = 100)
  let initialTokens = limiter.buckets[Download].tokens
  let estimate = 16397
  let actualBytes = 20000  # Larger than estimate (e.g., bitfield)

  var firstRefill: MonoTime
  proc preConsumeUnderestimate(): CpsVoidFuture {.cps.} =
    await limiter.consume(estimate, Download)
    firstRefill = limiter.buckets[Download].lastRefill
    doAssert limiter.buckets[Download].tokens == initialTokens - estimate.float
    let diff: int = estimate - actualBytes
    if diff > 0:
      limiter.refund(diff, Download)
    elif diff < 0:
      await limiter.consume(-diff, Download)

  runChecked(preConsumeUnderestimate())

  # The second debit refills first, even if the scheduler was preempted.
  let bucket = limiter.buckets[Download]
  let elapsedNs = (bucket.lastRefill - firstRefill).inNanoseconds
  let refill = min(estimate.float, elapsedNs.float / 1_000_000_000.0 * bucket.rate)
  let netDeducted = initialTokens + refill - bucket.tokens
  doAssert abs(netDeducted - actualBytes.float) < 0.00001,
    "incorrect charge: " & $netDeducted
  echo "PASS: pre-consume underestimate charges extra (deducted: " &
    $netDeducted & ")"

echo ""
echo "All CPS rate limiter integration tests passed!"
