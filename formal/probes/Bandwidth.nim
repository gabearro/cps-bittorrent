## Reserve against the actual limiter. Freeze only its monotonic clock.
## Never run an event-loop tick. Refunds drive all progress synchronously.
import std/[strutils, monotimes, times]
proc getMonoTime(): MonoTime = default(MonoTime) + initDuration(days = 1)
include cps/bittorrent/ratelimit

proc setLimit(root: BandwidthLimiter, d: Direction, rate: int) =
  if d == Upload: root.updateLimits(uploadBps = rate)
  else: root.updateLimits(downloadBps = rate)

proc status(t: BandwidthReservation): char =
  if t == nil: return '-'
  let ready = t.waitForBudget()
  if ready.isCancelled: 'x'
  elif ready.finished: 'r'
  else: 'w'

proc balance(l: BandwidthLimiter, d: Direction): string =
  let bucket = l.buckets[d]
  if bucket.rate == 0: "-" else: $int(bucket.tokens)

proc budget(words: seq[string], d: Direction): string =
  let root = newBandwidthLimiter(percent = 100)
  let child = newTransferLimiter(root, uploadBps = 1, downloadBps = 1)
  let free = parseInt(words[2])
  let size = parseInt(words[3])
  let local = child.reserveBandwidth(MinBurstBytes - free, d)
  var shared, frame: BandwidthReservation
  for i in 4 ..< words.len:
    let op = words[i]
    case op
    of "ask": frame = child.reserveBandwidth(size, d)
    of "local": local.refund()
    of "global": shared.refund()
    of "off": root.setLimit(d, -1)
    of "rate": root.setLimit(d, 2)
    of "refund": frame.refund()
    of "cancel": frame.waitForBudget().cancel()
    else:
      doAssert op.startsWith("cap")
      root.setLimit(d, 1)
      shared = root.reserveBandwidth(MinBurstBytes - parseInt(op[3..^1]), d)
    result.add(frame.status())
  # Discard any uncompleted frame to expose unspent credit without
  # depending on whether a waiting debit is represented as negative debt.
  if frame.status() == 'w': frame.refund()
  result.add(" local=" & child.balance(d) & " shared=" & root.balance(d))
  frame.refund()
  shared.refund()
  local.refund()

proc shares(words: seq[string], d: Direction): string =
  const unit = 128
  let root = newBandwidthLimiter(1, 1, 100)
  let lanes = [newTransferLimiter(root, weight = parseInt(words[2])),
               newTransferLimiter(root, weight = parseInt(words[3]))]
  let pay = parseInt(words[4])
  let first = parseInt(words[5])
  let drop = parseInt(words[6])
  discard root.consume(MinBurstBytes, d)
  # A direct request owns the protected initial debit. Both weighted
  # transfers compete from the same service point behind this barrier.
  let anchor = root.reserveBandwidth(unit, d)
  var requests: array[2, seq[BandwidthReservation]]
  for lane in [first, 1 - first]:
    for i in 0 .. pay: requests[lane].add(lanes[lane].reserveBandwidth(unit, d))
  if drop >= 0:
    requests[drop][1].waitForBudget().cancel()
    requests[drop].delete(1)
  root.refund((pay + 1) * unit, d)
  result.add(anchor.status())
  for lane in requests:
    result.add(' ')
    for t in lane: result.add(t.status())
  for lane in requests:
    for t in lane: t.refund()
  anchor.refund()

discard getEventLoop()
for line in stdin.lines:
  let words = line.splitWhitespace()
  let d = if words[0] == "up": Upload else: Download
  if words[1] == "budget": echo budget(words, d)
  else: echo shares(words, d)
