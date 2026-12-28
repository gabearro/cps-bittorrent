## nim c -r -d:release --mm:atomicArc -d:useMalloc benchmarks/unchoke.nim
## benchmarks/unchoke $(seq 1 64)
##
## Each optional positive trial number shuffles arrival order in the
## varied, silent and sparse cases, changes picks and varies the drop onset.
## Timing is only measured in the default (unshuffled) run.
##
## Replays real upload decisions and drains real command channels. Only the
## payload counters are simulated. A work-conserving, max-min fair uplink
## shares a fixed capacity among requesting, unchoked receivers each second.
## Follow the client's normal and accelerated decision timers. No sockets,
## disk I/O, transport startup or packet loss.
import cps/private/xorshift

# Shadow the time-seeded btRand for this include only. Use the same generator
# and reservoir sampling as the client so optimistic picks are reproducible.
var trialRng {.threadvar.}: XorShift32
proc btRand(bound: int): int = trialRng.rand(bound)

include cps/bittorrent/client

const
  UnchokeSeed {.intdefine.} = 0x5EED
  NormalInterval = UnchokeIntervalMs div 1000
  Start = 1000.0
  KiB = 1024

type
  Scenario = enum
    slow, varied, limited, silent, sparse, changing, reciprocal, churn
  Swarm = object
    tc: TorrentClient
    peers: seq[PeerConn]
    now: float
    scenario: Scenario
    demands: seq[int]
    byDemand: seq[int]
    advertised: seq[bool]
    untilDecision: int

proc interval(tc: TorrentClient): int =
  when compiles(tc.uploadCheckSoon):
    static: doAssert UploadProbeMs mod 1000 == 0
    if tc.uploadCheckSoon: return UploadProbeMs div 1000
  NormalInterval

proc demand(s: Scenario, i: int): int =
  # Receiver limits in KiB/s. Some peers remain interested without requesting.
  case s
  of slow: 96
  of varied: [64, 128, 384, 512, 96, 1536, 256, 1024][i mod 8]
  of silent: (if i < 20: 0 else: 256)
  of sparse: (if i < 28: 0 else: 256)
  of changing: 320
  of limited, reciprocal, churn: 256

proc drain(s: var Swarm): int =
  # Every accepted state change should emit exactly one command per peer.
  for i, p in s.peers:
    let msg = p.commands.tryRecv()
    doAssert msg.isSome == (p.amChoking != s.advertised[i])
    if msg.isSome:
      doAssert msg.unsafeGet.id == (if p.amChoking: msgChoke else: msgUnchoke)
      doAssert p.commands.len == 0
      s.advertised[i] = p.amChoking
      inc result

proc fixture(trial: int, kind: Scenario, slots, count: int, policy = uspReciprocal,
             limitKiB = 0): Swarm =
  let info = TorrentInfo(name: "demo", totalLength: 4, pieceLength: 4,
    pieces: repeat('x', 20), files: @[FileEntry(path: "demo", length: 4)])
  let tc = newTorrentClient(TorrentMetainfo(info: info))
  tc.state = if kind == reciprocal: csDownloading else: csSeeding
  tc.config.maxPeers = count
  tc.bandwidthLimiter = newBandwidthLimiter(uploadBps = limitKiB * 1024, percent = 100)
  tc.config.uploadPolicy = policy
  when compiles(tc.config.uploadSlots): tc.config.uploadSlots = slots
  result = Swarm(tc: tc, scenario: kind, now: Start)
  for i in 0 ..< count:
    let p = newPeerConn("127.0.0.1", uint16(6100 + i), info.infoHash,
                        tc.peerId, tc.peerEvents)
    p.connGeneration = uint32(i + 1)
    p.state = psActive
    p.peerInterested = kind != churn or i < count div 2
    p.connectedAt = Start
    tc.setPeer(p.cachedAddr, p)
    result.peers.add(p)
    result.advertised.add(p.amChoking)
    result.demands.add(kind.demand(i) * KiB)
    result.byDemand.add(i)
  if trial > 0 and kind in {varied, silent, sparse}:
    var order = initXorShift32(trial)
    for i in countdown(result.demands.high, 1):
      swap(result.demands[i], result.demands[order.rand(i + 1)])
  let caps = result.demands
  result.byDemand.sort(proc(a, b: int): int = cmp(caps[a], caps[b]))
  trialRng = initXorShift32(UnchokeSeed + trial)
  when declared(startUploadSampling): tc.startUploadSampling(Start)
  tc.refillUploads()
  result.untilDecision = tc.interval()
  discard result.drain()

proc provider(i: int): bool = i mod 4 == 3

proc transfer(s: var Swarm, link: int): int =
  # First satisfy the smallest demands, then divide the remainder equally.
  s.now += 1
  var left = s.tc.unchokedPeerCount()
  when compiles(s.tc.uploadSlotLimit()): doAssert left <= s.tc.uploadSlotLimit()
  else: doAssert left <= MaxUnchokedPeers
  for i in s.byDemand:
    let p = s.peers[i]
    if not p.amChoking:
      doAssert p.peerInterested
      let payload = min(s.demands[i], (link - result) div left)
      p.bytesUploaded += payload
      s.tc.pieceMgr.uploaded += payload
      result += payload
      dec left
    if s.scenario == reciprocal and provider(i):
      # A quarter of peers return useful data independently of local
      # decisions. Measure how much outbound payload they earn.
      let useful = 128 * KiB
      p.bytesDownloaded += useful
      p.recordDelivery(s.now, useful)
  doAssert left == 0 and result <= link

proc fmt(x: float, digits = 1): string = formatFloat(x, ffDecimal, digits)

proc phase(s: var Swarm, name: string, rate, rounds: int) =
  let link = rate * KiB
  let duration = rounds * NormalInterval
  var demandSum, receivers, served, commands, longest, first90, peak: int
  var total, toProviders: int64
  var startBytes = newSeq[int64](s.peers.len)
  var waits = newSeq[int](s.peers.len)
  for i, p in s.peers:
    startBytes[i] = p.bytesUploaded
    demandSum += s.demands[i]
    if s.demands[i] > 0: inc receivers
  let possible = min(if s.scenario == churn: demandSum div 2 else: demandSum, link)
  # Fewest ideal receivers required. Churn has homogeneous receiver limits.
  var required, fulfilled = 0
  for n in countdown(s.byDemand.high, 0):
    if fulfilled >= possible: break
    fulfilled += s.demands[s.byDemand[n]]
    inc required
  var slots = 0
  for t in 1 .. duration:
    slots = s.tc.unchokedPeerCount()
    peak = max(peak, slots)
    for i, p in s.peers:
      if s.demands[i] == 0: continue
      if p.peerInterested and p.amChoking: inc waits[i]
      else: waits[i] = 0
      longest = max(longest, waits[i])
    let actual = s.transfer(link)
    total += actual
    if first90 == 0 and actual * 10 >= possible * 9: first90 = t
    dec s.untilDecision
    if s.untilDecision == 0:
      s.tc.refreshUnchokes(s.now)
      commands += s.drain()
      s.untilDecision = s.tc.interval()
    if s.scenario == churn and t mod 30 == 0:
      # Four receivers become interested and four leave the active set every
      # 30 seconds. As in the event path, immediately fill vacated slots.
      for i, p in s.peers:
        p.peerInterested = (i + 4 * (t div 30)) mod s.peers.len < s.peers.len div 2
        if not p.peerInterested:
          discard s.tc.queueChoke(p, true)
          if s.tc.optimisticPeerKey == p.cachedAddr: s.tc.optimisticPeerKey = ""
      s.tc.refillUploads()
      s.untilDecision = min(s.untilDecision, s.tc.interval())
      commands += s.drain()
  var squares = 0.0
  for i, p in s.peers:
    let given = p.bytesUploaded - startBytes[i]
    if given > 0: inc served
    squares += given.float * given.float
    if provider(i): toProviders += given
  let fair = total.float * total.float / max(1.0, receivers.float * squares)
  let reward = if s.scenario == reciprocal:
                 " contributors%=" & fmt(100 * toProviders.float / max(1.0, total.float))
               else: ""
  echo name, " seconds=", duration, " link_KiB/s=", rate,
    " sent_KiB/s=", fmt(total.float / (duration * KiB).float),
    " used%=", fmt(100 * total.float / (possible * duration).float),
    " t90_s=", (if first90 > 0: $first90 else: "-"),
    " slots(end/peak/min)=", slots, "/", peak, "/", required,
    " served=", served, "/", receivers, " maxWait_s=", longest,
    " Jain=", fmt(fair, 3), " commands/10s=", fmt(commands.float / rounds.float, 2), reward

proc cost(slots, count: int) =
  # Exclude simulated delivery, fixture creation and draining the writer.
  var s = fixture(0, varied, slots, count)
  var samples: seq[int64]
  for t in 0 ..< 520:
    discard s.transfer(8192 * KiB)
    let before = getMonoTime()
    s.tc.refreshUnchokes(s.now)
    let elapsed = (getMonoTime() - before).inNanoseconds
    discard s.drain()
    if t >= 20: samples.add(elapsed)
  samples.sort()
  echo "peers=", count, " refresh_us median=", fmt((samples[249] + samples[250]).float / 2000, 2),
    " p95=", fmt(samples[474].float / 1000, 2)

proc run(trial, slots: int) =
  echo if slots > 0: "fixed " & $slots else: "adaptive"
  # Link capacity is unknown to the selector unless explicitly configured.
  var slowPeers = fixture(trial, slow, slots, 32)
  slowPeers.phase("slow", 4096, 60)
  var mixed = fixture(trial, varied, slots, 32)
  mixed.phase("varied", 8192, 60)
  var idle = fixture(trial, silent, slots, 32)
  idle.phase("silent", 2048, 60)
  var scarce = fixture(trial, sparse, slots, 32)
  scarce.phase("sparse", 8192, 60)
  # A cap can suppress the usual growth path even after a silent peer
  # replaces a working receiver during an optimistic rotation.
  var scarceCap = fixture(trial, sparse, slots, 32, limitKiB = 1024)
  scarceCap.phase("sparseCap", 1024, 60)
  var mixedCap = fixture(trial, silent, slots, 32, limitKiB = 2048)
  mixedCap.phase("silentCap", 2048, 60)
  var exact = fixture(trial, slow, slots, 32, limitKiB = 768)
  exact.phase("eightCap", 768, 60)
  var different = fixture(trial, varied, slots, 32, limitKiB = 2048)
  different.phase("variedCap", 2048, 60)
  var rotating = fixture(trial, churn, slots, 32)
  rotating.phase("churn", 2048, 60)
  var constrained = fixture(trial, limited, slots, 32, limitKiB = 128)
  constrained.phase("limited", 128, 180)
  var fair = fixture(trial, limited, slots, 32, uspRoundRobin, limitKiB = 128)
  fair.phase("roundRobin", 128, 180)
  var bottleneck = fixture(trial, changing, slots, 24)
  bottleneck.phase("initial", 4096, if trial > 0: 12 + trial mod 12 else: 18)
  bottleneck.phase("drop", 96, 18)
  bottleneck.phase("recovery", 4096, 18)
  var downloading = fixture(trial, reciprocal, slots, 24, limitKiB = 256)
  downloading.phase("reciprocal", 256, 60)
  if trial == 0:
    for count in [20, 100, 500]: cost(slots, count)

proc compare(trial: int) =
  echo "trial=", trial
  run(trial, 4)
  when compiles(ClientConfig().uploadSlots): run(trial, 0)

discard getEventLoop()
echo "seed=", UnchokeSeed,
  " used% relative to min(link, demand), t90_s is end of first second at 90%."
echo "min slots is an offline lower bound. Jain fairness ranges from 1/n to 1 (equal shares)."

if paramCount() == 0:
  compare(0)
else:
  for arg in commandLineParams():
    let trial = parseInt(arg)
    if trial < 1 or trial > int32.high.int:
      quit("Expected trial numbers in 1..2147483647", 1)
    compare(trial)
