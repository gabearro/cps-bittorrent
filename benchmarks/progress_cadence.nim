## Exercise real progress timers on one worker, without starting transfers.
## Run with --threads:on --mm:atomicArc -d:release. Only the benchmark
## injects delay, on the same executor that owns the 18 private clients.
include cps/bittorrent/client

const Clients = 18
type Trial = ref object
  clients: array[Clients, TorrentClient]
  started: MonoTime
  running: bool
  turn, sends: int
  mode: string

proc traffic(t: Trial) =
  if not t.running: return
  let ms = (getMonoTime() - t.started).inMilliseconds
  for i, tc in t.clients:
    case i mod 3
    of 0:
      tc.wireUploaded += 2048
      tc.pieceMgr.uploaded += 2048
    of 1:
      tc.connectedPeerCount = if t.mode == "phase": int(ms > 670)
                              else: int(((ms + int64(i * 83)) div 1480) mod 2)
    else: discard
  getEventLoop().registerTimer(67, proc() = t.traffic())

proc busy(t: Trial) =
  if not t.running: return
  inc t.turn
  case t.mode
  of "ready":
    const waits = [4, 18, 7, 45, 28, 132, 13, 30, 11, 6, 62, 16, 95]
    os.sleep(waits[t.turn mod waits.len])
  of "burst":
    for i in 0 ..< 20:
      getEventLoop().scheduleCallback(proc() =
        if t.running:
          os.sleep(7 + t.sends mod 3)
          inc t.sends)
  of "phase":
    # Change peers between beats, then block across the third deadline.
    getEventLoop().registerTimer(1970, proc() = os.sleep(882))
    return
  else: return
  getEventLoop().scheduleCallback(proc() = t.busy())

proc measure(t: Trial, seconds: int): CpsVoidFuture {.cps.} =
  await cpsSleep(1)
  let info = TorrentInfo(name: "bench", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "test", length: 4)], pieces: repeat('x', 20), isPrivate: true)
  var workers: seq[CpsVoidFuture]
  t.running = true
  t.started = getMonoTime()
  for i in 0 ..< Clients:
    let tc = newTorrentClient(TorrentMetainfo(info: info), ClientConfig(listenPort: 0))
    tc.state = csSeeding
    t.clients[i] = tc
    workers.add(tc.progressLoop())
  t.traffic()
  t.busy()
  await cpsSleep(seconds * 1000)
  t.running = false
  for tc in t.clients: tc.state = csStopped
  var i = 0
  while i < workers.len:
    await workers[i]
    inc i

proc report(t: Trial) =
  var intervals: seq[float]
  var within50 = 0
  for tc in t.clients:
    var last: MonoTime
    while true:
      let next = tc.events.tryRecv()
      if not next.isSome: break
      let update = next.unsafeGet()
      if update.kind != cekProgress or update.progressDueAt.ticks == 0: continue
      if last.ticks != 0:
        let ms = (update.progressSampledAt - last).inNanoseconds.float / 1e6
        intervals.add(ms)
        if abs(ms - 1000) <= 50: inc within50
      last = update.progressSampledAt
  if intervals.len == 0: quit("No heartbeat intervals recorded", 1)
  intervals.sort()
  echo "mode=", t.mode, " intervals=", intervals.len, " within_50_ms=", within50,
       " median_ms=", intervals[intervals.len div 2],
       " p95_ms=", intervals[(intervals.len * 95 - 1) div 100], " max_ms=", intervals[^1]

let trial = Trial(mode: if paramCount() > 0: paramStr(1) else: "quiet")
let seconds = if paramCount() > 1: parseInt(paramStr(2)) else: 18
if trial.mode notin ["quiet", "phase", "ready", "burst"] or seconds notin 5 .. 120:
  quit("Expected [quiet|phase|ready|burst] [seconds from 5 to 120]", 2)
let mt = initMtRuntime(numWorkers = 1, numBlockingThreads = 1)
try:
  let run = trial.measure(seconds)
  runCps(run)
  run.read()
  trial.report()
finally:
  shutdownMtRuntime(mt)
