# Time-critical scheduling. Called only on the client's executor with mtx held.
# A single contiguous, positive-rate window has monotone deadlines, so index
# order is deadline order. Never build or sort a list of the file's pieces.

const
  StreamQueueSeconds = 2.0
  StreamBatch = 512
  StreamStartupSeconds = 2.0
  StreamReadAhead = 20 * DefaultPlaybackRate

type
  StreamSource = object
    peer: PeerConn
    target, preempt: int
    rate, seconds: float
  # Service time breaks ties on empty queues.
  StreamSlot = tuple[reserve: int, seconds, service: float, source: int]

proc playbackSchedule(info: TorrentInfo, requested: PlaybackWindow,
                      fileStart: int64): PlaybackSchedule =
  let fi = requested.fileIndex
  let size = info.files[fi].length
  result = PlaybackSchedule(window: requested, started: epochTime())
  result.window.length = min(requested.length, size - requested.offset)
  if result.window.bytesPerSecond == 0: result.window.bytesPerSecond = DefaultPlaybackRate
  result.startByte = fileStart + requested.offset
  result.first = int(result.startByte div info.pieceLength)
  result.past = int((result.startByte + result.window.length - 1) div info.pieceLength) + 1
  # Shared boundary pieces serve the adjacent file too, unless the active
  # playback window already covers them. Aligned tails are never shared.
  let fileEnd = fileStart + size
  result.fileFirst = if fileStart == 0: 0
                     else: min(result.first, int((fileStart - 1) div info.pieceLength) + 1)
  result.filePast = if fi == info.files.high or info.metaVersion == 2 or info.files[fi].padLength > 0:
                      int((fileEnd - 1) div info.pieceLength) + 1
                    else: max(result.past, int(fileEnd div info.pieceLength))

proc advanceStreamPriority(client: TorrentClient, restart: bool, reopened: int) =
  # A player owns its explicit range until it clears it. Otherwise walk
  # stream files once, skipping assembled data with the live piece index.
  # Recompute file offsets only on selection changes, never per block.
  let plan = addr client.streamPriority
  let old = client.playback
  if old.window.active and not old.window.automatic: return
  if restart:
    plan.cursor = 0
    plan.first = 0
    plan.seek = false
    plan.adopt = false
  elif reopened >= 0 and reopened < plan.first:
    # A failed check can reopen a piece in an earlier file, including a
    # shared v1 boundary. Find the first possibly affected file directly.
    var lo = 0
    var hi = plan.files.len
    while lo < hi:
      let mid = (lo + hi) shr 1
      if plan.files[mid].past <= reopened: lo = mid + 1
      else: hi = mid
    plan.cursor = lo
    plan.first = reopened
  let pm = client.pieceMgr
  while pm != nil and not client.config.shareMode and plan.cursor < plan.files.len:
    let f = plan.files[plan.cursor]
    let first = max(plan.first, int(f.startByte div pm.info.pieceLength))
    let gap = pm.firstUnassembled(first, f.past)
    if gap < 0:
      plan.first = f.past
      inc plan.cursor
      continue
    plan.first = gap
    if old.window.automatic and old.window.fileIndex == f.index and old.first == gap:
      if client.state == csStarting: client.playback.started = epochTime()
      return
    let offset = max(0'i64, gap.int64 * pm.info.pieceLength - f.startByte)
    let window = PlaybackWindow(active: true, streaming: true, automatic: true,
      fileIndex: f.index, offset: offset, length: StreamReadAhead)
    client.playback = pm.info.playbackSchedule(window, f.startByte)
    # Sliding the window and crossing files must never cancel a train on
    # every piece. Only a new selection or reopened gap can preempt work.
    if restart or reopened >= 0 or not old.window.automatic:
      plan.seek = true
      if client.state == csDownloading: client.wakeScheduler()
    plan.adopt = true
    return
  if old.window.automatic:
    if restart: client.resetStream()
    client.playback = PlaybackSchedule()
    plan.seek = false
    plan.adopt = false

proc streamPending(client: TorrentClient): bool {.inline.} =
  client.playback.window.streaming and not client.config.shareMode and
    client.state == csDownloading and client.pieceMgr != nil and
    client.pieceMgr.firstUnassembled(client.playback.first, client.playback.past) >= 0

proc resetStream(client: TorrentClient) =
  if not client.playback.window.streaming and not client.streamHistory.dispatching: return
  client.streamHistory.dispatching = false
  client.streamHistory.starts.clear()
  for p in client.activePeers: p.trackStreamProgress(false)

proc adoptStreamRequests(client: TorrentClient, now: float) =
  # A seek or a mode change can promote existing requests to time-critical.
  # Preserve real request ages, even if the source's queue is already full.
  var expired: seq[int]
  for pi in client.streamHistory.starts.keys:
    if not client.inPlayback(pi): expired.add(pi)
  for pi in expired: client.streamHistory.starts.del(pi)
  for p in client.activePeers:
    for i, req in p.activeRequests:
      let pi = req.pieceIdx
      if client.inPlayback(pi):
        let sent = now - p.requestAge(i, now)
        client.streamHistory.starts[pi] = min(sent, client.streamHistory.starts.getOrDefault(pi, sent))

proc finishStreamPiece(client: TorrentClient, pi: int, now: float) =
  # Time assembly, excluding verification and storage waits. Use the same
  # moving weight for mean duration and mean absolute deviation.
  var started: float
  if not client.streamHistory.starts.pop(pi, started) or now <= started: return
  let duration = now - started
  let h = addr client.streamHistory
  if h.mean == 0:
    h.mean = duration
  else:
    let delta = duration - h.mean
    h.mean += delta * 0.1
    h.deviation += (abs(delta) - h.deviation) * 0.1

proc streamTimeout(client: TorrentClient): float =
  let h = addr client.streamHistory
  # Avoid turning very short tail pieces into sub-tick duplicate storms.
  if h.mean == 0: StreamStartupSeconds else: max(0.25, h.mean + h.deviation * 0.5)

proc streamOwnerLimit(client: TorrentClient, pi: int, now: float): int =
  let started = client.streamHistory.starts.getOrDefault(pi, now)
  let cap = client.pieceMgr.raceTracker.maxRacers
  1 + int(clamp((now - started) / client.streamTimeout, 0.0, float(max(0, cap - 1))))

proc overdueStreamPieces(client: TorrentClient, now: float): seq[int] =
  let pm = client.pieceMgr
  let race = client.peers.len > 1 and client.config.enableRacing and pm.raceTracker.maxRacers > 1 and
    pm.raceTracker.extraOwners < MaxEndgameBackups and client.storagePressure < 0.5
  var expired: seq[int]
  for pi in client.streamHistory.starts.keys:
    if not client.inPlayback(pi) or not pm.pieces[pi].hasRequests:
      expired.add(pi)
    elif race and pm.pieces[pi].unrequestedBlockCount == 0 and
         client.streamOwnerLimit(pi, now) > 1:
      result.add(pi)
  for pi in expired: client.streamHistory.starts.del(pi)
  result.sort()

proc nextStreamPiece(client: TorrentClient, p: PeerConn, first: int, overdue: seq[int]): int =
  # Merge two ordered sets: the live requestable bitfield and timed-out
  # reservations. A missing early piece must not stall later deadlines.
  result = client.playback.past
  for i in overdue.lowerBound(first) ..< overdue.len:
    if p == nil or hasPiece(p.peerBitfield, overdue[i]):
      result = overdue[i]
      break
  if p == nil:
    for pi in client.pieceMgr.requestablePieces(first, result, urgent = true):
      if client.isSelectedPiece(pi): return pi
  else:
    for pi in client.pieceMgr.requestablePieces(p.peerBitfield, first, result, urgent = true):
      if client.isSelectedPiece(pi): return pi

proc streamSources(client: TorrentClient, now: float, seek: bool): seq[StreamSource] =
  var busy = 0
  var measured = 0.0
  for p in client.activePeers:
    if p.peerChoking or not p.amInterested or p.interestCandidate < 0 or
       p.closedByPolicy or p.slotRotated or p.requestRetryAt > 0 or
       p.peerBitfield.len == 0 or p.commands == nil or p.commands.isClosed or
       p.waitingForReadCapacity: continue
    let target = client.requestTarget(p)
    if target <= 0: continue
    let rate = p.streamRate(now)
    if p.pendingRequests > 0 and rate > 0:
      measured += rate
      inc busy
    let preempt = if seek and p.inboxBlocks == 0: min(16, max(1, target div 4)) else: 0
    if p.pendingRequests > target or (p.pendingRequests == target and preempt == 0): continue
    p.trackStreamProgress(true)
    result.add(StreamSource(peer: p, target: target, rate: rate, preempt: preempt))
  let fallback = if busy > 0: measured / busy.float else: 32.0 * BlockSize.float
  var retained = 0
  for i in 0 ..< result.len:
    var s = result[i]
    if s.rate <= 0: s.rate = fallback
    s.seconds = s.peer.outstandingBytes.float / s.rate
    if s.seconds > StreamQueueSeconds: continue
    result[retained] = s
    inc retained
  result.setLen(retained)
  result.sort(proc(a, b: StreamSource): int =
    result = cmp(a.seconds, b.seconds)
    if result == 0: result = cmp(b.rate, a.rate)
    if result == 0: result = cmp(a.peer.cachedAddr, b.peer.cachedAddr))

proc streamBackground(client: TorrentClient, s: StreamSource, now: float): int =
  # A peer without any missing stream pieces can still serve other files.
  # At most one short, ordinary (non-racing) train on a refresh tick. Keep
  # the extra partial slot available for the missing deadline or a seek.
  let pm = client.pieceMgr
  let p = s.peer
  if p.pendingRequests > 0 or pm.atPartialLimit: return
  let pi = pm.selectPiece(p.peerBitfield, client.availability,
    wanted = client.selectedPiecesMask, highPriority = client.highPriorityPiecesMask,
    sequential = client.sequentialPiecesMask, skipFirst = client.playback.first,
    skipPast = client.playback.past, maxCandidates = 64)
  if pi < 0: return
  var seconds = 0.0
  for b in pm.getNeededBlocks(pi, min(4, s.target)):
    if seconds > StreamQueueSeconds or
        not client.queueBlock(p, p.cachedAddr, pi, b.offset, b.length, now = now): break
    seconds += b.length.float / s.rate
    inc result

proc scheduleStream(client: TorrentClient, now: float, refresh = false, seek = false) =
  if not client.streamPending or not client.needsBlocks or client.storagePressure >= 1: return
  client.streamHistory.dispatching = true
  let prioritySeek = client.playback.window.automatic and client.streamPriority.seek
  if prioritySeek:
    client.makePlaybackRoom()
    client.streamPriority.seek = false
  if client.playback.window.automatic and client.streamPriority.adopt and (prioritySeek or refresh):
    client.adoptStreamRequests(now)
    client.streamPriority.adopt = false
  let pm = client.pieceMgr
  let past = client.playback.past
  var overdue = if refresh: client.overdueStreamPieces(now) else: @[]
  var sources = client.streamSources(now, seek or prioritySeek)
  var ready: HeapQueue[StreamSlot]
  var waiting: HeapQueue[tuple[piece: int, slot: StreamSlot]]
  var idle: seq[int]
  for i, s in sources:
    let pi = client.nextStreamPiece(s.peer, client.playback.first, overdue)
    if pi >= past:
      if refresh and s.peer.pendingRequests == 0 and
          pm.firstUnassembled(s.peer.peerBitfield, client.playback.first, past) < 0:
        idle.add(i)
      continue
    # Keep the slowest tenth out of contention, except on pieces no
    # preferred source can serve. This keeps a rare piece reachable.
    let reserve = ord(i >= sources.len - sources.len div 10)
    waiting.push((pi, (reserve, s.seconds, BlockSize.float / s.rate, i)))

  # Peers that have consecutive pieces stay in the queue. Only a source
  # missing the current piece moves to the heap of future deadlines. In a
  # swarm of seeds the only queue re-ranked per block is the winning one.
  var budget = StreamBatch
  var cancellations = 64
  var held: seq[StreamSlot]
  var first = client.playback.first
  while (ready.len > 0 or waiting.len > 0) and budget > 0:
    if pm.raceTracker.extraOwners >= MaxEndgameBackups: overdue.setLen(0)
    let pi = if ready.len == 0: waiting[0].piece
             else: client.nextStreamPiece(nil, first, overdue)
    if pi >= past: break
    first = pi + 1
    while waiting.len > 0 and waiting[0].piece <= pi:
      ready.push(waiting.pop().slot)
    if not pm.canStartPiece(pi, urgent = true): continue
    let retry = pm.pieces[pi].unrequestedBlockCount == 0
    if retry and overdue.len == 0: continue
    let cap = if retry: client.streamOwnerLimit(pi, now) else: 1
    var usedPrimary = false
    for b in pm.pieces[pi].blockEntries:
      if ready.len == 0 or budget <= 0 or (usedPrimary and ready[0].reserve != 0): break
      if retry:
        if pm.raceTracker.extraOwners >= MaxEndgameBackups: break
        if b.state != bsRequested: continue
        let owners = pm.getRacingPeers(pi, b.offset)
        # HTTP reservations have no peer owner. Do not duplicate responses
        # while local bandwidth or inbox pressure is delaying their owners.
        if owners.len == 0 or owners.len >= cap: continue
        var paused = false
        for key in owners:
          let owner = client.peers.getOrDefault(key)
          if owner != nil and owner.localReadPaused:
            paused = true
            break
        if paused: continue
      elif b.state != bsEmpty: continue

      while ready.len > 0:
        var slot = ready.pop()
        let s = addr sources[slot.source]
        let p = s.peer
        if not hasPiece(p.peerBitfield, pi):
          let next = client.nextStreamPiece(p, first, overdue)
          if next < past: waiting.push((next, slot))
          continue
        if retry and not pm.isBlockEligibleForRacing(pi, b.offset, p.cachedAddr):
          held.add(slot)
          continue
        # Defer seek cancellation until we've chosen a real replacement.
        # Ten full sources serving a single block only need one vacancy.
        if p.pendingRequests >= s.target:
          if cancellations == 0 or s.preempt == 0 or client.releaseBackground(p, 1, pi) == 0: continue
          dec cancellations
          dec s.preempt
          slot.seconds = p.outstandingBytes.float / s.rate
        let fresh = not pm.pieces[pi].hasRequests
        if not client.queueBlock(p, p.cachedAddr, pi, b.offset, b.length, now = now): continue
        if fresh: client.streamHistory.starts[pi] = now
        else: discard client.streamHistory.starts.hasKeyOrPut(pi, now)
        dec budget
        usedPrimary = slot.reserve == 0
        slot.seconds += b.length.float / s.rate
        if slot.seconds <= StreamQueueSeconds and
            (p.pendingRequests < s.target or (s.preempt > 0 and cancellations > 0)):
          ready.push(slot)
        break
      for slot in held: ready.push(slot)
      held.setLen(0)
  if idle.len > 0 and client.storagePressure < 0.5:
    let start = client.streamHistory.idleCursor mod idle.len
    for step in 0 ..< min(idle.len, 8):
      if budget < 4: break
      let i = (start + step) mod idle.len
      budget -= client.streamBackground(sources[idle[i]], now)
      client.streamHistory.idleCursor = i + 1
  if pm.atPartialLimit(urgent = true): client.extraWaiters = true
