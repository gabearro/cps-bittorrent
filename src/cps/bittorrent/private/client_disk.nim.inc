## Included by client.nim after finishPiece. Ordinary peer processing never
## holds the client lock while waiting for a background hash, read or write.
## Recheck and selection changes explicitly fence outstanding I/O
## under the lock before taking exclusive ownership of the file handles.

proc rejectUpload(client: TorrentClient, peer: PeerConn, index, offset, length: int) =
  if not peer.uploadOpen: return
  inc peer.timeline.declined
  if peer.peerSupportsFastExt:
    discard peer.commands.trySend(rejectRequestMsg(index.uint32, offset.uint32, length.uint32))
  elif client.queueChoke(peer, true):
    peer.uploadRetrySize = length
    if client.optimisticPeerKey == peer.cachedAddr: client.optimisticPeerKey = ""
    client.refillUploads()

proc cancelQueuedRead(client: TorrentClient, peer: PeerConn,
                      index, offset, length: uint32): bool =
  let q = client.disk
  if q == nil: return false
  result = q.uploads.cancelRead(peer, index.int, offset.int, length.int, q.reading != nil)
  if result: q.wake.set()
  if result and peer.peerSupportsFastExt:
    discard peer.commands.trySend(rejectRequestMsg(index, offset, length))

proc available(client: TorrentClient, request: DiskUpload): bool =
  let peer = request.peer
  not request.cancelled and client.state in {csDownloading, csSeeding} and
    peer.uploadOpen and client.peers.getOrDefault(peer.cachedAddr) == peer

proc deliverRead(client: TorrentClient, request: DiskUpload, data: sink string) =
  # Move the extracted block into the nonblocking command channel.
  if not client.available(request): return
  let peer = request.peer
  # A pair of HAVE events can move an initial-seed offer while this
  # disk read waits. Recheck authorization before queuing the payload.
  if client.pieceMgr.pieces[request.index].state != psVerified or
      (peer.superSeedHidden and peer.superSeedOffer != request.index + 1) or
      (peer.amChoking and request.index.uint32 notin peer.outboundAllowedFast) or
      not peer.canQueueUpload(request.length):
    client.rejectUpload(peer, request.index, request.offset, request.length)
    return
  if peer.uploadAccount == nil: peer.uploadAccount = client.pieceMgr
  peer.sendPieceBlock(request.index.uint32, request.offset.uint32, move(data), request.requestedAt).read()

proc deliverRun(client: TorrentClient, first: DiskUpload, data: sink string) =
  # The head owns the physical read. Subsequent requests can be cancelled,
  # choked or rotated to another peer before completion. Check the live FIFO
  # again and discard any unconsumed suffix instead of retaining a cache.
  let q = client.disk
  var used = 0
  for i in 0 ..< MaxReadyReads:
    if q.uploads.len == 0: break
    let request = q.uploads.peekFirst()
    if request.peer != first.peer or request.index != first.index or
        request.offset != first.offset + used or request.length > data.len - used or
        not client.available(request) or not client.uploadBudget.canReadUpload(request.length):
      break
    discard q.uploads.popFirst()
    if data.len == request.length:
      client.deliverRead(request, move(data))
      break
    client.deliverRead(request, data.substr(used, used + request.length - 1))
    used += request.length
    if used == data.len: break

proc retireRead(client: TorrentClient) =
  # The head request is the sole consumer of this completed disk read.
  let q = client.disk
  let pending = q.reading
  let request = q.uploads.peekFirst()
  q.reading = nil
  if not client.available(request):
    discard q.uploads.popFirst()
    return
  let payload = if pending.hasError: nil else: pending.read()
  if payload == nil or payload.data.len < request.length:
    let failure = if pending.hasError: pending.getError().msg else: "short read"
    discard q.uploads.popFirst()
    if request.peer.peerSupportsFastExt:
      client.rejectUpload(request.peer, request.index, request.offset, request.length)
    client.failStorage("Could not read verified piece " & $request.index & " — " & failure)
    return
  q.noteRate(read = payload.data.len)
  if q.resources != nil and q.resources.stats.cacheLimit == 0:
    client.deliverRun(request, move(payload.data))
    return
  # The cache and the writer have independent lifetimes. Extract only
  # the first block, then transfer ownership of the complete window.
  var first = payload.data.substr(0, request.length - 1)
  q.cacheWindow(ReadWindow(index: request.index, offset: request.offset,
                           data: move(payload.data)), request.length)
  # A hash reply can have consumed the last credit while the read was on
  # the blocking pool. Keep the request at the head until a writer wakes us.
  if not client.uploadBudget.canReadUpload(request.length): return
  discard q.uploads.popFirst()
  client.deliverRead(request, move(first))

proc finishRead(client: TorrentClient): CpsVoidFuture {.cps.} =
  # Storage fences can arrive while a blocking read is still in flight.
  if not client.disk.reading.finished: await waitAll([client.disk.reading])
  client.retireRead()

proc retireDiskPiece(client: TorrentClient, job: DiskPiece,
                     valid: bool, failure: string): CpsVoidFuture {.cps.} =
  let q = client.disk
  let full = q.full
  let pi = job.payload.index
  q.stats.queueBytes -= job.payload.data.len
  let bytes = job.payload.data.len
  if job.abandoned and job.summary.optimistic: dec q.abandonedCandidates
  if not job.abandoned and not job.summary.optimistic: q.ordinaryBytes -= job.payload.data.len
  q.jobs.delete(q.jobs.find(job))
  job.payload = nil
  q.resources.returnPending(bytes)
  if not job.abandoned:
    if valid and client.peerHistoryEnabled():
      for label in job.summary.contributors:
        if label != job.source: client.rememberContributor(label)
    if valid or failure.len > 0 or client.state notin {csStopping, csStopped}:
      q.remember(job, valid)
    if failure.len > 0 and client.state == csStopping and client.storageFailure == nil:
      client.storageFailure = newException(StorageError, failure)
    try:
      await client.finishPiece(pi, job.source, valid, failure)
    except CatchableError as err:
      # A closed consumer must not strand the other jobs in a submitted
      # batch or leave a parked peer holding the last queue slot.
      client.failStorage("Could not publish disk result for piece " & $pi & " — " & err.msg)
  if job.done != nil: job.done.complete()
  if full and not q.full:
    q.space.set()
    if client.state == csDownloading:
      client.refillPeerQueues()
      if client.webSeedWake != nil: client.webSeedWake.set()

proc finishBatch(client: TorrentClient): CpsVoidFuture {.cps.} =
  let q = client.disk
  var outcome: BatchOutcome
  try:
    outcome = await q.writing
  except CatchableError as err:
    outcome.failure = err.msg
  q.writing = nil
  let batch = move(q.batch)
  for i, job in batch:
    if i < outcome.wrote:
      job.summary.writeMs = outcome.elapsed[i]
      q.noteRate(written = job.payload.data.len)
      q.invalidateWindow(job.payload.index)
    let failure = if i == outcome.wrote: outcome.failure else: ""
    await client.retireDiskPiece(job, i < outcome.wrote, failure)

proc withdrawPlayback(q: DiskQueue, retryable = false) =
  # Wake readers immediately, but retain exclusive file ownership until
  # the submitted read actually finishes on the blocking pool.
  for ticket in q.playback:
    if not ticket.response.finished:
      if retryable:
        ticket.response.fail(newException(PlaybackPendingError, "Playback was interrupted"))
      else:
        ticket.response.fail(newException(StorageError, "Playback was interrupted"))
  if q.playing == nil: q.playback.clear()

template playbackBytes(future: CpsFuture[string]): untyped =
  when compiles(future.readBorrowed()): future.readBorrowed()
  else: future.read()

proc finishPlayback(client: TorrentClient): CpsVoidFuture {.cps.} =
  let q = client.disk
  let pending = q.playing
  await waitAll([pending])
  let ticket = q.playback.popFirst()
  q.playing = nil
  if not pending.hasError: q.noteRate(read = pending.playbackBytes().len)
  if ticket.response.finished: return
  if client.state notin {csDownloading, csSeeding}:
    ticket.response.fail(newException(StorageError, "Playback was interrupted"))
  elif pending.hasError:
    let message = "Could not read verified playback data — " & pending.getError().msg
    ticket.response.fail(newException(StorageError, message))
    client.failStorage(message)
  else:
    ticket.response.complete(pending.playbackBytes())

proc fenceStorageImpl(client: TorrentClient, invalidateReads: bool): CpsVoidFuture {.cps.} =
  let q = client.disk
  if q == nil: return
  if invalidateReads:
    q.withdrawSlots()
    q.withdrawPlayback(retryable = client.state in {csDownloading, csSeeding})
    q.clearReadCache()
    for request in q.uploads:
      if client.available(request) and request.peer.peerSupportsFastExt:
        client.rejectUpload(request.peer, request.index, request.offset, request.length)
      request.cancelled = true
  if q.playing != nil: await client.finishPlayback()
  if q.reading != nil: await client.finishRead()
  if q.writing != nil: await client.finishBatch()
  if invalidateReads:
    q.uploads.clear()
    q.playback.clear()
    q.wake.set()

proc fenceStorage(client: TorrentClient, invalidateReads: bool): CpsVoidFuture =
  client.fenceStorageImpl(invalidateReads)

proc collectHashes(client: TorrentClient): CpsVoidFuture {.cps.} =
  let q = client.disk
  var i = 0
  while i < q.jobs.len:
    let job = q.jobs[i]
    if job.stage == dsWriting or (job.stage == dsHashing and not job.hash.finished):
      inc i
      continue
    var failure = ""
    if job.stage == dsHashing:
      dec q.stats.hashing
      if job.hash.hasError:
        failure = job.hash.getError().msg
      else:
        let outcome = job.hash.read()
        q.noteRate(hashed = job.payload.data.len)
        job.summary.waitMs = outcome.waitMs
        job.summary.hashMs = outcome.hashMs
        q.stats.waitMs = if q.stats.waitMs == 0: outcome.waitMs
                         else: 0.875 * q.stats.waitMs + 0.125 * outcome.waitMs
        if outcome.matched: job.stage = dsReady
      job.hash = nil
    if job.stage == dsHashing or job.abandoned or client.state in {csStopping, csStopped}:
      await client.retireDiskPiece(job, false, failure)
    else:
      inc i

proc issueHashes(q: DiskQueue) =
  for job in q.jobs:
    if q.stats.hashing >= q.maxHashes: break
    if job.stage != dsQueued or job.abandoned: continue
    if not q.takeDiskSlot(writing = false): return
    job.stage = dsHashing
    inc q.stats.hashing
    job.hash = submitHash(job.payload, job.submitted)
    q.watchDisk(job.hash, if q.resources == nil: nil else: q.resources.hashes)
  if q.hashGrant != nil: q.resources.hashes.withdrawGrant(move q.hashGrant)

proc issueBatch(client: TorrentClient) =
  let q = client.disk
  var size = 0
  for job in q.jobs:
    if job.stage != dsReady or job.abandoned: continue
    if q.batch.len == 0 and not q.takeDiskSlot(writing = true): return
    if q.batch.len > 0 and size + job.payload.data.len > MaxBatchBytes: break
    q.batch.add(job)
    job.stage = dsWriting
    size += job.payload.data.len
    if q.batch.len == MaxWriteBatch: break
  if q.batch.len == 0:
    if q.writeGrant != nil: q.resources.writes.withdrawGrant(move q.writeGrant)
    return
  q.batch.sort(proc(a, b: DiskPiece): int = cmp(a.payload.index, b.payload.index))
  var inputs = newSeqOfCap[DiskInput](q.batch.len)
  for job in q.batch: inputs.add(job.payload)
  q.writing = submitBatch(client.storageMgr, move(inputs), client.stopSignal)
  inc q.stats.writeBatches
  q.preferRead = true
  q.watchDisk(q.writing, if q.resources == nil: nil else: q.resources.writes)

proc issueReads(client: TorrentClient) =
  # Alternate playback and upload reads. On an upload cache miss, the
  # outstanding read can populate up to sixteen 16 KiB responses.
  let q = client.disk
  while q.playback.len > 0 and (q.uploads.len == 0 or not q.preferUpload):
    let ticket = q.playback.peekFirst()
    if ticket.response.finished:
      discard q.playback.popFirst()
      continue
    q.playing = playbackData(client.storageMgr, ticket.start, ticket.length)
    q.preferRead = false
    q.preferUpload = true
    q.watchDisk(q.playing)
    return
  q.preferUpload = false
  # Find and submit the next miss before waking any socket writer. One
  # blocking job still owns the file handles, but it can run while the
  # previous window drains. Staged replies share the existing byte budget.
  var ready: array[MaxReadyReads, tuple[request: DiskUpload, data: string]]
  var count, bytes: int
  var blocked = false
  for i in 0 ..< MaxReadyReads:
    if q.uploads.len == 0: break
    let request = q.uploads.peekFirst()
    if not client.available(request):
      discard q.uploads.popFirst()
      continue
    let credit = MaxQueuedUploadBytes - client.uploadBudget.queuedBytes - bytes
    if bytes > 0 and credit < request.length:
      # Publish the staged credits first. Recheck and arm the wake-up with
      # the real queued byte count on the next turn.
      break
    if not client.uploadBudget.canReadUpload(request.length):
      # Let writes and playback proceed while uploads wait for their own
      # budget. Only writers freeing space should retry a full uplink.
      blocked = true
      break
    var hit = q.cached(request)
    if hit.len > 0:
      inc q.stats.cacheHits
      ready[count] = (q.uploads.popFirst(), move(hit))
      inc count
      bytes += request.length
    else:
      inc q.stats.cacheMisses
      let span = client.pieceMgr.info.pieceSpanSize(request.index)
      q.reading = submitRead(client.storageMgr, request.index, request.offset,
                             request.length, span, q.readExtent(request, credit))
      q.preferRead = false
      q.watchDisk(q.reading)
      break
  for i in 0 ..< count:
    client.deliverRead(ready[i].request, move(ready[i].data))
  if q.reading == nil and (q.playback.len > 0 or (not blocked and q.uploads.len > 0)):
    q.wake.set()

proc diskTurn(client: TorrentClient): CpsVoidFuture {.cps.} =
  let q = client.disk
  q.wake.clear()
  if q.playing != nil and q.playing.finished: await client.finishPlayback()
  if q.reading != nil and q.reading.finished: client.retireRead()
  if q.writing != nil and q.writing.finished: await client.finishBatch()
  await client.collectHashes()
  if client.state in {csStopping, csStopped}:
    q.withdrawSlots()
    q.withdrawPlayback()
    if q.reading == nil: q.uploads.clear()
    q.clearReadCache()
    return
  q.issueHashes()
  if q.writing == nil and q.reading == nil and q.playing == nil:
    # Alternate between ready writes and queued reads so neither side
    # starves while seeding during a sustained download.
    if q.writeGrant == nil and q.preferRead and (q.uploads.len > 0 or q.playback.len > 0):
      client.issueReads()
    if q.reading == nil and q.playing == nil:
      client.issueBatch()
      # Once queued for a shared write slot, avoid parking a handed-off
      # permit behind an unrelated, potentially slow read on this drive.
      if q.writing == nil and q.writeGrant == nil and
          (q.uploads.len > 0 or q.playback.len > 0):
        client.issueReads()

proc diskWorker(client: TorrentClient): CpsVoidFuture {.cps.} =
  let q = client.disk
  while true:
    await lock(client.mtx)
    var idle = false
    try:
      await client.diskTurn()
      idle = q.jobs.len == 0 and q.uploads.len == 0 and q.playback.len == 0
      if idle: q.worker = nil
    finally:
      unlock(client.mtx)
    if idle: return
    if q.wake.isSet(): await cpsYield()
    else: await q.wake.wait()

proc kickDisk(client: TorrentClient) =
  let q = client.disk
  if q.worker == nil or q.worker.finished:
    let worker = client.diskWorker()
    worker.ensureShared()
    q.worker = worker
  else:
    q.wake.set()

proc drainDisk*(client: TorrentClient): CpsVoidFuture =
  ## Wait outside the client lock for the current queue to drain. Cancelling
  ## this wait cannot cancel the worker or close its storage prematurely.
  let q = client.disk
  if q == nil or q.worker == nil: return completedVoidFuture()
  completionView(q.worker)

proc queueDiskPiece(client: TorrentClient, pi: int, source: string,
                    web = false): CpsVoidFuture =
  let q = client.disk
  let pm = client.pieceMgr
  doAssert not q.full
  if q.resources != nil:
    let bytes = pm.pieces[pi].data.len
    if q.credits[web] == 0:
      # Direct callers that already own the lock (including fixtures) may
      # submit only when capacity is immediately available.
      let blocked = q.resources.reservePending(q.tickets[web], bytes)
      doAssert blocked == nil
    else:
      doAssert q.credits[web] == bytes
      q.credits[web] = 0
  let slot = addr q.sources[pi mod MaxRecentPieces]
  q.noteSource(pi, if web: "Web seed" else: source)
  let payload = DiskInput(index: pi, expected: pm.info.pieceCheck(pi),
                          data: move(pm.pieces[pi].data))
  let job = DiskPiece(payload: payload, source: source, submitted: getMonoTime(),
    summary: PieceVerification(pieceIndex: pi, optimistic: pm.pieces[pi].state == psOptimistic,
                               contributors: move(slot.labels)))
  if web:
    job.done = newCpsVoidFuture()
    job.done.ensureShared()
    result = job.done
  # Always accommodate a single legal piece, even on a small configured budget.
  q.maxPiece = max(q.maxPiece, pm.info.pieceLength)
  q.stats.queueLimit = max(q.stats.queueLimit, q.maxPiece)
  q.stats.queueBytes += payload.data.len
  if not job.summary.optimistic: q.ordinaryBytes += payload.data.len
  q.jobs.add(job)
  if q.full: q.space.clear()
  client.kickDisk()

proc queueDiskRead(client: TorrentClient, peer: PeerConn, index, offset, length: int,
                   requestedAt = 0.0) =
  let q = client.disk
  if not q.canQueueDiskRead(peer):
    client.rejectUpload(peer, index, offset, length)
    return
  let request = DiskUpload(peer: peer, index: index, offset: offset, length: length,
                           requestedAt: requestedAt)
  # On a paced uplink the disk queue is usually empty between requests.
  # Hand a resident block straight to the normal cancellable writer, without
  # allocating a queue turn and starting a disk coroutine just for a hit.
  # Never pass another reader, a pending write or a blocked upload.
  if q.worker == nil and q.uploads.len == 0 and q.playback.len == 0 and q.jobs.len == 0 and
      (q.resources == nil or q.resources.stats.cacheLimit > 0) and
      client.uploadBudget.queuedBytes <= MaxQueuedUploadBytes - length and
      client.available(request):
    var hit = q.cached(request, countMiss = false)
    if hit.len > 0:
      inc q.stats.cacheHits
      client.deliverRead(request, move(hit))
      return
  q.uploads.addLast(request)
  client.kickDisk()

proc pieceAdmission(client: TorrentClient, pi, incoming: int, web: bool,
                    evt = default(PeerEvent)): CpsVoidFuture =
  # Called with mtx held, before accepting a final block. Wait outside the
  # lock and retry here: a simultaneous web response can fill this client's
  # own queue, or a selection change can invalidate the incoming bytes.
  let q = client.disk
  if q == nil: return
  if client.state != csDownloading:
    if q.pendingPressure[web]: q.dropTicket(web)
    return
  if q.resources == nil and not q.full: return
  let pm = client.pieceMgr
  if pm != nil and pi >= 0 and pi < pm.totalPieces:
    let piece = addr pm.pieces[pi]
    if incoming > 0 and piece.state in {psPartial, psEmpty} and
       incoming >= piece.totalLength - piece.receivedBytes:
      if not web:
        # A recheck can invalidate the request while waiting. A one-block
        # piece would otherwise still appear complete to the length check.
        let peer = client.peers.getOrDefault(evt.peerAddr)
        let offset = evt.blockBegin.int
        if peer == nil or peer.connGeneration != evt.connGeneration or
            pm.blockLength(pi, offset) != incoming or
            piece[].blockAt(blockIndex(offset)).state == bsReceived or
            (pi, offset) notin peer.activeRequests:
          if q.pendingPressure[web]: q.dropTicket(web)
          return
      # Only a completing response can consume a disk slot. Drain already
      # requested partial blocks and stale replies while verification is
      # busy, so they cannot stall unrelated messages on the shared inbox.
      if q.full:
        if q.pendingPressure[web]: q.dropTicket(web)
        return q.space.wait()
      if q.resources == nil: return
      result = q.resources.reservePending(q.tickets[web], piece.totalLength)
      q.pendingPressure[web] = result != nil
      if result == nil: q.credits[web] = piece.totalLength
      elif client.state != csDownloading: q.dropTicket(web)
      return
  if q.pendingPressure[web]: q.dropTicket(web)

proc beginPlaybackRead(client: TorrentClient, fileIndex: int, offset: int64,
                       length: int, ticket: PlaybackTicket): CpsFuture[string] =
  # Validate the whole range in one synchronous step before issuing any
  # I/O. No scheduling decision may outlive the locked piece snapshot.
  let pm = client.pieceMgr
  if ticket.response.finished or client.state notin {csDownloading, csSeeding} or pm == nil or
      client.storageMgr == nil or fileIndex < 0 or fileIndex >= pm.info.files.len or
      not client.selectedFile(fileIndex, client.filePriorities.getOrDefault(fileIndex, "normal")) or
      length notin 1 .. 65536 or offset < 0 or offset > pm.info.files[fileIndex].length - length:
    raise newException(StorageError, "Playback range is unavailable")
  let start = pm.info.fileOffset(fileIndex) + offset
  let first = int(start div pm.info.pieceLength)
  let last = int((start + length - 1) div pm.info.pieceLength)
  for pi in first .. last:
    if pi >= pm.totalPieces or pm.pieces[pi].state != psVerified:
      raise newException(PlaybackPendingError, "Playback data has not been verified")
  if client.disk == nil:
    return playbackData(client.storageMgr, start, length)
  if client.disk.playback.len >= MaxPlaybackReads:
    raise newException(StorageError, "Too many pending playback requests")
  ticket.start = start
  ticket.length = length
  client.disk.playback.addLast(ticket)
  client.kickDisk()

proc submitPlaybackRead(client: TorrentClient, fileIndex: int, offset: int64,
                        length: int, ticket: PlaybackTicket): CpsVoidFuture {.cps.} =
  var data = ""
  await lock(client.mtx)
  try:
    let direct = client.beginPlaybackRead(fileIndex, offset, length, ticket)
    if direct != nil: data = await direct
  finally:
    unlock(client.mtx)
  # The queue owns playback completion when enabled. Direct reads return
  # at least one byte and can reply after releasing the storage lock.
  if data.len > 0:
    if client.state notin {csDownloading, csSeeding}:
      raise newException(StorageError, "Playback stopped")
    ticket.response.complete(data)

proc readPlayback*(client: TorrentClient, fileIndex: int, offset: int64,
                   length: int): CpsFuture[string] =
  ## Read 1..65536 bytes at a file-relative offset from verified pieces only.
  ## PlaybackPendingError signals that a valid range may be retried later.
  ## Up to 32 reads may be pending. Cancellation stops waiting without
  ## releasing storage during active I/O.
  # The response is also the cancellation signal. Cancelling it cannot
  # interrupt a lock owner or close storage during an in-flight read.
  let response = newCpsFuture[string]()
  response.ensureShared()
  response.pinFutureRuntime()
  let pending = client.submitPlaybackRead(fileIndex, offset, length, PlaybackTicket(response: response))
  pending.addCallback(proc() =
    if pending.hasError: response.fail(pending.getError())
  )
  response
