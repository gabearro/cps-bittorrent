## Full scans only. The owner lends a validated descriptor, disjoint slices
## of one reusable buffer and value-only hash inputs until dispatch returns.
## Workers never touch stdio, the session, or Nim-managed references.

const
  MaxScanLanes = 3
  MaxScanBatchBytes = 8 * 1024 * 1024

type
  ScanJob = object
    fd: cint
    offset: int64
    bytesRead: int
    data: ptr UncheckedArray[char]
    check: PieceCheck
    matched, failed: bool
  ScanJobs = array[MaxScanLanes, ScanJob]

proc dispatchApply(count: csize_t, queue, context: pointer,
                   work: proc(ctx: pointer, index: csize_t) {.cdecl, gcsafe, raises: [].})
    {.importc: "dispatch_apply_f", header: "<dispatch/dispatch.h>".}
var automaticQueue {.importc: "DISPATCH_APPLY_AUTO", header: "<dispatch/dispatch.h>".}: pointer

proc checkScanJob(ctx: pointer, index: csize_t) {.cdecl, gcsafe, raises: [].} =
  let job = addr cast[ptr ScanJobs](ctx)[][index]
  job.bytesRead = readScanAt(job.fd, job.data, job.check.size, job.offset)
  if job.bytesRead != job.check.size: return
  try:
    job.matched = job.check.checkPiece(job.data.toOpenArray(0, job.check.size - 1))
  except CatchableError:
    # Never unwind through libdispatch or treat a digest failure as bad data.
    job.failed = true

proc tryScanBatch(sm: StorageManager, start: int, readOnly: bool,
                  buf: var string, verified: var seq[bool]): int =
  let size = sm.info.pieceLength
  if sm.scanWorker == nil or sm.resume != nil or
      size < 64 * 1024 or size > MaxScanBatchBytes div 2 or
      sm.fileStarts.len == 0 or start + 1 >= verified.len:
    return
  # Never cross a file boundary, alignment pad or short final piece.
  let offset = start.int64 * size
  let index = sm.findStartFile(offset)
  if sm.scanMissingFile == index + 1: return
  let first = offset - sm.fileStarts[index]
  let remaining = sm.info.files[index].length - first
  var limit = min(min(verified.len - start, int(remaining div size)),
                  min(MaxScanLanes, MaxScanBatchBytes div size))
  # Reconstruction and promotion belong to the ordinary one-piece path.
  # A single shared boundary need not serialize the rest of a large file.
  if sm.parts.len > 0:
    for i in 0 ..< limit:
      if sm.parts.hasKey(start + i):
        limit = i
        break
  if limit < 2: return
  var lanes = 1
  defer:
    for i in 1 ..< lanes: discard sm.scanWorker(false)
  while lanes < limit and sm.scanWorker(true): inc lanes
  if lanes == 1: return
  let f = sm.fileHandle(index, create = false, readOnly = readOnly)
  if f == nil:
    sm.scanMissingFile = index + 1
    return
  let slot = addr sm.slots[index mod MaxOpenFiles]
  defer:
    if slot.transient: discard sm.closeSlot(slot)
  let fd = getFileHandle(f).cint
  sm.adviseScan(fd, index, first)
  var jobs: ScanJobs
  if buf.len < lanes * size: buf.setLen(lanes * size)
  for i in 0 ..< lanes:
    jobs[i].check = sm.info.pieceCheck(start + i)
    if jobs[i].check.size != size: return
    jobs[i].data = cast[ptr UncheckedArray[char]](addr buf[i * size])
    jobs[i].fd = fd
    jobs[i].offset = first + i * size
  dispatchApply(lanes.csize_t, automaticQueue, addr jobs, checkScanJob)
  for i in 0 ..< lanes:
    if jobs[i].failed: raise newException(StorageError, "Cannot verify piece " & $(start + i))
    checkScanRead(jobs[i].bytesRead)
    if jobs[i].bytesRead == size:
      sm.hashedBytes += size
      verified[start + i] = jobs[i].matched
    else:
      sm.scanMissingFile = index + 1
  lanes
