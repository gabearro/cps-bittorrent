## Private single-use fast-resume records. The cache is optional and disposable.
## A record is consumed before opening a payload for writes and only replaced
## after a clean stop. Loss, corruption or an I/O error costs a disk scan.

import std/[os, strutils, tables]
import metainfo, sha1
when defined(posix):
  import std/posix
else:
  import std/times

type
  # Native-endian, fixed-width values. The format is local to this machine.
  FileStamp = array[7, uint64]
  ScanSnapshot* = ref object
    ## Temporary observations also cover short files, missing paths and
    ## volumes unsuitable for durable checkpoints. Never serialize them.
    base*: string
    files: seq[FileStamp]
    selection: Table[int, FileStamp]  # Sparse instead of files during priority changes.
  ResumeTracker* = ref object
    base, path, header, volume: string
    fallbackReason*: string
    stamps: seq[FileStamp]
    unchanged*, dirty: seq[bool]
    freshSparse*: seq[bool]  # Only newly sized, originally empty files at startup.
    states: string
    loaded*, ready*: bool

const
  Magic = "CPSBT\x01"
  DigestSize = 20
  Unknown* = 0
  Missing* = 1
  Present* = 2
  Written* = 3  # transient until the client's verified bitfield is committed

proc appendNumber(data: var string, n: int64) =
  let offset = data.len
  data.setLen(offset + sizeof(n))
  copyMem(addr data[offset], unsafeAddr n, sizeof(n))

proc appendString(data: var string, s: string) =
  data.appendNumber(s.len)
  data.add(s)

proc digest(data: string): string =
  let hash = sha1(data)
  result = newString(DigestSize)
  copyMem(addr result[0], unsafeAddr hash[0], DigestSize)

proc fingerprint(info: TorrentInfo, base, volume: string): string =
  # Bind geometry and hashes explicitly, including caller-built TorrentInfo.
  var data = info.infoHashHex
  data.appendString(base)
  data.appendString(volume)
  data.appendString(info.name)
  data.appendNumber(info.pieceLength)
  data.appendNumber(info.totalLength)
  data.appendNumber(info.pieceCount)
  data.appendNumber(info.files.len)
  data.add(digest(info.pieces))
  data.appendNumber(info.metaVersion)
  if info.metaVersion == 2:
    for b in info.infoHashV2: data.add(char(b))
  for file in info.files:
    data.appendString(file.path)
    data.appendNumber(file.length)
    if info.hasShortTails: data.appendNumber(file.padLength)
    if info.metaVersion == 2:
      for b in file.piecesRoot: data.add(char(b))
  Magic & digest(data)

when defined(posix):
  var noFollow {.importc: "O_NOFOLLOW", header: "<fcntl.h>".}: cint
  proc renameCheckpoint(source, destination: cstring): cint {.importc: "rename", header: "<stdio.h>".}

  proc coarseChangeTime(s: Stat): bool {.inline.} =
    # FAT-family timestamps can report nonzero nanoseconds rounded to
    # 10 ms. A second write during that tick would leave a stale signature.
    s.st_ctim.tv_nsec mod 10_000_000 == 0

  proc observation(s: Stat): FileStamp =
    [s.st_dev.uint64, s.st_ino.uint64, s.st_size.uint64,
     s.st_mtim.tv_sec.uint64, s.st_mtim.tv_nsec.uint64,
     s.st_ctim.tv_sec.uint64, s.st_ctim.tv_nsec.uint64]

  proc stamp(s: Stat): FileStamp =
    # Without a regular, uniquely named inode and a fine-grained status
    # change time we cannot distinguish edits which preserved mtime.
    if not S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_ino == 0 or
        s.coarseChangeTime: return
    s.observation

  proc stamp(fd: cint): FileStamp =
    var s: Stat
    if fstat(fd, s) == 0: result = s.stamp

  proc sync(fd: cint): bool =
    while fsync(fd) < 0:
      if osLastError().int != EINTR: return false
    true

  proc syncFolder(path: string): bool =
    let dir = posix.open(path.parentDir.cstring, O_RDONLY or O_CLOEXEC)
    if dir < 0: return false
    defer: discard posix.close(dir)
    dir.sync()

  proc consume(tracker: ResumeTracker) =
    let path = tracker.path
    let fd = posix.open(path.cstring, O_RDONLY or O_NONBLOCK or O_CLOEXEC or noFollow)
    if fd < 0: return
    defer: discard posix.close(fd)
    var s: Stat
    if fstat(fd, s) < 0 or not S_ISREG(s.st_mode): return
    # Remove the clean marker durably *before* trusting any of its bits.
    if unlink(path.cstring) != 0 or not syncFolder(path): return
    let start = tracker.header.len
    let bitmap = start + sizeof(FileStamp) * tracker.stamps.len
    let size = bitmap + tracker.states.len
    if s.st_size.int64 != size + DigestSize: return
    var raw = newString(size + DigestSize)
    var offset = 0
    while offset < raw.len:
      let count = posix.read(fd, addr raw[offset], raw.len - offset)
      if count < 0 and osLastError().int == EINTR: continue
      if count <= 0: return
      offset += count
    let checksum = raw[size .. ^1]
    raw.setLen(size)
    if not raw.startsWith(tracker.header) or digest(raw) != checksum: return
    if bitmap > start:
      copyMem(addr tracker.stamps[0], addr raw[start], bitmap - start)
    if size > bitmap:
      copyMem(addr tracker.states[0], addr raw[bitmap], size - bitmap)
    tracker.loaded = true

  proc publish(path, raw: string): bool =
    var temporary = path.parentDir / ".resume-XXXXXX"
    var fd = mkstemp(cast[cstring](addr temporary[0]))
    if fd < 0: return false
    var published = false
    defer:
      if fd >= 0: discard posix.close(fd)
      if not published: discard unlink(temporary.cstring)
    var offset = 0
    while offset < raw.len:
      let count = posix.write(fd, unsafeAddr raw[offset], raw.len - offset)
      if count < 0 and osLastError().int == EINTR: continue
      if count <= 0: return false
      offset += count
    if not fd.sync(): return false
    let status = posix.close(fd)
    fd = -1
    if status != 0 or renameCheckpoint(temporary.cstring, path.cstring) != 0: return false
    published = true
    syncFolder(path)

proc startResume*(info: TorrentInfo, base, directory, volume: string): ResumeTracker =
  ## Run before any creation, preallocation or repair of the payload.
  when defined(posix):
    if directory.len == 0 or info.pieceCount == 0 or not info.layersComplete: return
    try:
      let root = base.absolutePath.normalizedPath
      let cache = directory.expandTilde.absolutePath.normalizedPath
      if cache == root or cache.startsWith(root & DirSep): return
      # A user-selected download folder can alias the application's cache
      # through a symlink. Never consume a payload file as a checkpoint.
      if dirExists(root):
        let payload = root.expandFilename.normalizedPath
        var existing = cache
        while existing.len > 0 and not dirExists(existing): existing = existing.parentDir
        if existing.len == 0: return
        let resolved = existing.expandFilename.normalizedPath
        if resolved == payload or resolved.startsWith(payload & DirSep): return
      createDir(cache)
      let path = cache / (info.infoHashHex & ".resume")
      result = ResumeTracker(base: root, path: path, volume: volume,
        header: fingerprint(info, root, volume),
        states: repeat('\0', (info.pieceCount + 3) div 4),
        stamps: newSeq[FileStamp](info.files.len),
        dirty: newSeq[bool](info.files.len),
        unchanged: newSeq[bool](info.files.len))
      result.consume()
    except CatchableError:
      result = nil

when not defined(posix):
  proc observation(status: FileInfo): FileStamp =
    [status.id.device.uint64, status.id.file.uint64, status.size.uint64,
     status.lastWriteTime.toUnix.uint64, status.lastWriteTime.nanosecond.uint64, 0'u64, 0'u64]

proc pathStamp(base: string, file: FileEntry, flush: bool,
               observe = false): tuple[value, seen: FileStamp, coarse: bool] =
  let path = base / file.path
  when defined(posix):
    var s: Stat
    if lstat(path.cstring, s) != 0: return
    if observe:
      # Ordinary downloads open the target of an alias, but an alias must
      # never qualify for checkpoint reuse.
      if S_ISLNK(s.st_mode):
        if stat(path.cstring, s) == 0: result.seen = s.observation
        return
      result.seen = s.observation
    result.coarse = file.length > 0 and S_ISREG(s.st_mode) and s.coarseChangeTime
    if s.st_size.int64 != file.length: return
    result.value = s.stamp
    if flush and result.value != default(FileStamp):
      let fd = posix.open(path.cstring, O_RDONLY or O_NONBLOCK or O_CLOEXEC or noFollow)
      if fd < 0:
        result.value = default(FileStamp)
        return
      defer: discard posix.close(fd)
      if not fd.sync() or fd.stamp != result.value: result.value = default(FileStamp)
  else:
    if observe:
      try:
        result.seen = getFileInfo(path).observation
      except OSError: discard

proc recordSparseFile*(tracker: ResumeTracker, index: int, f: File) =
  ## Record the identity immediately after this open created a zero-filled
  ## file. A later path replacement or edit invalidates that observation.
  when defined(posix):
    let current = getFileHandle(f).cint.stamp
    if current == default(FileStamp): return
    if tracker.freshSparse.len == 0: tracker.freshSparse.setLen(tracker.stamps.len)
    tracker.freshSparse[index] = true
    tracker.stamps[index] = current

proc beginValidation*(tracker: ResumeTracker, info: TorrentInfo, fast: bool,
                      cancelled: proc(): bool {.gcsafe.},
                      scan: ScanSnapshot = nil): bool =
  ## A live check needs its own view even with no checkpoint. Collect both
  ## observations in one metadata pass on the warm path.
  if scan != nil: scan.files.setLen(info.files.len)
  if tracker == nil and scan == nil: return true
  let base = if tracker != nil: tracker.base else: scan.base
  if tracker != nil:
    tracker.ready = false
    tracker.fallbackReason = ""
  if tracker != nil and not fast:
    # A missing destination may still have a checkpoint from an older
    # copy. No prior piece state applies to a new directory.
    tracker.loaded = false
    if tracker.states.len > 0: zeroMem(addr tracker.states[0], tracker.states.len)
  var coarse, reusable = false
  for i in 0 ..< info.files.len:
    if cancelled != nil and cancelled(): return false
    let file {.cursor.} = info.files[i]
    let (current, seen, rounded) = base.pathStamp(file, false, observe = scan != nil)
    if scan != nil: scan.files[i] = seen
    if tracker == nil: continue
    coarse = coarse or rounded
    reusable = reusable or (file.length > 0 and current != default(FileStamp))
    let matches = current != default(FileStamp) and tracker.stamps[i] == current
    if tracker.freshSparse.len > 0 and tracker.freshSparse[i]:
      tracker.freshSparse[i] = matches
      tracker.unchanged[i] = false
    else:
      tracker.unchanged[i] = tracker.loaded and matches
    tracker.stamps[i] = current
  # A single rounded timestamp on a fine-grained filesystem should only
  # invalidate its own file. If none are reusable, avoid maintaining and
  # syncing a checkpoint that cannot validate any payload on restart.
  if coarse and not reusable:
    tracker.fallbackReason = "Coarse file timestamps require verification."
  true

proc observeSelection*(scan: ScanSnapshot, file: FileEntry, index: int) =
  ## Keep the first observation even when several checked pieces overlap
  ## this file. Demotions and unverified pieces need no observations.
  if index notin scan.selection:
    scan.selection[index] = scan.base.pathStamp(file, false, observe = true).seen

iterator observedFiles*(scan: ScanSnapshot): int =
  ## Visit each payload path covered by a selection change exactly once.
  for index in scan.selection.keys: yield index

proc unchanged*(scan: ScanSnapshot, file: FileEntry, index: int): bool =
  ## Compare this path with the first observation or the most recent
  ## verified promotion at the same file index.
  let expected = if scan.files.len > 0: scan.files[index] else: scan.selection[index]
  scan.base.pathStamp(file, false, observe = true).seen == expected

proc recordPromotion*(scan: ScanSnapshot, index: int, f: File) =
  ## Observe the handle we actually flushed, never a later path replacement.
  when defined(posix):
    var status: Stat
    if fstat(getFileHandle(f).cint, status) != 0: raiseOSError(osLastError())
    let observed = status.observation
  else:
    let observed = f.getFileInfo().observation
  if scan.files.len > 0: scan.files[index] = observed
  else: scan.selection[index] = observed

proc safeToRestore*(tracker: ResumeTracker, info: TorrentInfo,
                    cancelled: proc(): bool {.gcsafe.}): bool =
  ## Revalidate checkpoint shortcuts only. A complete disk scan checks every
  ## observed file using its independent ScanSnapshot, including cache misses.
  for i in 0 ..< info.files.len:
    if cancelled != nil and cancelled(): return false
    if tracker.unchanged[i] or (tracker.freshSparse.len > 0 and tracker.freshSparse[i]):
      if tracker.stamps[i] == default(FileStamp) or
         tracker.base.pathStamp(info.files[i], false).value != tracker.stamps[i]:
        return false
  true

proc beforeWrite*(tracker: ResumeTracker, index: int, f: File) =
  ## Check that the open handle still refers to the last observed contents.
  ## A concurrent edit forces a full check of the affected file next time.
  when defined(posix):
    if tracker.stamps[index] != default(FileStamp) and
        getFileHandle(f).cint.stamp != tracker.stamps[index]:
      tracker.stamps[index] = default(FileStamp)

proc afterWrite*(tracker: ResumeTracker, index: int, f: File, flushed: bool) =
  ## Track the new file stamp only after a checked flush. Any uncertainty
  ## stays sticky until the next complete verification.
  when defined(posix):
    tracker.dirty[index] = true
    if tracker.stamps[index] == default(FileStamp): return
    tracker.stamps[index] = if flushed: getFileHandle(f).cint.stamp else: default(FileStamp)

proc state*(tracker: ResumeTracker, piece: int): int {.inline.} =
  ## Read the two-bit verification state for a piece in this session.
  (ord(tracker.states[piece shr 2]) shr ((piece and 3) * 2)) and 3

proc remember*(tracker: ResumeTracker, piece: int, state: int) {.inline.} =
  ## Replace one piece's state without affecting adjacent pieces.
  let index = piece shr 2
  let shift = (piece and 3) * 2
  tracker.states[index] = char((ord(tracker.states[index]) and not (3 shl shift)) or (state shl shift))

proc saveResume*(tracker: ResumeTracker, info: TorrentInfo): bool =
  ## Called after checked flush and close, while the destination is reserved.
  when defined(posix):
    if not tracker.ready or tracker.header != fingerprint(info, tracker.base, tracker.volume): return
    tracker.ready = false
    let start = tracker.header.len
    let count = tracker.stamps.len * sizeof(FileStamp)
    var raw = newStringOfCap(start + count + tracker.states.len + DigestSize)
    raw.add(tracker.header)
    raw.setLen(start + count)
    for i in 0 ..< info.files.len:
      let current = tracker.base.pathStamp(info.files[i], tracker.dirty[i]).value
      if current != tracker.stamps[i]:
        tracker.stamps[i] = default(FileStamp)
    if count > 0: copyMem(addr raw[start], addr tracker.stamps[0], count)
    raw.add(tracker.states)
    raw.add(digest(raw))
    result = publish(tracker.path, raw)
