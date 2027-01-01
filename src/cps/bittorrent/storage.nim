## Disk storage for BitTorrent downloads.
##
## Maps pieces to file regions and handles reading/writing to disk.
## Supports both single-file and multi-file torrents.

import std/[atomics, os, strutils, sets, tables, tempfiles]
from std/times import Time
import metainfo
import fast_resume
import sha1
import cps/private/spinlock
when defined(posix):
  from std/posix import Stat, stat, lstat, fstat, S_ISREG, S_ISDIR, rmdir,
    O_RDONLY, O_CLOEXEC, O_NONBLOCK, ENOENT, EACCES, EPERM, pread, Off, EINTR
  var sourceNoFollow {.importc: "O_NOFOLLOW", header: "<fcntl.h>".}: cint

# std/syncio.flushFile discards the return code, including delayed write errors.
proc flushChecked(f: File): cint {.importc: "fflush", header: "<stdio.h>".}
proc closeChecked(f: File): cint {.importc: "fclose", header: "<stdio.h>".}

# Keep a bounded, direct-mapped cache. Hundreds of file entries should not
# consume all descriptors needed by the listener, peer sockets and trackers.
const MaxOpenFiles = 32

type
  ScanWorkerPermit* = proc(acquire: bool): bool {.closure, gcsafe.}
    ## Optional gate for extra workers during a full macOS AtomicARC scan. The
    ## blocking scan thread tries acquire=true without waiting, then calls
    ## with false once per successful acquisition after the batch joins.

  FileCacheBudget* = ref object
    ## Shared across storage managers. Individual managers still require
    ## serialized access, but different managers may run on different workers.
    limit: int
    held: Atomic[int]

  SeedSourceKind* = enum
    sskNone, sskFile, sskFolder

  FileIdentity = tuple[device: DeviceId, file: FileId]

  SourceStamp = object
    id: tuple[device: DeviceId, file: FileId]
    when defined(posix):
      modified, changed: tuple[seconds: int64, nanos: int32]
    else:
      modified: Time

  FileSlot = object
    index: int
    handle: File
    writable: bool
    transient: bool
    cachedPath: string
    identity: tuple[device: DeviceId, file: FileId]

  FileRegion = object
    fileIndex: int
    offset: int64
    length: int

  PartStamp = tuple[id: FileIdentity, size: int64, modified: Time]

  ResumeStats* = object
    ## Latest completed disk scan. A miss means no checkpoint state was
    ## reused. Absent, truncated or newly sparse ranges may require no
    ## payload hash, so bytesHashed can be less than the size of all misses.
    hits*, misses*: int
    bytesSkipped*, bytesHashed*: int64
    checkpointLoaded*, checkpointSaved*: bool
    fallbackReason*: string  ## Filesystem limitation, empty on ordinary cache misses.

  StorageManager* = ref object
    baseDir*: string
    info*: TorrentInfo
    seedSource: SeedSourceKind
    sourceStamps: seq[SourceStamp]
    payloadIds: seq[FileIdentity]
    opened: bool
    scanPosition: Atomic[int]  # 0 when idle, otherwise one-based current piece
    scanMissingFile: int       # one-based, valid only during a sequential disk check
    resume: ResumeTracker
    statsLock: SpinLock
    stats: ResumeStats
    hashedBytes: int64
    fileCacheBudget: FileCacheBudget
    slots: array[MaxOpenFiles, FileSlot]
    fileStarts: seq[int64]  ## Cached cumulative file start offsets
    selected: seq[bool]      # Empty means all files.
    selectionVersion: Atomic[uint64]
    partsDir: string
    parts: Table[int, Table[int, PartStamp]]  # Piece index -> skipped file index -> stamp
    when defined(macosx):
      mountRoot, expectedVolumeId: string
      mountDevice: DeviceId
      mountActive: bool
      volatileFileIds: bool
      scanWorker: ScanWorkerPermit
      scanAheadFile: int
      scanAheadEnd: int64

  StorageError* = object of CatchableError

when defined(macosx):
  # getattrlist returns the requested attributes in bitmap order. Request the
  # returned-attribute set too, since some filesystems do not expose a UUID.
  type
    AttrList {.importc: "struct attrlist", header: "<sys/attr.h>".} = object
      bitmapcount: uint16
      commonattr, volattr: uint32
    AttrSet {.importc: "attribute_set_t", header: "<sys/attr.h>".} = object
      volattr: uint32
    VolumeReply = object
      length: uint32
      returned: AttrSet
      uuid: array[16, byte]
    VolumeCaps {.importc: "vol_capabilities_attr_t", header: "<sys/attr.h>".} = object
      capabilities, valid: array[4, uint32]
    CapsReply = object
      length: uint32
      returned: AttrSet
      caps: VolumeCaps

  var
    BitmapCount {.importc: "ATTR_BIT_MAP_COUNT", header: "<sys/attr.h>".}: uint16
    ReturnedAttrs {.importc: "ATTR_CMN_RETURNED_ATTRS", header: "<sys/attr.h>".}: uint32
    VolumeInfo {.importc: "ATTR_VOL_INFO", header: "<sys/attr.h>".}: uint32
    VolumeUuid {.importc: "ATTR_VOL_UUID", header: "<sys/attr.h>".}: uint32
    VolumeCapabilities {.importc: "ATTR_VOL_CAPABILITIES", header: "<sys/attr.h>".}: uint32
    FormatIndex {.importc: "VOL_CAPABILITIES_FORMAT", header: "<sys/attr.h>".}: cint
    SparseFiles {.importc: "VOL_CAP_FMT_SPARSE_FILES", header: "<sys/attr.h>".}: uint32
    PersistentObjectIds {.importc: "VOL_CAP_FMT_PERSISTENTOBJECTIDS", header: "<sys/attr.h>".}: uint32
    CaseSensitive {.importc: "VOL_CAP_FMT_CASE_SENSITIVE", header: "<sys/attr.h>".}: uint32

  proc getattrlist(path: cstring, request, reply: pointer, size: csize_t, flags: cuint): cint
    {.importc, header: "<unistd.h>".}

  proc volumeRoot(path: string): string =
    let normalized = path.normalizedPath
    if normalized == "/Volumes":
      raise newException(StorageError, "Choose a mounted drive inside /Volumes.")
    if normalized.startsWith("/Volumes/"):
      let sep = normalized.find('/', "/Volumes/".len)
      result = if sep < 0: normalized else: normalized[0 ..< sep]

  proc volumeUuidAt(root: string): string =
    var request: AttrList
    zeroMem(addr request, sizeof(request))
    request.bitmapcount = BitmapCount
    request.commonattr = ReturnedAttrs
    request.volattr = VolumeInfo or VolumeUuid
    var reply: VolumeReply
    if getattrlist(root.cstring, addr request, addr reply, sizeof(reply).csize_t, 0) == 0 and
       reply.length >= sizeof(reply).uint32 and (reply.returned.volattr and VolumeUuid) != 0 and
       reply.uuid != default(array[16, byte]):
      for b in reply.uuid: result.add(toHex(b, 2))

  proc volumeCapabilitiesAt(root: string): VolumeCaps =
    var request: AttrList
    zeroMem(addr request, sizeof(request))
    request.bitmapcount = BitmapCount
    request.commonattr = ReturnedAttrs
    request.volattr = VolumeInfo or VolumeCapabilities
    var reply: CapsReply
    if getattrlist(root.cstring, addr request, addr reply, sizeof(reply).csize_t, 0) == 0 and
       reply.length >= sizeof(reply).uint32 and (reply.returned.volattr and VolumeCapabilities) != 0:
      result = reply.caps

  proc explicitlyUnsupported(caps: VolumeCaps, flag: uint32): bool =
    (caps.valid[FormatIndex] and flag) != 0 and (caps.capabilities[FormatIndex] and flag) == 0

  proc checkDrivePermission(code: OSErrorCode, root: string) =
    if code == OSErrorCode(EACCES) or code == OSErrorCode(EPERM):
      raise newException(StorageError, "Access denied on " & root &
        ". Check folder permissions and macOS access to removable volumes, then retry.")

  proc mountedDevice(root: string): DeviceId =
    # A directory can outlive a disconnected drive. Never treat that
    # directory on the startup disk as the requested volume.
    try:
      let mounted = getFileInfo(root, followSymlink = false)
      if mounted.kind == pcDir and mounted.id.device != getFileInfo(root.parentDir).id.device:
        return mounted.id.device
    except OSError as err:
      checkDrivePermission(OSErrorCode(err.errorCode), root)
      raise newException(StorageError, "Cannot access " & root & ". Reconnect the drive and retry. " & err.msg)
    raise newException(StorageError, "No drive is mounted at " & root & ". Reconnect it and retry.")

  proc acceptVolume(sm: StorageManager, device: DeviceId, id: string) =
    if sm.expectedVolumeId.len > 0 and id != sm.expectedVolumeId:
      raise newException(StorageError, "Cannot confirm the original drive at " &
        sm.mountRoot & ". Reconnect it and retry.")
    if sm.mountActive and sm.mountDevice != device:
      raise newException(StorageError, "Drive changed at " & sm.mountRoot & ". Retry to recheck the files.")
    sm.expectedVolumeId = id
    sm.mountDevice = device
    sm.mountActive = true

  proc checkVolume(sm: StorageManager) =
    if sm.mountRoot.len > 0:
      let device = mountedDevice(sm.mountRoot)
      sm.acceptVolume(device, volumeUuidAt(sm.mountRoot))

  proc createVolumeDirs(sm: StorageManager, dir: string) =
    # Only create descendants. A recursive createDir could recreate the
    # missing mount point if the drive disappears between checks.
    let normalized = dir.normalizedPath
    if normalized == sm.mountRoot: return
    if not normalized.startsWith(sm.mountRoot & "/"):
      raise newException(StorageError, "Download folder is outside " & sm.mountRoot)
    var child = sm.mountRoot
    for component in normalized[sm.mountRoot.len + 1 .. ^1].split('/'):
      child = child / component
      if not dirExists(child):
        try:
          discard existsOrCreateDir(child)
        except OSError as err:
          checkDrivePermission(OSErrorCode(err.errorCode), sm.mountRoot)
          raise

proc storageVolumeId*(path: string): string =
  ## Check the mount for a macOS /Volumes download path and return an opaque
  ## ID to save with the transfer. Raises StorageError for a missing mount.
  ## Returns an empty string on other platforms, for local folders, or when
  ## the filesystem has no UUID. Call on the blocking pool for GUI use.
  when defined(macosx):
    let root = volumeRoot(path)
    if root.len > 0:
      discard mountedDevice(root)
      result = volumeUuidAt(root)

proc newFileCacheBudget*(limit: int): FileCacheBudget =
  ## Cap retained payload handles across all managers using this budget.
  ## A nonpositive limit disables caching. When full, each active worker
  ## may open one additional payload file for the duration of a region.
  FileCacheBudget(limit: max(0, limit))

proc tryRetain(budget: FileCacheBudget): bool =
  # Reserve only after open succeeds. No atomics on a cached handle hit.
  if budget == nil: return true
  var used = budget.held.load(moRelaxed)
  while used < budget.limit:
    if budget.held.compareExchangeWeak(used, used + 1, moRelaxed, moRelaxed):
      return true

proc newStorageManager*(info: TorrentInfo, baseDir: string,
                        expectedVolumeId = "", seedSource = sskNone,
                        fileCacheBudget: FileCacheBudget = nil,
                        scanWorker: ScanWorkerPermit = nil): StorageManager =
  ## Create a new storage manager.
  ## Supply a previously saved storageVolumeId to require the same drive.
  ## For sskFile, baseDir is the original file named by info.name. For
  ## sskFolder it is the original directory containing the declared paths.
  ## Both modes require every original file, including skipped and empty
  ## files. They never repair files, use boundary fragments or save resume
  ## records. Reopening or rechecking always hashes the entire source.
  ## Keep originals unchanged while seeding. Subsequent reads check file
  ## identity, size and timestamps, which may have limited resolution.
  ## Choose the actual source, without symlinks at or below its root.
  ## Share a fileCacheBudget to limit retained handles across torrents.
  ## Without one, only this manager's own cache size applies.
  ## Without a scanWorker gate, disk scans hash one piece at a time.
  result = StorageManager(
    baseDir: baseDir,
    seedSource: seedSource,
    fileCacheBudget: fileCacheBudget,
    info: info,
    fileStarts: newSeq[int64](info.files.len)
  )
  if seedSource != sskNone:
    result.baseDir.normalizePathEnd(trailingSep = false)
  result.statsLock.initSpinLock()
  when defined(macosx):
    result.mountRoot = volumeRoot(baseDir)
    result.expectedVolumeId = expectedVolumeId
    result.scanWorker = scanWorker
  var offset: int64 = 0
  var roots: HashSet[string]
  for i in 0 ..< info.files.len:
    let fe {.cursor.} = info.files[i]
    result.fileStarts[i] = offset
    offset += fe.length + fe.padLength
    # Avoid a collision even on a case-insensitive disk or when the torrent
    # declares a directory with the usual name for our boundary fragments.
    if fe.path.startsWith("."):
      let path = fe.path.replace('\\', '/').normalizedPath
      let first = path.split({'/', '\\'}, 1)[0]
      when defined(macosx):
        roots.incl(payloadPathKey(first, ignoreCase = true))
      else:
        roots.incl(first.toLowerAscii())
  let prefix = ".cps-parts-" & info.infoHashHex
  var name = prefix
  var suffix = 0
  while name in roots:
    inc suffix
    name = prefix & "-" & $suffix
  result.partsDir = baseDir / name

proc validatePath(filePath: string) =
  ## Reject file paths that could escape the base directory.
  if filePath.len == 0:
    raise newException(StorageError, "empty file path in torrent")
  if filePath.startsWith("/") or filePath.startsWith("\\"):
    raise newException(StorageError, "absolute path in torrent: " & filePath)
  if filePath.len >= 2 and filePath[1] == ':':
    raise newException(StorageError, "absolute path in torrent: " & filePath)
  for component in filePath.split({'/', '\\'}):
    if component == "..":
      raise newException(StorageError, "path traversal in torrent: " & filePath)

proc validateLayout(sm: StorageManager): bool =
  # Callers can supply TorrentInfo directly, bypassing metainfo parsing.
  # Return whether pre-sizing with a final zero byte is appropriate.
  result = true
  let info {.cursor.} = sm.info
  if sm.seedSource != sskNone:
    if sm.baseDir.len == 0 or info.files.len == 0:
      raise newException(StorageError, "Choose the original file or folder to seed.")
    if sm.seedSource == sskFile and
       (info.files.len != 1 or info.files[0].path != info.name or
        sm.baseDir.extractFilename != info.name):
      raise newException(StorageError, "Choose the original file named " & info.name &
        " or select the source folder for a multi-file torrent.")
  for file in info.files: validatePath(file.path)
  var ignoreCase = false
  when defined(macosx):
    sm.checkVolume()
    if sm.mountRoot.len > 0 or info.files.len > 1:
      var root = sm.mountRoot
      if root.len == 0:
        root = sm.baseDir.absolutePath
        while not dirExists(root):
          let parent = root.parentDir
          if parent.len == 0 or parent == root: break
          root = parent
      let caps = volumeCapabilitiesAt(root)
      ignoreCase = caps.explicitlyUnsupported(CaseSensitive)
      sm.volatileFileIds = caps.explicitlyUnsupported(PersistentObjectIds)
      # Writing the final byte on exFAT can allocate the entire payload
      # before the first block arrives. Probe once for this open, keeping
      # APFS sparse files and the existing behavior on unknown volumes.
      result = not caps.explicitlyUnsupported(SparseFiles)
  try: validatePayloadPaths(info.files, ignoreCase, forStorage = true)
  except MetainfoError as err: raise newException(StorageError, err.msg)

proc closeSlot(sm: StorageManager, slot: ptr FileSlot): cint =
  if slot.handle == nil: return
  result = closeChecked(slot.handle)
  slot.handle = nil
  reset(slot.cachedPath)
  if not slot.transient and sm.fileCacheBudget != nil:
    discard sm.fileCacheBudget.held.fetchSub(1, moRelaxed)
  slot.transient = false

proc hasStableFileIds(sm: StorageManager): bool {.inline.} =
  when defined(macosx): not sm.volatileFileIds
  else: true

proc dropHandles(sm: StorageManager) =
  for slot in sm.slots.mitems:
    discard sm.closeSlot(addr slot)

proc closeFiles*(sm: StorageManager) =
  ## Close all cached handles and disable reads and writes until reopened.
  sm.opened = false
  sm.dropHandles()
  sm.parts.clear()
  reset(sm.sourceStamps)
  reset(sm.payloadIds)
  sm.resume = nil
  when defined(macosx): sm.mountActive = false

proc selectedFile(mask: seq[bool], index: int): bool {.inline.} =
  mask.len == 0 or mask[index]

proc selectionRevision*(sm: StorageManager): uint64 {.inline.} =
  ## Changes when opening the files or committing a selection. Compare only
  ## within this manager, even if the old and new sets have equal byte totals.
  sm.selectionVersion.load(moRelaxed)

proc payloadPath(sm: StorageManager, index: int): string =
  if sm.seedSource == sskFile: sm.baseDir
  else: sm.baseDir / sm.info.files[index].path

proc allocatedForSelection*(sm: StorageManager, selected: seq[bool], expectedVolumeId: string,
                            deviceId: uint64 = 0): int64 =
  ## Measure allocation for an immutable mask on a worker. Only immutable
  ## layout fields are read, so this may overlap writes or a priority edit.
  ## Empty masks select all files. Unknown and absent mounts count as zero.
  if sm == nil or (selected.len > 0 and selected.len != sm.info.files.len): return 0
  when defined(posix) and compiles(default(Stat).st_blocks):
    when defined(macosx):
      var mounted = deviceId
      if sm.mountRoot.len > 0:
        try:
          mounted = sm.mountRoot.mountedDevice.uint64
          if (deviceId != 0 and mounted != deviceId) or
              (expectedVolumeId.len > 0 and sm.mountRoot.volumeUuidAt != expectedVolumeId):
            return 0
        except StorageError:
          return 0
    for i in 0 ..< sm.info.files.len:
      let file {.cursor.} = sm.info.files[i]
      if file.length <= 0 or not selected.selectedFile(i): continue
      validatePath(file.path)
      var status: Stat
      let path = sm.payloadPath(i)
      if lstat(path.cstring, status) != 0 or not S_ISREG(status.st_mode): continue
      when defined(macosx):
        if mounted != 0 and status.st_dev.uint64 != mounted: continue
      # st_blocks is in 512-byte units even when the filesystem uses larger
      # blocks. Slack in small files must not offset another file's needs.
      if status.st_blocks.int64 > 0:
        result += min(file.length, min(status.st_blocks.int64, high(int64) div 512) * 512)

proc allocatedWantedBytes*(sm: StorageManager): int64 =
  ## Estimate disk blocks already allocated to selected files, including
  ## preallocation. Run on a worker while the selection is stable.
  when defined(macosx):
    sm.allocatedForSelection(sm.selected, sm.expectedVolumeId,
      if sm.mountActive: sm.mountDevice.uint64 else: 0'u64)
  else: sm.allocatedForSelection(sm.selected, "")

proc ensureDirectory(sm: StorageManager, dir: string) =
  when defined(macosx):
    if sm.mountRoot.len > 0:
      sm.checkVolume()
      sm.createVolumeDirs(dir)
      sm.checkVolume()
      return
  if dir.len > 0: createDir(dir)

proc checkFileDevice(sm: StorageManager, handle: File, path: string) =
  when defined(macosx):
    if sm.mountActive and handle.getFileInfo().id.device != sm.mountDevice:
      raise newException(StorageError, "File is no longer on the original drive — " & path)

proc sourceError(path, reason: string): ref StorageError =
  newException(StorageError, "Cannot seed " & path & " — " & reason &
    ". Restore the original files and recheck the torrent.")

proc checkSourceDirectory(path: string) =
  when defined(posix):
    var status: Stat
    if lstat(path.cstring, status) == 0 and S_ISDIR(status.st_mode): return
  else:
    try:
      if getFileInfo(path, followSymlink = false).kind == pcDir: return
    except OSError: discard
  raise sourceError(path, "the source folder is missing, inaccessible or a symbolic link")

proc sourceStamp(sm: StorageManager, index: int, path: string, f: File = nil): SourceStamp =
  # Include the chosen folder and its descendants. Parents of the chosen
  # root may be ordinary OS aliases such as /tmp on macOS.
  if f == nil and sm.seedSource == sskFolder:
    checkSourceDirectory(sm.baseDir)
    let relative {.cursor.} = sm.info.files[index].path
    for pos, c in relative:
      if c == DirSep or c == AltSep:
        checkSourceDirectory(sm.baseDir / relative[0 ..< pos])
  let expected = sm.info.files[index].length
  var size: int64
  when defined(posix):
    var status: Stat
    let rc = if f == nil: lstat(path.cstring, status)
             else: fstat(getFileHandle(f).cint, status)
    if rc != 0:
      raise sourceError(path, "the original file is missing or inaccessible")
    if not S_ISREG(status.st_mode):
      raise sourceError(path, "a regular file is required, without symbolic links")
    size = status.st_size.int64
    result = SourceStamp(id: (status.st_dev, status.st_ino),
      modified: (status.st_mtim.tv_sec.int64, status.st_mtim.tv_nsec.int32),
      changed: (status.st_ctim.tv_sec.int64, status.st_ctim.tv_nsec.int32))
  else:
    try:
      let info = if f == nil: getFileInfo(path, followSymlink = false)
                 else: f.getFileInfo()
      if info.kind != pcFile or info.isSpecial:
        raise sourceError(path, "a regular file is required, without symbolic links")
      size = info.size
      result = SourceStamp(id: info.id, modified: info.lastWriteTime)
    except OSError:
      raise sourceError(path, "the original file is missing or inaccessible")
  if size != expected:
    raise sourceError(path, "expected " & $expected & " bytes but found " & $size)

proc checkSources(sm: StorageManager, capture: bool,
                  cancelled: proc(): bool {.gcsafe.}): bool =
  # Include empty files, which have no pieces to visit during the scan.
  if capture: sm.sourceStamps.setLen(sm.info.files.len)
  for i in 0 ..< sm.info.files.len:
    if cancelled != nil and cancelled(): return false
    let path = sm.payloadPath(i)
    let stamp = sm.sourceStamp(i, path)
    if capture: sm.sourceStamps[i] = stamp
    elif stamp != sm.sourceStamps[i]:
      raise sourceError(path, "the original file changed")
  true

proc openSource(sm: StorageManager, index: int, path: string): File =
  when defined(posix):
    # Never block the disk worker if a file was exchanged for a FIFO.
    let fd = posix.open(path.cstring, O_RDONLY or O_CLOEXEC or O_NONBLOCK or sourceNoFollow)
    if fd < 0 or not open(result, FileHandle(fd), fmRead):
      if fd >= 0: discard posix.close(fd)
      raise sourceError(path, "the original file cannot be opened for reading")
  else:
    if not open(result, path, fmRead):
      raise sourceError(path, "the original file cannot be opened for reading")
  try:
    sm.checkFileDevice(result, path)
    if sm.sourceStamp(index, path, result) != sm.sourceStamps[index]:
      raise sourceError(path, "the original file changed")
  except CatchableError:
    result.close()
    raise

proc replacedPayload(path: string): ref StorageError =
  newException(StorageError, "File was moved, removed or replaced during download — " &
    path & ". Recheck the transfer before resuming.")

proc rememberIdentity(sm: StorageManager, index: int, f: File, path: string) =
  # Closing a descriptor to free up capacity must not allow a later write
  # to silently switch to a different file. Rechecks establish a new baseline.
  if sm.payloadIds.len == 0: return
  when defined(posix):
    var status: Stat
    if fstat(getFileHandle(f).cint, status) != 0:
      raise newException(StorageError, "Cannot identify torrent file " & path)
    let id: FileIdentity = (status.st_dev, status.st_ino)
  else:
    let id = f.getFileInfo().id
  if sm.payloadIds[index] != default(FileIdentity) and sm.payloadIds[index] != id:
    raise replacedPayload(path)
  sm.payloadIds[index] = id

proc fileHandle(sm: StorageManager, index: int, create: bool, preallocate = false,
                readOnly = false): File =
  if create and sm.seedSource != sskNone:
    raise newException(StorageError, "The original seed source is read-only.")
  if (not sm.opened and not readOnly) or (readOnly and create):
    raise newException(StorageError, "storage is closed")
  let slot = addr sm.slots[index mod MaxOpenFiles]
  if slot.handle != nil:
    if slot.index == index and (not create or slot.writable): return slot.handle
    if sm.closeSlot(slot) != 0:
      raise newException(StorageError, "Cannot close a cached torrent file")

  let path = sm.payloadPath(index)
  if sm.seedSource != sskNone:
    result = sm.openSource(index, path)
    slot[] = FileSlot(index: index, handle: result, cachedPath: path,
                      transient: not sm.fileCacheBudget.tryRetain())
    return
  let fe {.cursor.} = sm.info.files[index]
  var created = false
  let writable = not readOnly and (create or sm.selected.selectedFile(index))
  when defined(macosx): sm.checkVolume()
  if not open(result, path, if writable: fmReadWriteExisting else: fmRead):
    # A missing file invalidates its pieces during a recheck. The next
    # successful block download can recreate it. Propagate other I/O errors.
    when defined(macosx):
      let error = osLastError()
      if sm.mountRoot.len > 0 and error != OSErrorCode(ENOENT):
        checkDrivePermission(error, sm.mountRoot)
        raise newException(StorageError, "Cannot open " & path & " — " & osErrorMsg(error))
    if fileExists(path):
      raise newException(StorageError, "cannot open torrent file: " & path)
    if not create: return nil
    if sm.payloadIds.len > 0 and sm.payloadIds[index] != default(FileIdentity):
      raise replacedPayload(path)
    sm.ensureDirectory(parentDir(path))
    # Append mode creates without truncating an existing file.
    open(path, fmAppend).close()
    result = open(path, fmReadWriteExisting)
    created = true
  try:
    sm.checkFileDevice(result, path)
    sm.rememberIdentity(index, result, path)
    if preallocate and created and fe.length > 0 and result.getFileSize() == 0:
      result.setFilePos(fe.length - 1)
      result.write('\0')
      if flushChecked(result) != 0:
        raise newException(StorageError, "cannot initialize torrent file: " & path)
      if sm.resume != nil: sm.resume.recordSparseFile(index, result)
  except CatchableError:
    result.close()
    raise
  slot.index = index
  slot.handle = result
  slot.writable = writable
  slot.transient = not sm.fileCacheBudget.tryRetain()
  slot.cachedPath = ""

proc ensureFile(sm: StorageManager, index: int, preallocate = false) =
  discard sm.fileHandle(index, create = true, preallocate = preallocate)
  let slot = addr sm.slots[index mod MaxOpenFiles]
  if slot.transient and sm.closeSlot(slot) != 0:
    raise newException(StorageError, "Cannot close " & sm.payloadPath(index))

proc partName(piece, index: int): string =
  $piece & "-" & $index & ".part"

proc loadParts(sm: StorageManager) =
  # Enumerate once per open/check. A normal piece read never stats a
  # nonexistent fragment or scans a directory.
  sm.parts.clear()
  if sm.seedSource != sskNone: return
  if not dirExists(sm.partsDir): return
  for kind, name in walkDir(sm.partsDir, relative = true, checkDir = true):
    if kind != pcFile or not name.endsWith(".part"): continue
    let dash = name.find('-')
    if dash <= 0 or dash >= name.len - 6: continue
    try:
      let piece = parseInt(name[0 ..< dash])
      let index = parseInt(name[dash + 1 ..< name.len - 5])
      if piece < 0 or piece >= sm.info.pieceCount or
         index < 0 or index >= sm.info.files.len or name != partName(piece, index):
        continue
      let start = piece.int64 * sm.info.pieceLength
      let length = sm.info.files[index].length
      if length > 0 and sm.fileStarts[index] < start + sm.info.pieceSize(piece) and
         sm.fileStarts[index] + length > start:
        sm.parts.mgetOrPut(piece, initTable[int, PartStamp](4))[index] = default(PartStamp)
    except ValueError:
      discard # Ignore unrelated or malformed filenames.

proc openPayload(sm: StorageManager, cancelled: proc(): bool {.gcsafe.},
                 selected: seq[bool], tracker: ResumeTracker) =
  sm.closeFiles()
  sm.resume = tracker
  withSpinLock(sm.statsLock):
    sm.stats = default(ResumeStats)
  try:
    if selected.len > 0 and selected.len != sm.info.files.len:
      raise newException(StorageError, "selection does not match the file layout")
    let sparse = sm.validateLayout()
    if sm.hasStableFileIds(): sm.payloadIds.setLen(sm.info.files.len)
    sm.selected = selected
    discard sm.selectionVersion.fetchAdd(1'u64, moRelaxed)
    sm.loadParts()
    sm.opened = true
    for i in 0 ..< sm.info.files.len:
      if cancelled != nil and cancelled():
        sm.closeFiles()
        return
      if selected.len == 0 or selected[i]:
        sm.ensureFile(i, preallocate = sparse)
    when defined(macosx): sm.checkVolume()
  except CatchableError:
    sm.closeFiles()
    raise

proc findStartFile(sm: StorageManager, globalOffset: int64): int =
  ## Binary search for the file containing globalOffset.
  var lo = 0
  var hi = sm.fileStarts.len - 1
  while lo < hi:
    let mid = (lo + hi + 1) div 2
    if sm.fileStarts[mid] <= globalOffset:
      lo = mid
    else:
      hi = mid - 1
  lo

iterator fileRegions(sm: StorageManager, pieceIdx: int, offset: int,
                     length: int): FileRegion =
  ## Yield file regions covering a piece range. Uses binary search to
  ## find the starting file in O(log n) instead of scanning from index 0.
  let pieceStart = int64(pieceIdx) * int64(sm.info.pieceLength) + int64(offset)
  var remaining = length
  var globalOffset = pieceStart
  var i = sm.findStartFile(globalOffset)
  while i < sm.info.files.len and remaining > 0:
    let fe {.cursor.} = sm.info.files[i]
    let fileEnd = sm.fileStarts[i] + fe.length
    if globalOffset < fileEnd:
      let fileOffset = globalOffset - sm.fileStarts[i]
      let n = int(min(int64(remaining), fe.length - fileOffset))
      yield FileRegion(fileIndex: i, offset: fileOffset, length: n)
      remaining -= n
      globalOffset += int64(n)
    inc i

proc hasPart(sm: StorageManager, piece, index: int): bool {.inline.} =
  sm.parts.hasKey(piece) and index in sm.parts[piece]

proc removePart(sm: StorageManager, piece, index: int) =
  if not sm.hasPart(piece, index): return
  when defined(macosx): sm.checkVolume()
  removeFile(sm.partsDir / partName(piece, index))
  sm.parts[piece].del(index)
  if sm.parts[piece].len == 0: sm.parts.del(piece)
  when defined(posix):
    # rmdir is nonrecursive. Leave any unrecognized contents alone.
    if sm.parts.len == 0: discard rmdir(sm.partsDir.cstring)

proc partStamp(info: FileInfo): PartStamp =
  (info.id, info.size.int64, info.lastWriteTime)

proc partUnchanged(sm: StorageManager, piece, index: int, stamp: PartStamp): bool =
  try:
    getFileInfo(sm.partsDir / partName(piece, index)).partStamp == stamp
  except OSError:
    false

proc writePart(sm: StorageManager, piece: int, region: FileRegion, data: pointer) =
  # A shared piece can start several GiB into a skipped file.
  # Store only this overlap, never seek into or modify the skipped payload.
  sm.ensureDirectory(sm.partsDir)
  let path = sm.partsDir / partName(piece, region.fileIndex)
  let (f, staging) = createTempFile("block-", ".tmp", sm.partsDir)
  var committed = false
  defer:
    if not committed:
      try: removeFile(staging)
      except OSError: discard
  var closed = false
  try:
    sm.checkFileDevice(f, staging)
    if f.writeBuffer(data, region.length) != region.length or flushChecked(f) != 0:
      raise newException(StorageError, "Cannot store boundary data for piece " & $piece)
  finally:
    closed = closeChecked(f) == 0
  if not closed: raise newException(StorageError, "Cannot close boundary data for piece " & $piece)
  when defined(macosx): sm.checkVolume()
  moveFile(staging, path)
  committed = true
  sm.parts.mgetOrPut(piece, initTable[int, PartStamp](4))[region.fileIndex] =
    getFileInfo(path).partStamp

proc readPart(sm: StorageManager, piece: int, region: FileRegion, data: pointer,
              checking: bool): bool =
  let index = region.fileIndex
  let pieceStart = piece.int64 * sm.info.pieceLength
  let fileStart = sm.fileStarts[index]
  let start = max(fileStart, pieceStart)
  let stop = min(fileStart + sm.info.files[index].length, pieceStart + sm.info.pieceSize(piece))
  let path = sm.partsDir / partName(piece, index)
  when defined(macosx): sm.checkVolume()
  var f: File
  if not open(f, path, fmRead):
    if fileExists(path): raise newException(StorageError, "Cannot read " & path)
    return false
  try:
    let info = f.getFileInfo()
    when defined(macosx):
      if sm.mountActive and info.id.device != sm.mountDevice:
        raise newException(StorageError, "Fragment is no longer on the original drive — " & path)
    if info.size != stop - start: return false
    # A same-size replacement must not be sent as a previously verified
    # block. A full piece check can accept a new file after hashing it.
    let stamp = info.partStamp
    let previous = sm.parts[piece][index]
    if not checking and previous != default(PartStamp) and previous != stamp:
      raise newException(StorageError, "Boundary data changed on disk for piece " & $piece)
    sm.parts[piece][index] = stamp
    # Upload requests may begin anywhere inside the compact region.
    f.setFilePos(fileStart + region.offset - start)
    result = f.readBuffer(data, region.length) == region.length
  finally:
    f.close()

when defined(posix):
  proc readScanAt(fd: cint, data: pointer, length: int, offset: int64): int =
    # A seek on an update stream can discard the sequential read-ahead on
    # every piece. Scans start with fresh handles and flush all promotions.
    # Keep ordinary block I/O on stdio so it sees buffered download writes.
    # Return bytes read (including a short EOF) or a negative errno so the
    # owning thread can report errors after joining all readers.
    let bytes = cast[ptr UncheckedArray[char]](data)
    while result < length:
      let n = pread(fd, addr bytes[result], length - result, Off(offset + result))
      if n == 0: break
      if n < 0:
        let err = osLastError()
        if err.int == EINTR: continue
        return -err.int
      result += n

  proc checkScanRead(n: int) {.inline.} =
    if n < 0:
      raise newException(IOError, "Cannot read torrent file: " & osErrorMsg(OSErrorCode(-n)))

when defined(macosx):
  type ReadAdvice {.importc: "struct radvisory", header: "<fcntl.h>".} = object
    ra_offset: Off
    ra_count: cint
  var ReadAhead {.importc: "F_RDADVISE", header: "<fcntl.h>".}: cint

  proc adviseScan(sm: StorageManager, fd: cint, index: int, offset: int64) =
    # Hint only on a full pass. Do not fetch skipped checkpoint hits or let
    # read-ahead run away from a cancelled scan. Unsupported hints are fine.
    if sm.resume != nil: return
    let length = sm.info.files[index].length
    if length < 4 * 1024 * 1024: return
    let window = 4'i64 * clamp(sm.info.pieceLength, 1 shl 20, 4 shl 20)
    if sm.scanAheadFile != index + 1:
      sm.scanAheadFile = index + 1
      sm.scanAheadEnd = offset
    if sm.scanAheadEnd >= length or sm.scanAheadEnd - offset > window div 2: return
    let first = max(offset, sm.scanAheadEnd)
    let count = min(window, length - first)
    var advice = ReadAdvice(ra_offset: first.Off, ra_count: count.cint)
    discard posix.fcntl(fd, ReadAhead, addr advice)
    sm.scanAheadEnd = first + count

proc readRegion(sm: StorageManager, f: File, region: FileRegion, data: pointer): int =
  when defined(posix):
    if sm.scanPosition.load(moRelaxed) > 0:
      let fd = getFileHandle(f).cint
      when defined(macosx): sm.adviseScan(fd, region.fileIndex, region.offset)
      result = readScanAt(fd, data, region.length, region.offset)
      checkScanRead(result)
      return
  f.setFilePos(region.offset)
  f.readBuffer(data, region.length)

proc readRegions(sm: StorageManager, pieceIdx: int, offset: int,
                 buf: var string, length: int, useParts = true, checking = false,
                 readOnly = false): bool =
  ## Read piece data into buf. Returns false on short read.
  var dataOffset = 0
  for region in sm.fileRegions(pieceIdx, offset, length):
    if useParts and sm.hasPart(pieceIdx, region.fileIndex):
      if not sm.readPart(pieceIdx, region, addr buf[dataOffset], checking): return false
      dataOffset += region.length
      continue
    # A sequential check will only move forward. Avoid an open and stat
    # per piece for a missing file, or further reads past a known EOF.
    if sm.scanMissingFile == region.fileIndex + 1: return false
    let f = sm.fileHandle(region.fileIndex, create = false, readOnly = readOnly)
    if f == nil:
      if sm.scanPosition.load(moRelaxed) > 0: sm.scanMissingFile = region.fileIndex + 1
      return false
    let slot = addr sm.slots[region.fileIndex mod MaxOpenFiles]
    var succeeded = false
    defer:
      if slot.transient or not succeeded: discard sm.closeSlot(slot)
    let n = sm.readRegion(f, region, addr buf[dataOffset])
    if sm.seedSource != sskNone and not readOnly:
      # Full checks validate once per file at the end of the scan instead.
      # A cached stream can still read after its path has been replaced.
      let path {.cursor.} = slot.cachedPath
      if sm.sourceStamp(region.fileIndex, path) != sm.sourceStamps[region.fileIndex]:
        raise sourceError(path, "the original file changed")
    if n != region.length:
      if sm.scanPosition.load(moRelaxed) > 0: sm.scanMissingFile = region.fileIndex + 1
      return false
    succeeded = true
    dataOffset += region.length
  dataOffset == length

template diagnoseVolumeLoss(sm: StorageManager, body: untyped) =
  # A cached descriptor can be the first indication of an unplug. Recheck
  # the mount on failure, on the same I/O worker. Retain the original error
  # (including a full disk or a truncated file) if the right drive is present.
  when defined(macosx):
    try:
      body
    except CatchableError:
      if sm.mountRoot.len > 0: sm.checkVolume()
      raise
  else:
    body

proc requireCurrent(slot: ptr FileSlot) =
  # A cached stream can still seek, write and flush after its directory
  # entry was removed or replaced. Follow symlinks just as open() does.
  when defined(posix):
    var status: Stat
    if stat(slot.cachedPath.cstring, status) == 0 and status.st_dev == slot.identity.device:
      if status.st_ino == slot.identity.file: return
      when defined(macosx):
        # exFAT can replace an empty file's provisional inode with its
        # first cluster number at writeback. Accept an identity change
        # only if the open descriptor and the current path still agree.
        var current: Stat
        if fstat(getFileHandle(slot.handle).cint, current) == 0 and
            current.st_dev == status.st_dev and current.st_ino == status.st_ino and
            current.st_nlink > 0:
          slot.identity.file = current.st_ino
          return
  else:
    try:
      if getFileInfo(slot.cachedPath).id == slot.identity: return
    except OSError:
      discard
  raise newException(StorageError, "File was moved, removed or replaced during download — " &
    slot.cachedPath & ". Recheck the transfer before resuming.")

proc writeRegion(sm: StorageManager, piece: int, region: FileRegion,
                 data: pointer, flush: bool, scan: ScanSnapshot = nil) =
  let f = sm.fileHandle(region.fileIndex, create = true)
  let slot = addr sm.slots[region.fileIndex mod MaxOpenFiles]
  var succeeded = false
  defer:
    if not succeeded: discard sm.closeSlot(slot)
  if slot.cachedPath.len == 0:
    slot.identity = if sm.payloadIds.len > 0: sm.payloadIds[region.fileIndex]
                    else: f.getFileInfo().id
    slot.cachedPath = sm.baseDir / sm.info.files[region.fileIndex].path
  slot.requireCurrent()
  if sm.resume != nil: sm.resume.beforeWrite(region.fileIndex, f)
  f.setFilePos(region.offset)
  let n = f.writeBuffer(data, region.length)
  if n != region.length:
    raise newException(StorageError, "short write: expected " &
                      $region.length & " wrote " & $n)
  # Do not discard an existing fragment until its replacement has been
  # written successfully, including when a previously skipped file is chosen.
  let mustFlush = flush or slot.transient or sm.hasPart(piece, region.fileIndex)
  if mustFlush and flushChecked(f) != 0:
    raise newException(StorageError, "flush failed for piece " & $piece)
  slot.requireCurrent()
  if sm.resume != nil: sm.resume.afterWrite(region.fileIndex, f, mustFlush)
  if scan != nil: scan.recordPromotion(region.fileIndex, f)
  if slot.transient and sm.closeSlot(slot) != 0:
    raise newException(StorageError, "Cannot close the payload file for piece " & $piece)
  sm.removePart(piece, region.fileIndex)
  succeeded = true

proc writePiece*(sm: StorageManager, pieceIdx: int, data: string,
                 flush = true) =
  ## Write exactly one complete piece. Reject mismatches before any disk I/O.
  if sm.seedSource != sskNone:
    raise newException(StorageError, "The original seed source is read-only.")
  if pieceIdx < 0 or pieceIdx >= sm.info.pieceCount or
     data.len != sm.info.pieceSize(pieceIdx):
    raise newException(StorageError, "invalid piece index or length")
  if not sm.opened: raise newException(StorageError, "storage is closed")
  sm.diagnoseVolumeLoss:
    var dataOffset = 0
    for region in sm.fileRegions(pieceIdx, 0, data.len):
      if sm.selected.selectedFile(region.fileIndex):
        sm.writeRegion(pieceIdx, region, unsafeAddr data[dataOffset], flush)
      else:
        sm.writePart(pieceIdx, region, unsafeAddr data[dataOffset])
      dataOffset += region.length
    if dataOffset != data.len:
      raise newException(StorageError, "piece extends beyond file layout")
    if sm.resume != nil: sm.resume.remember(pieceIdx, Written)

proc readBlock*(sm: StorageManager, pieceIdx: int, offset: int,
                length: int): string =
  ## Read a block from a piece on disk.
  if pieceIdx < 0 or pieceIdx >= sm.info.pieceCount or offset < 0 or
     length < 0 or length > sm.info.pieceSpanSize(pieceIdx) - offset:
    raise newException(StorageError, "invalid block range")
  result = newString(length)
  # V1 peers can request the alignment gap. The zero-filled
  # suffix is synthetic, including requests wholly within this gap.
  let payload = min(length, sm.info.pieceSize(pieceIdx) - offset)
  sm.diagnoseVolumeLoss:
    if payload > 0 and not sm.readRegions(pieceIdx, offset, result, payload):
      raise newException(StorageError, "short read at piece " & $pieceIdx &
                        " offset " & $offset)

proc readPiece*(sm: StorageManager, pieceIdx: int, length: int): string =
  ## Read a complete piece from disk.
  sm.readBlock(pieceIdx, 0, length)

proc verificationProgress*(sm: StorageManager): tuple[checked, total: int] =
  ## Sample an in-flight disk check without taking the file handles' lock.
  ## Returns (0, 0) when idle. Checked pieces include missing or invalid data.
  if sm != nil:
    let position = sm.scanPosition.load(moRelaxed)
    if position > 0: result = (position - 1, sm.info.pieceCount)

proc resumeStats*(sm: StorageManager): ResumeStats =
  ## A coherent snapshot even while a blocking worker is scanning the files.
  if sm != nil:
    withSpinLock(sm.statsLock):
      result = sm.stats

proc verifyPiece(sm: StorageManager, piece: int, selected: seq[bool], buf: var string,
                 readOnly = false, scan: ScanSnapshot = nil): bool =
  let length = sm.info.pieceSize(piece)
  if buf.len < length: buf.setLen(length)
  template matches(): bool =
    block:
      sm.hashedBytes += length
      sm.info.pieceCheck(piece).checkPiece(buf.toOpenArray(0, length - 1))
  # Prefer intact payloads. A stale fragment left by an interrupted write
  # must not hide valid files or cause a needless rewrite on promotion.
  let intact = sm.readRegions(piece, 0, buf, length, useParts = false, readOnly = readOnly) and
    matches()
  if not sm.parts.hasKey(piece): return intact
  if not intact and (not sm.readRegions(piece, 0, buf, length, checking = true, readOnly = readOnly) or
                     not matches()):
    return false
  if readOnly: return true
  # Never copy unverified part bytes into a selected file. Reconstruct the
  # complete piece in memory first, including its other file boundaries.
  var offset = 0
  for region in sm.fileRegions(piece, 0, length):
    if intact:
      sm.removePart(piece, region.fileIndex)
    elif selected.selectedFile(region.fileIndex) and sm.hasPart(piece, region.fileIndex):
      let index = region.fileIndex
      # Only advance our scan's expected stamp for our own verified write.
      # An earlier external change must instead cause a clean retry.
      if scan != nil and not scan.unchanged(sm.info.files[index], index): return false
      sm.writeRegion(piece, region, addr buf[offset], flush = true, scan = scan)
    offset += region.length
  true

proc updateSelection*(sm: StorageManager, selected, verified: seq[bool],
                      cancelled: proc(): bool {.gcsafe.} = nil): seq[int] =
  ## Switch the file mask and return previously verified pieces invalidated
  ## by checking newly selected files, in ascending order. An empty selection
  ## mask means all files. An empty verified mask means no trusted pieces.
  ## Cancellation keeps the previous mask. Concurrent edits to checked
  ## files abort with StorageError and require a recheck. Run with exclusive access
  ## to storage, on the blocking pool when used from the GUI.
  if not sm.opened: raise newException(StorageError, "storage is closed")
  if selected.len > 0 and selected.len != sm.info.files.len:
    raise newException(StorageError, "selection does not match the file layout")
  if verified.len > 0 and verified.len != sm.info.pieceCount:
    raise newException(StorageError, "verified mask does not match the piece layout")
  if sm.seedSource != sskNone:
    # Priorities never change which source files must be present.
    if not sm.checkSources(false, cancelled): return @[]
    sm.selected = selected
    discard sm.selectionVersion.fetchAdd(1'u64, moRelaxed)
    return @[]
  sm.dropHandles()
  defer: sm.dropHandles()
  when defined(macosx): sm.checkVolume()
  # A promoted file may have appeared while skipped. Reset these together
  # because a single boundary piece can verify or populate several of them.
  if sm.payloadIds.len > 0:
    for i in 0 ..< sm.payloadIds.len:
      if not sm.selected.selectedFile(i) and selected.selectedFile(i):
        reset(sm.payloadIds[i])
  var buf: string
  var scan: ScanSnapshot
  var retainedParts: seq[int]
  var lastChecked = -1
  for i in 0 ..< sm.info.files.len:
    if sm.selected.selectedFile(i) or not selected.selectedFile(i): continue
    if cancelled != nil and cancelled(): return @[]
    let length = sm.info.files[i].length
    if length == 0:
      sm.ensureFile(i)
    elif verified.len > 0:
      let first = sm.fileStarts[i] div sm.info.pieceLength
      let last = (sm.fileStarts[i] + length - 1) div sm.info.pieceLength
      # Files are ordered, so only their boundary piece can overlap.
      for piece in max(lastChecked + 1, first.int) .. last.int:
        if cancelled != nil and cancelled(): return @[]
        if not verified[piece]: continue
        sm.diagnoseVolumeLoss:
          # Rechecking a boundary also relies on neighboring files, even
          # those that stay skipped. Never scan unrelated paths here.
          if scan == nil: scan = ScanSnapshot(base: sm.baseDir)
          for region in sm.fileRegions(piece, 0, sm.info.pieceSize(piece)):
            let index = region.fileIndex
            scan.observeSelection(sm.info.files[index], index)
          if not sm.verifyPiece(piece, selected, buf, scan = scan):
            result.add(piece)
          elif sm.parts.hasKey(piece):
            retainedParts.add(piece)
      lastChecked = last.int
  when defined(macosx): sm.checkVolume()
  if cancelled != nil and cancelled(): return @[]
  if scan != nil:
    # All callbacks precede this final pass. Cancellation can wait for
    # one metadata check per touched path and retained fragment, but no
    # additional piece reads or hashing.
    # A retry limited to the promotion could miss other verified pieces
    # in an edited neighbor. Leave the mask and revision unchanged.
    template requireStable(ok: bool) =
      if not ok:
        if sm.resume != nil: sm.resume.ready = false
        raise newException(StorageError,
          "Files changed during selection. Recheck the transfer before resuming.")
    for index in scan.observedFiles:
      requireStable(scan.unchanged(sm.info.files[index], index))
    for piece in retainedParts:
      for index, stamp in sm.parts[piece]:
        if stamp == default(PartStamp): continue
        requireStable(sm.partUnchanged(piece, index, stamp))
  sm.selected = selected
  discard sm.selectionVersion.fetchAdd(1'u64, moRelaxed)

proc cachedState(sm: StorageManager, piece: int): int =
  # A single changed file invalidates all pieces touching that file.
  # A fragment can be replaced or removed independently of the payload.
  if sm.parts.hasKey(piece): return Unknown
  let previous = sm.resume.state(piece)
  if previous notin [Missing, Present]: return Unknown
  for region in sm.fileRegions(piece, 0, sm.info.pieceSize(piece)):
    if not sm.resume.unchanged[region.fileIndex]: return Unknown
  previous

type ZeroSignature = object
  size: int
  v1: array[20, byte]
  v2: Hash256

proc knownSparseMiss(sm: StorageManager, piece: int, zero: var ZeroSignature): bool =
  # A sparse allocation made by this open can only rule a piece OUT. Never
  # accept bytes from it without ordinary verification. Hash one synthetic
  # zero buffer per full piece shape and, at most, one shorter final tail.
  # Mixed old/new ranges and skipped-file fragments take the normal path.
  let fresh {.cursor.} = sm.resume.freshSparse
  if fresh.len == 0 or sm.parts.hasKey(piece): return false
  let size = sm.info.pieceSize(piece)
  var remaining = size
  for region in sm.fileRegions(piece, 0, size):
    if not fresh[region.fileIndex]: return false
    remaining -= region.length
  if remaining != 0 or size <= 0: return false
  let check = sm.info.pieceCheck(piece)
  let span = size + check.padding
  if span > 16 * 1024 * 1024 or
     (span != sm.info.pieceLength and piece != sm.info.pieceCount - 1):
    return false
  if zero.size != span:
    let data = newString(span)
    if check.v1: zero.v1 = sha1(data)
    else: zero.v2 = pieceRoot(data, check.leafCount)
    zero.size = span
  if check.v1: check.sha1Hash != zero.v1 else: check.piecesRoot != zero.v2

proc beginResumeCheck(sm: StorageManager, info: TorrentInfo, fast: bool,
                      cancelled: proc(): bool {.gcsafe.}, scan: ScanSnapshot = nil): bool =
  if not sm.resume.beginValidation(info, fast, cancelled, scan): return false
  if sm.resume != nil and not sm.hasStableFileIds() and sm.resume.fallbackReason.len == 0:
    sm.resume.fallbackReason = "No stable file IDs. Files require verification."
  if sm.resume != nil and sm.resume.fallbackReason.len > 0:
    withSpinLock(sm.statsLock):
      sm.stats.fallbackReason = sm.resume.fallbackReason
    sm.resume = nil
  true

when defined(macosx) and defined(gcAtomicArc):
  include "./private/scan_batch.nim.inc"

proc scanAttempt(sm: StorageManager, info: TorrentInfo,
                 cancelled: proc(): bool {.gcsafe.}, readOnly, fast: bool,
                 changed: var bool): seq[bool] =
  # A cached stream can still refer to the unlinked inode after an external
  # file replacement. Always verify using the current path.
  sm.dropHandles()
  # Idle torrents should not reserve handles for a completed or cancelled scan.
  defer: sm.dropHandles()
  if not fast and sm.payloadIds.len > 0:
    zeroMem(addr sm.payloadIds[0], sm.payloadIds.len * sizeof(FileIdentity))
  if sm.resume != nil:
    sm.resume.ready = false
    if not fast: reset(sm.resume.freshSparse)
  sm.hashedBytes = 0
  when defined(macosx): sm.checkVolume()
  sm.loadParts()
  if not readOnly:
    # These files have no piece to verify or redownload after deletion.
    for i in 0 ..< sm.info.files.len:
      if sm.info.files[i].length == 0 and sm.selected.selectedFile(i):
        if cancelled != nil and cancelled(): return @[]
        sm.ensureFile(i)
  let numPieces = info.pieceCount
  result = newSeq[bool](numPieces)
  if numPieces == 0: return
  # The first cancellation check for an ordinary scan precedes metadata I/O.
  sm.scanPosition.store(1, moRelaxed)
  when defined(macosx): sm.scanAheadFile = 0
  defer:
    sm.scanMissingFile = 0
    sm.scanPosition.store(0, moRelaxed)
  # Read-only originals have a separate, stricter check in verifySource.
  let scan = if sm.seedSource == sskNone: ScanSnapshot(base: sm.baseDir) else: nil
  if not sm.beginResumeCheck(info, fast, cancelled, scan): return @[]
  var stats = ResumeStats(checkpointLoaded: fast and sm.resume != nil and sm.resume.loaded,
                          fallbackReason: sm.resumeStats().fallbackReason)
  # Allocate the reusable hash buffer only on the first miss.
  var buf: string
  var zero: ZeroSignature
  var batchEnd = 0
  for i in 0 ..< numPieces:
    sm.scanPosition.store(i + 1, moRelaxed)
    if (i > 0 or scan == nil) and cancelled != nil and cancelled(): return @[]
    let cached = if stats.checkpointLoaded: sm.cachedState(i) else: Unknown
    if cached != Unknown:
      inc stats.hits
      stats.bytesSkipped += info.pieceSize(i)
      result[i] = cached == Present
    else:
      inc stats.misses
      if i >= batchEnd and (sm.resume == nil or not sm.knownSparseMiss(i, zero)):
        sm.diagnoseVolumeLoss:
          when defined(macosx) and defined(gcAtomicArc):
            batchEnd = i + sm.tryScanBatch(i, readOnly, buf, result)
          if i >= batchEnd:
            result[i] = sm.verifyPiece(i, sm.selected, buf, readOnly, scan)
      if sm.seedSource != sskNone and not result[i]:
        raise sourceError(sm.baseDir, "piece " & $(i + 1) & " does not match the torrent")
      if sm.resume != nil:
        sm.resume.remember(i, if result[i]: Present else: Missing)
  when defined(macosx): sm.checkVolume()
  if scan != nil:
    for i in 0 ..< info.files.len:
      if cancelled != nil and cancelled(): return @[]
      if not scan.unchanged(info.files[i], i):
        changed = true
        return @[]
    # A verified shared piece can still depend on a skipped-file fragment.
    # Promoted fragments were removed and are now covered by the payload.
    for piece, fragments in sm.parts:
      if not result[piece]: continue
      for index, stamp in fragments:
        if stamp == default(PartStamp): continue # intact payload supplied these bytes
        if cancelled != nil and cancelled(): return @[]
        if not sm.partUnchanged(piece, index, stamp):
          changed = true
          return @[]
  if sm.resume != nil:
    reset(sm.resume.freshSparse)
    sm.resume.ready = true
  stats.bytesHashed = sm.hashedBytes
  withSpinLock(sm.statsLock):
    sm.stats = stats

proc scanPieces(sm: StorageManager, info: TorrentInfo,
                cancelled: proc(): bool {.gcsafe.}, readOnly: bool,
                fast = false): seq[bool] =
  # Never publish a mixture of pieces that were valid at different times.
  # Retry once from current paths, bypassing all hints and cached handles.
  for attempt in 0 .. 1:
    var changed = false
    result = sm.scanAttempt(info, cancelled, readOnly, fast and attempt == 0, changed)
    if not changed: return
  raise newException(StorageError, "Torrent files keep changing. Stop other writes and recheck the transfer.")

proc verifySource(sm: StorageManager, selected: seq[bool],
                  cancelled: proc(): bool {.gcsafe.}): seq[bool] =
  # Never read from, consume or publish a resume record for original files.
  # Only make the source available to uploads after every hash is valid.
  sm.closeFiles()
  defer:
    if not sm.opened: sm.closeFiles()
  if cancelled != nil and cancelled(): return @[]
  if selected.len > 0 and selected.len != sm.info.files.len:
    raise newException(StorageError, "selection does not match the file layout")
  discard sm.validateLayout()
  if not sm.checkSources(true, cancelled): return @[]
  result = sm.scanPieces(sm.info, cancelled, readOnly = true)
  if result.len != sm.info.pieceCount or not sm.checkSources(false, cancelled):
    return @[]
  if sm.hashedBytes != sm.info.totalLength:
    raise sourceError(sm.baseDir, "the torrent does not cover the full source")
  sm.selected = selected
  discard sm.selectionVersion.fetchAdd(1'u64, moRelaxed)
  sm.opened = true

proc openFiles*(sm: StorageManager, cancelled: proc(): bool {.gcsafe.} = nil,
                selected: seq[bool] = @[]) =
  ## Create files selected in metainfo order. An empty mask selects all.
  ## Shared bytes from skipped files go into compact fragments in a hidden
  ## torrent-specific directory. Existing payloads remain readable. Reopen
  ## handles on demand after eviction. Release all handles on failure or
  ## when the optional cancellation check returns true between files.
  ## Read-only sources always undergo a full verification before opening.
  if sm.seedSource != sskNone:
    discard sm.verifySource(selected, cancelled)
  else:
    sm.openPayload(cancelled, selected, nil)

proc openAndVerify*(sm: StorageManager, resumeDir = "", selected: seq[bool] = @[],
                    cancelled: proc(): bool {.gcsafe.} = nil): seq[bool] =
  ## Initial startup only. Consume an optional clean checkpoint before
  ## writing any payload files. A cancelled check returns no partial state.
  withSpinLock(sm.statsLock):
    sm.stats = ResumeStats()
  if sm.seedSource != sskNone:
    return sm.verifySource(selected, cancelled)
  if cancelled != nil and cancelled():
    sm.closeFiles()
    return @[]
  let existed = dirExists(sm.baseDir)
  var tracker: ResumeTracker
  var missingIdentity = false
  if resumeDir.len > 0:
    let volume = storageVolumeId(sm.baseDir)
    when defined(macosx):
      if sm.mountRoot.len == 0 or volume.len > 0:
        tracker = startResume(sm.info, sm.baseDir, resumeDir, volume)
      else:
        missingIdentity = true
    else:
      tracker = startResume(sm.info, sm.baseDir, resumeDir, volume)
  sm.openPayload(cancelled, selected, tracker)
  defer: sm.dropHandles()
  if not sm.opened or (cancelled != nil and cancelled()): return @[]
  if missingIdentity:
    withSpinLock(sm.statsLock):
      sm.stats.fallbackReason = "No stable drive ID. Files require verification."
  if not existed:
    # Fresh files contain no downloaded data. Capture their identity
    # for subsequent checked writes, without reading the whole allocation.
    if sm.beginResumeCheck(sm.info, false, cancelled) and sm.resume != nil:
      sm.resume.ready = true
    return @[]
  sm.scanPieces(sm.info, cancelled, readOnly = false, fast = true)

proc closeWithResume*(sm: StorageManager, verified: seq[byte]) =
  ## Close a fully drained transfer and checkpoint only committed pieces.
  ## Pass the peer-protocol bitfield from the piece manager. Interrupted
  ## scans, dirty files or a failed cache write always fall back to hashing.
  defer: sm.closeFiles()
  let tracker = sm.resume
  if tracker == nil or not sm.opened or not tracker.ready or
      verified.len != (sm.info.pieceCount + 7) div 8: return
  try:
    for slot in sm.slots.mitems:
      if sm.closeSlot(addr slot) != 0: return
    when defined(macosx): sm.checkVolume()
    var zero: ZeroSignature
    for i in 0 ..< sm.info.pieceCount:
      let have = (verified[i shr 3] and (0x80'u8 shr (i and 7))) != 0
      let previous = tracker.state(i)
      if sm.parts.hasKey(i):
        tracker.remember(i, Unknown)
      elif have and previous in [Present, Written]:
        tracker.remember(i, Present)
      elif not have and previous == Unknown and sm.knownSparseMiss(i, zero):
        tracker.remember(i, Missing)
      elif have or previous != Missing:
        tracker.remember(i, Unknown)
    let saved = tracker.saveResume(sm.info)
    withSpinLock(sm.statsLock):
      sm.stats.checkpointSaved = saved
  except CatchableError:
    discard # Failure to cache is recoverable on the next launch.

proc verifyExistingFiles*(sm: StorageManager, info: TorrentInfo,
                          cancelled: proc(): bool {.gcsafe.} = nil): seq[bool] =
  ## Check the open transfer and repair selected files from valid fragments.
  ## Return an empty sequence on cancellation, discarding partial results.
  ## Read-only sources never use fragments. A failed or cancelled source
  ## recheck closes the files until another openAndVerify succeeds.
  if not sm.opened:
    raise newException(StorageError, "storage is closed")
  if sm.seedSource != sskNone:
    return sm.verifySource(sm.selected, cancelled)
  sm.scanPieces(info, cancelled, readOnly = false)

proc inspectStoredPieces*(sm: StorageManager,
                          cancelled: proc(): bool {.gcsafe.} = nil): seq[bool] {.gcsafe.} =
  ## Inspect an inactive transfer without creating or changing payload files,
  ## empty directories or boundary fragments. Use a fresh storage manager on
  ## the blocking pool. Returns one bit per piece, or no bits on cancellation.
  if sm.opened:
    raise newException(StorageError, "inspection requires a closed storage manager")
  defer: sm.closeFiles()
  if sm.seedSource != sskNone:
    return sm.verifySource(@[], cancelled)
  discard sm.validateLayout()
  sm.scanPieces(sm.info, cancelled, readOnly = true)
