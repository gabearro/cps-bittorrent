## Keep the last TCP file reference off the macOS reactor. The ordinary
## stream close still removes both watches, fails pending I/O and sends FIN.
## Only the extra descriptor crosses threads. The runtime joins its blocking
## pool before the application can unload the transfer library.
import cps/mt/mtruntime
from std/posix import nil

const MaxDeferredPeerCloses = 8
var deferredPeerCloses: Atomic[int]
# Some Nim releases map posix.F_DUPFD_CLOEXEC to F_DUPFD on macOS.
var dupCloseOnExec {.importc: "F_DUPFD_CLOEXEC", header: "<fcntl.h>".}: cint

proc holdSocket(fd: cint): cint =
  if currentRuntime().runtimeFlavor != rfMultiThread: return -1
  # Limit spare descriptors even when the pool is busy with disk work.
  if deferredPeerCloses.fetchAdd(1, moRelaxed) < MaxDeferredPeerCloses:
    let copy = posix.fcntl(fd, dupCloseOnExec, 3.cint)
    if copy >= 0: return copy
  discard deferredPeerCloses.fetchSub(1, moRelaxed)
  -1

proc closeHeldSocket(fd: cint) {.gcsafe, raises: [].} =
  discard posix.close(fd)
  discard deferredPeerCloses.fetchSub(1, moRelaxed)

proc releaseSocket(held: cint) =
  try:
    let job = spawnBlocking(proc() {.gcsafe.} = closeHeldSocket(held))
    # The close body cannot raise. A failed submission returns a failed
    # future or raises when shutdown has already detached the pool.
    if not job.finished or not job.hasError: return
  except CatchableError:
    discard
  closeHeldSocket(held)
