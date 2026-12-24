## Deterministic upload traces against the real cache. A miss synthesizes
## the requested disk window, so the byte counts describe storage demand,
## not physical drive traffic or time. No files or sockets are opened.
## Run with nim c -r -d:release --mm:atomicArc benchmarks/cache_reuse.nim
include cps/bittorrent/client

const
  MiB = 1024 * 1024
  Window = 16 * BlockSize
  Limit = 16 * MiB

type Trace = object
  owner: DiskQueue
  reads, hits, bytes: int

proc serve(t: var Trace, piece, step: int, pieceBytes = Window) =
  let start = step * BlockSize
  let tag = char(1 + (piece + start div Window) mod 251)
  let data = t.owner.cached(DiskUpload(index: piece, offset: start, length: BlockSize))
  if data.len != 0:
    doAssert data.len == BlockSize and data[0] == tag and data[^1] == tag
    inc t.hits
  else:
    let ahead = when compiles(t.owner.speculativeBytes(BlockSize, start)):
                  t.owner.speculativeBytes(BlockSize, start)
                else: t.owner.speculativeBytes()
    let span = max(BlockSize, min(pieceBytes - start, ahead))
    inc t.reads
    t.bytes += span
    var window = ReadWindow(index: piece, offset: start, data: repeat(tag, span))
    let boundary = Window - start mod Window
    for i in boundary ..< span:
      window.data[i] = char(1 + (piece + (start + i) div Window) mod 251)
    when compiles(t.owner.cacheWindow(window, BlockSize)):
      t.owner.cacheWindow(window, BlockSize)
    else:
      t.owner.cacheWindow(window)

proc report(t: Trace, name: string) =
  let stats = t.owner.resources.diskResourceStats()
  doAssert stats.cacheBytes <= Limit
  echo name, " requests=", t.reads + t.hits, " misses=", t.reads, " hits=", t.hits,
    " bytesRead=", t.bytes, " sharedBytes=", stats.cacheBytes

let resources = newDiskResources(cacheBytes = Limit)
var hot = Trace(owner: newDiskQueue(0, 0, resources))
var scan = Trace(owner: newDiskQueue(0, 0, resources))

# A second peer requests the same bytes. Meanwhile a different torrent
# supplies 24 MiB of new data between visits, exceeding the shared limit.
for round in 0 ..< 12:
  for piece in 0 ..< 12:
    for pass in 0 ..< 2:
      for step in 0 ..< 16: hot.serve(piece, step)
  for piece in 0 ..< 96:
    for step in 0 ..< 16: scan.serve(round * 96 + piece, step)
hot.report("revisited")
scan.report("one-pass")
hot.owner.clearReadCache()
scan.owner.clearReadCache()

# Compare the same 10 MiB working set at startup and after a scan has
# reduced the recent budget to 4 MiB. Keep the scanning owner alive until
# the second measurement so the second owner starts with a cold cache.
for afterScan in [false, true]:
  if afterScan:
    for piece in 0 ..< 128:
      for step in 0 ..< 16: scan.serve(piece, step)
    when compiles(resources.diskResourceStats().cacheTargetBytes):
      doAssert resources.diskResourceStats().cacheTargetBytes == 4 * MiB
  var looped = Trace(owner: newDiskQueue(0, 0, resources))
  for round in 0 ..< 10:
    for piece in 0 ..< 40:
      for step in 0 ..< 16: looped.serve(piece, step)
  looped.report(if afterScan: "repeated-after-scan" else: "repeated-10MiB")
  when compiles(resources.diskResourceStats().cacheProtectedBytes):
    doAssert resources.diskResourceStats().cacheProtectedBytes > 4 * MiB
    doAssert looped.reads <= 42
  looped.owner.clearReadCache()
  scan.owner.clearReadCache()

# Interleave eight streams after the read-ahead predictor has gone cold.
var interleaved = Trace(owner: newDiskQueue(0, 0, resources))
for piece in 0 ..< 64: interleaved.serve(piece, 0)
for batch in 0 ..< 64:
  for step in 0 ..< 16:
    for lane in 0 ..< 8: interleaved.serve(64 + batch * 8 + lane, step)
interleaved.report("interleaved")
interleaved.owner.clearReadCache()

# Two uploaders read different halves of the same four large pieces.
# The working set fits in the cache, but a single window per piece thrashes.
var large = Trace(owner: newDiskQueue(0, 0, resources))
for round in 0 ..< 8:
  for piece in 0 ..< 4:
    for step in 0 ..< 32:
      for half in 0 .. 1: large.serve(piece, step + half * 32, MiB)
  when declared(SharedWindowBytes):
    if round == 2: doAssert large.owner.resources.diskResourceStats().cacheBytes == 4 * MiB
large.report("two-readers-1MiB")
large.owner.clearReadCache()

# One owner changes from a sequential scan to revisiting an 8 MiB piece.
# That piece exceeds the recent budget but fits the shared cache. Its
# evicted segments must not overwrite each other's history on every pass.
const largeBytes = 8 * MiB
var warmup = Trace(owner: newDiskQueue(0, 0, resources))
for piece in 0 ..< 4:
  for step in 0 ..< largeBytes div BlockSize: warmup.serve(piece, step, largeBytes)
var revisit = Trace(owner: warmup.owner)
for round in 0 ..< 8:
  let before = revisit.reads
  for step in 0 ..< largeBytes div BlockSize: revisit.serve(4, step, largeBytes)
  when declared(SharedWindowBytes):
    if round >= 2: doAssert revisit.reads == before
revisit.report("same-owner-8MiB")
revisit.owner.clearReadCache()
doAssert resources.diskResourceStats().cacheBytes == 0
