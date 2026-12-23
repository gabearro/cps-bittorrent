## BEP 52 file hash exchange. The BEP 9 info dictionary contains file roots
## but not the piece layers. Verify each range against its root before storing
## it, then authenticate the assembled layer again before opening storage.

import std/tables
import metainfo
from metadata import MaxMetadataSize

const
  LayerWindowSize* = 8
  HashBatchSize* = 512

type
  LayerSlot* = object
    request*: HashRequest
    firstPiece*: int
    source*: string
    generation*: uint32
    sentAt*: float

  PartialLayer = ref object
    data: string
    remaining: int

  LayerExchange* = ref object
    slots*: seq[LayerSlot]
    batches*, receivedBatches*: int
    nextFile, nextIndex: int
    partial: Table[Hash256, PartialLayer]

  LayerReply* = enum
    lrIgnored, lrRejected, lrAccepted

  HashRange* = object
    ## A validated upload. Leaf proof nodes below the piece layer require
    ## reading at most one whole piece or the aligned requested range.
    valid*: bool
    fileIndex*, replyBytes*: int
    firstLeaf*, leafCount*, realLeaves*: int

proc countPieces(info: TorrentInfo, file: int): int {.inline.} =
  int(1 + (info.files[file].length - 1) div info.pieceLength)

proc fillWindow(window: LayerExchange, info: TorrentInfo) =
  while window.slots.len < LayerWindowSize and window.nextFile < info.files.len:
    let fi = window.nextFile
    let file = addr info.files[fi]
    if file.length <= info.pieceLength or info.fileForRoot(file.piecesRoot) != fi or
        info.hasLayer(file.piecesRoot):
      inc window.nextFile
      continue
    let total = info.countPieces(fi)
    let first = window.nextIndex
    let count = min(HashBatchSize, 1 shl max(1, treeHeight(total - first)))
    let q = HashRequest(root: file.piecesRoot, baseLayer: pieceLevel(info.pieceLength).uint32,
      index: first.uint32, length: count.uint32, proofLayers: uint32(treeHeight(total) - 1))
    window.slots.add(LayerSlot(request: q,
      firstPiece: int(info.fileOffset(fi) div info.pieceLength) + first))
    window.nextIndex += count
    if window.nextIndex >= total:
      window.nextIndex = 0
      inc window.nextFile

proc newLayerExchange*(info: TorrentInfo): LayerExchange =
  ## A small info dictionary can describe enormous files. Bound the total
  ## authenticated layer bytes before allocating any assembly buffers.
  result = LayerExchange()
  var bytes: int64
  for i, file in info.files:
    if file.length > info.pieceLength and info.fileForRoot(file.piecesRoot) == i and
        not info.hasLayer(file.piecesRoot):
      let count = info.countPieces(i)
      bytes += count.int64 * 32
      if bytes > MaxMetadataSize:
        raise newException(MetainfoError, "magnet piece layers exceed metadata limit")
      result.batches += 1 + (count - 1) div HashBatchSize
  result.fillWindow(info)

proc validProof(q: HashRequest, data: string): bool =
  # q is generated locally. A full-root proof omits the first log2(n) - 1
  # siblings because those are already covered by the requested hashes.
  let height = treeHeight(q.length.int)
  let siblings = q.proofLayers.int + 1 - height
  let size = q.length.int * 32
  if siblings < 0 or data.len != size + siblings * 32: return false
  var node = layerRoot(data.substr(0, size - 1), q.baseLayer.int)
  var index = q.index shr height
  for i in 0 ..< siblings:
    let sibling = data.readHash(size + i * 32)
    if (index and 1) == 0: node = merkleParent(node, sibling)
    else: node = merkleParent(sibling, node)
    index = index shr 1
  node == q.root

proc acceptLayerReply*(window: LayerExchange, info: var TorrentInfo,
                       source: string, generation: uint32, q: HashRequest,
                       data: string): LayerReply =
  ## Empty payload means hash reject. Ignore mismatched and stale replies,
  ## and release just the failed request for immediate reassignment.
  for i in 0 ..< window.slots.len:
    let slot = addr window.slots[i]
    if slot.source != source or slot.source.len == 0 or slot.generation != generation or
        slot.request != q: continue
    if not validProof(q, data):
      slot.source = ""
      return lrRejected
    let total = info.countPieces(info.fileForRoot(q.root))
    var part = window.partial.getOrDefault(q.root)
    if part == nil:
      part = PartialLayer(data: newString(total * 32), remaining: total)
      window.partial[q.root] = part
    let real = min(total - q.index.int, q.length.int)
    copyMem(addr part.data[q.index.int * 32], unsafeAddr data[0], real * 32)
    part.remaining -= real
    if part.remaining == 0:
      info.installPieceLayer(q.root, move(part.data))
      window.partial.del(q.root)
    window.slots.del(i)
    inc window.receivedBatches
    window.fillWindow(info)
    return lrAccepted

proc hashRange*(info: TorrentInfo, q: HashRequest): HashRange =
  ## Validate all externally supplied offsets and shift counts before use.
  let fi = info.fileForRoot(q.root)
  if fi < 0 or q.length < 2 or q.length > MaxHashRange or
      (q.length and (q.length - 1)) != 0 or q.index mod q.length != 0:
    return
  let base = pieceLevel(info.pieceLength)
  if q.baseLayer != 0 and q.baseLayer != base.uint32: return
  let blocks = int(1 + (info.files[fi].length - 1) div MerkleBlockSize)
  let level = q.baseLayer.int
  let height = treeHeight(blocks)
  if level >= height or q.proofLayers >= uint32(height - level) or
      q.index.uint64 + q.length.uint64 > (1'u64 shl (height - level)) or
      q.index.uint64 >= uint64(((blocks - 1) shr level) + 1):
    return
  if info.files[fi].length > info.pieceLength and not info.hasLayer(q.root): return
  result = HashRange(valid: true, fileIndex: fi)
  let subtree = treeHeight(q.length.int)
  result.replyBytes = 32 * (q.length.int + max(0, q.proofLayers.int + 1 - subtree))
  if level == 0 and base > 0:
    let span = max(subtree, min(base, q.proofLayers.int + 1))
    result.firstLeaf = (q.index.int shr span) shl span
    result.leafCount = 1 shl span
    result.realLeaves = min(result.leafCount, blocks - result.firstLeaf)

proc leafSubtree(leaves: openArray[Hash256], start, level: int): Hash256 =
  if level == 0: return leaves[start]
  let half = 1 shl (level - 1)
  merkleParent(leafSubtree(leaves, start, level - 1),
               leafSubtree(leaves, start + half, level - 1))

proc hashReply*(info: TorrentInfo, q: HashRequest, leaves: openArray[Hash256] = []): string =
  ## Precomputed piece-layer nodes serve ordinary magnet requests. For
  ## sub-piece proofs the caller provides the required verified leaf hashes
  ## (including implicit all-zero digests at the end of the last piece).
  let span = info.hashRange(q)
  if not span.valid or leaves.len != span.leafCount: return ""
  let base = pieceLevel(info.pieceLength)
  let height = treeHeight(q.length.int)
  let siblings = span.replyBytes div 32 - q.length.int
  result = newString(span.replyBytes)
  var offset = 0
  template appendNode(level, index: int) =
    let hash = if level >= base: info.pieceNode(span.fileIndex, level, index)
               else: leafSubtree(leaves, (index shl level) - span.firstLeaf, level)
    copyMem(addr result[offset], unsafeAddr hash[0], 32)
    offset += 32
  for i in 0 ..< q.length.int:
    appendNode(q.baseLayer.int, q.index.int + i)
  for i in 0 ..< siblings:
    let level = q.baseLayer.int + height + i
    let index = (q.index.int shr (height + i)) xor 1
    appendNode(level, index)
