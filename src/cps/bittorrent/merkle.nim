## BEP 52 file trees. Each leaf authenticates one unpadded 16 KiB block.
## Missing leaves are all-zero digests, including below the piece layer.
## Cryptographic digests are computed by the same OpenSSL as BEP 3.

import std/bitops
import sha1

const
  MerkleBlockSize* = 16 * 1024
  MaxHashRange* = 8192  ## Maximum supported base hashes per BEP 52 reply
type
  Hash256* = array[32, byte]
  HashRequest* = object
    ## BEP 52 hash request. Hashes and rejections echo all five fields.
    root*: Hash256
    baseLayer*, index*, length*, proofLayers*: uint32
  PieceCheck* = object
    ## Immutable checks for one worker job, independent of the live session.
    size*: int
    padding*: int
    v1*: bool
    v2*: bool
    sha1Hash*: array[20, byte]
    piecesRoot*: Hash256
    leafCount*: int

proc opensslSha256(data: pointer, size: csize_t, digest: pointer): pointer
  {.cdecl, importc: "SHA256".}
proc newContext(): pointer {.cdecl, importc: "EVP_MD_CTX_new".}
proc freeContext(ctx: pointer) {.cdecl, importc: "EVP_MD_CTX_free".}
proc digestSha1(): pointer {.cdecl, importc: "EVP_sha1".}
proc digestInit(ctx, algo, engine: pointer): cint {.cdecl, importc: "EVP_DigestInit_ex".}
proc digestUpdate(ctx, data: pointer, length: csize_t): cint {.cdecl, importc: "EVP_DigestUpdate".}
proc digestFinal(ctx, digest: pointer, size: ptr cuint): cint {.cdecl, importc: "EVP_DigestFinal_ex".}

proc digest(data: pointer, length: int): Hash256 {.inline.} =
  if opensslSha256(data, length.csize_t, addr result[0]) == nil:
    raise newException(ValueError, "SHA-256 unavailable")

proc sha256*(data: openArray[char]): Hash256 {.inline.} =
  ## Compute the SHA-256 digest of a byte string.
  let bytes = if data.len == 0: nil else: unsafeAddr data[0]
  digest(bytes, data.len)

proc truncated*(hash: Hash256): array[20, byte] {.inline.} =
  ## Return the 20-byte routing key used on the wire and by discovery.
  copyMem(addr result[0], unsafeAddr hash[0], result.len)

proc hashBytes*(hash: Hash256): string =
  ## Serialize one hash in its binary wire format.
  result = newString(32)
  copyMem(addr result[0], unsafeAddr hash[0], 32)

proc readHash*(data: string, start = 0): Hash256 =
  ## Read one binary hash, rejecting incomplete values.
  if start < 0 or start > data.len - 32:
    raise newException(ValueError, "short SHA-256 hash")
  copyMem(addr result[0], unsafeAddr data[start], 32)

proc merkleParent*(left, right: Hash256): Hash256 {.inline.} =
  ## Hash a pair of adjacent nodes.
  let pair = [left, right]
  digest(unsafeAddr pair[0][0], 64)

proc zeroNode*(level: int): Hash256 =
  ## Return the padding hash at the requested height above the leaf layer.
  for i in 0 ..< level:
    result = merkleParent(result, result)

proc treeHeight*(leaves: int): int {.inline.} =
  ## Smallest binary tree height covering this many real nodes.
  if leaves <= 1: 0 else: fastLog2(leaves - 1) + 1

proc pieceLevel*(pieceLength: int): int {.inline.} =
  ## Height of a piece above the 16 KiB leaf layer.
  fastLog2(pieceLength div MerkleBlockSize)

type TreeFold = object
  levels: array[33, Hash256]
  used: int

proc push(tree: var TreeFold, value: Hash256, level = 0) =
  # Fold completed subtrees immediately. Even a very large file needs
  # just one saved node at each level, with no piece-sized allocation.
  var node = value
  var h = level
  var index = tree.used shr h
  while (index and 1) != 0:
    node = merkleParent(tree.levels[h], node)
    index = index shr 1
    inc h
  tree.levels[h] = node
  tree.used += 1 shl level

proc finish(tree: var TreeFold, width, base: int): Hash256 =
  var level = 0
  var padding = default(Hash256)
  if tree.used < width:
    padding = zeroNode(base)
  while tree.used < width:
    while (tree.used and (1 shl level)) == 0:
      padding = merkleParent(padding, padding)
      inc level
    tree.push(padding, level)
  tree.levels[fastLog2(width)]

proc pieceRoot*(data: openArray[char], width: int): Hash256 =
  ## Compute the root covering width leaf slots. A one-piece file uses
  ## just enough slots to cover the file, rounded up to a power of two.
  if data.len == 0 or width <= 0 or width > (1 shl 30) or
      (width and (width - 1)) != 0 or (data.len - 1) div MerkleBlockSize >= width:
    raise newException(ValueError, "invalid BEP 52 piece width")
  if width == 1: return sha256(data)
  var tree: TreeFold
  var offset = 0
  while offset < data.len:
    let size = min(MerkleBlockSize, data.len - offset)
    tree.push(digest(unsafeAddr data[offset], size))
    offset += size
  tree.finish(width, 0)

proc layerRoot*(layer: string, base: int): Hash256 =
  ## Check a complete BEP 52 piece layer against its authenticated file root.
  if layer.len == 0 or layer.len mod 32 != 0 or layer.len div 32 > (1 shl 30) or
     base notin 0 .. 30:
    raise newException(ValueError, "invalid BEP 52 hash layer")
  var tree: TreeFold
  for i in 0 ..< layer.len div 32:
    tree.push(layer.readHash(i * 32))
  tree.finish(1 shl treeHeight(tree.used), base)

proc matchesPaddedV1(check: PieceCheck, data: openArray[char]): bool =
  # V1 hashes include the alignment gap. Stream zeros without
  # allocating a second piece or reading a synthetic file from disk.
  let ctx = newContext()
  if ctx == nil: raise newException(ValueError, "cannot create SHA-1 context")
  defer: freeContext(ctx)
  if digestInit(ctx, digestSha1(), nil) != 1 or
     digestUpdate(ctx, unsafeAddr data[0], data.len.csize_t) != 1:
    raise newException(ValueError, "cannot initialize SHA-1")
  var zeros: array[MerkleBlockSize, byte]
  var remaining = check.padding
  while remaining > 0:
    let n = min(remaining, zeros.len)
    if digestUpdate(ctx, addr zeros[0], n.csize_t) != 1:
      raise newException(ValueError, "cannot hash alignment padding")
    remaining -= n
  var hash: array[20, byte]
  var length: cuint
  if digestFinal(ctx, addr hash[0], addr length) != 1 or length != 20:
    raise newException(ValueError, "cannot finish SHA-1")
  hash == check.sha1Hash

proc matchesV1(check: PieceCheck, data: openArray[char]): bool {.inline.} =
  if check.padding == 0: sha1(unsafeAddr data[0], data.len) == check.sha1Hash
  else: check.matchesPaddedV1(data)

proc checkPiece*(check: PieceCheck, data: openArray[char]): bool {.gcsafe.} =
  ## Require every applicable digest to match before storage or upload.
  data.len > 0 and data.len == check.size and (check.v1 or check.v2) and
    (not check.v1 or check.matchesV1(data)) and
    (not check.v2 or pieceRoot(data, check.leafCount) == check.piecesRoot)
