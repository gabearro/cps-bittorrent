## Torrent metainfo (.torrent file) parser.
##
## Parses BEP 3, BEP 47 padded, BEP 52 and hybrid torrents, retaining their wire identities.

import std/[tables, strutils]
when defined(macosx):
  import ./private/darwin_names
else:
  from std/unicode import validateUtf8, toLower
import bencode
import sha1
import merkle
export merkle

const
  HexLower = "0123456789abcdef"
  HexUpper = "0123456789ABCDEF"
  # Bound the amount of implicit zero data a single verification can hash.
  # This is also the largest leaf-hash reply supported for a BEP 52 piece.
  MaxAlignedPieceLength = MaxHashRange * MerkleBlockSize

type
  FileEntry* = object
    path*: string        ## Relative path (joined with /)
    length*: int64       ## File size in bytes
    padLength*: int64    ## Alignment gap after this file, never written to disk
    piecesRoot*: Hash256 ## BEP 52 root for a non-empty file
    logicalStart: int64
    isPadding: bool

  FileTrees = ref object
    # Share immutable piece layers across the client, storage and picker.
    byRoot: Table[Hash256, int]
    layers: Table[Hash256, string]
    parents: Table[Hash256, seq[seq[Hash256]]]
    count: int
    missing: int

  TorrentInfo* = object
    infoHash*: array[20, byte]   ## Routing key (v1 hash, or truncated v2)
    infoHashV1*: array[20, byte] ## V1 identity even when a v2-only magnet selected a hybrid
    infoHashV2*: Hash256         ## Full SHA-256 identity of v2 or hybrid metadata
    metaVersion*: int            ## 2 for BEP 52, zero for BEP 3
    name*: string                ## Suggested name for file/directory
    pieceLength*: int            ## Bytes per piece
    pieces*: string              ## Concatenated SHA1 hashes (20 bytes each)
    totalLength*: int64          ## Total size of all files
    files*: seq[FileEntry]       ## File list (single file = 1 entry)
    multiFile*: bool             ## Directory layout, even for one v1 files entry
    isPrivate*: bool             ## Private tracker flag
    trees: FileTrees
    legacyOnly: bool
    paddedV1Span: int64          ## Wire bytes for a v1-only layout with alignment gaps

  MagnetSourceHints* = object
    ## Untrusted suggestions outside the authenticated info dictionary.
    ## The source digest prevents reusing them for a different magnet.
    sourceKey*: string
    trackerTiers*: seq[seq[string]]
    webSeeds*: seq[string]

  TorrentMetainfo* = object
    info*: TorrentInfo
    announce*: string            ## Primary tracker URL
    announceList*: seq[seq[string]]  ## BEP 12 multi-tracker tiers
    trackersFromMagnet*: bool    ## Magnet hints need a successful announce before tracker exchange.
    magnetHints*: MagnetSourceHints ## Only entries supplied by a verified xs response
    comment*: string
    createdBy*: string
    creationDate*: int64
    rawInfoDict*: string         ## Raw bencoded info dict (for BEP 9 metadata serving)
    rawPieceLayers*: string      ## Encoded BEP 52 piece layers for cache/export
    urlList*: seq[string]        ## BEP 19: Web seed URLs
    httpSeeds*: seq[string]      ## BEP 17: HTTP seed URLs

  MetainfoError* = object of CatchableError

proc pieceCount*(info: TorrentInfo): int =
  ## Number of pieces in the torrent.
  if info.trees != nil: info.trees.count else: info.pieces.len div 20

proc hasV1*(info: TorrentInfo): bool {.inline.} =
  ## True for BEP 3 and dual-hash hybrid torrents.
  info.metaVersion != 2 or info.pieces.len > 0

proc hasShortTails*(info: TorrentInfo): bool {.inline.} =
  ## Pieces other than the last may end in an alignment gap.
  info.metaVersion == 2 or info.paddedV1Span > 0

proc fileOffset*(info: TorrentInfo, fileIndex: int): int64 =
  ## Start of a file in logical piece space, including earlier alignment gaps.
  if info.trees != nil or info.paddedV1Span > 0: return info.files[fileIndex].logicalStart
  for i in 0 ..< fileIndex: result += info.files[i].length

proc fileAt(info: TorrentInfo, position: int64): int =
  var lo = 0
  var hi = info.files.high
  while lo < hi:
    let mid = lo + (hi - lo + 1) div 2
    if info.files[mid].logicalStart <= position: lo = mid
    else: hi = mid - 1
  lo

proc fileForPiece*(info: TorrentInfo, index: int): int =
  ## Find the single file covering a v2 piece, or return -1 for an invalid index.
  if info.trees == nil or index < 0 or index >= info.trees.count: return -1
  info.fileAt(index.int64 * info.pieceLength)

proc fileForRoot*(info: TorrentInfo, root: Hash256): int =
  ## Resolve an authenticated BEP 52 file root for hash exchange.
  if info.trees == nil: -1 else: info.trees.byRoot.getOrDefault(root, -1)

proc layersComplete*(info: TorrentInfo): bool {.inline.} =
  ## A BEP 9 response omits the top-level piece layers.
  info.trees == nil or info.trees.missing == 0

proc usesV1Fallback*(info: TorrentInfo): bool {.inline.} =
  ## A BTIH-only magnet may resolve to a hybrid on a legacy connection.
  ## No v2 swarm activity is allowed without authenticating the layers.
  info.legacyOnly

proc alternateInfoHash*(info: TorrentInfo): array[20, byte] =
  ## Secondary routing key for hybrid torrents, or the primary when absent.
  if not info.legacyOnly and info.infoHashV2 != default(Hash256):
    let v2 = info.infoHashV2.truncated
    if v2 != info.infoHash: return v2
    if info.infoHashV1 != default(array[20, byte]): return info.infoHashV1
  info.infoHash

proc hasLayer*(info: TorrentInfo, root: Hash256): bool =
  ## Return whether the requested multi-piece layer has been authenticated.
  info.trees != nil and root in info.trees.layers

proc pieceHash*(info: TorrentInfo, index: int): array[20, byte] =
  ## Get the expected SHA1 hash for a piece.
  if index < 0 or index >= info.pieces.len div 20:
    raise newException(MetainfoError, "piece index out of range: " & $index)
  let offset = index * 20
  copyMem(addr result[0], unsafeAddr info.pieces[offset], 20)

proc v1SpanSize(info: TorrentInfo, index: int): int {.inline.} =
  if index != info.pieceCount - 1: return info.pieceLength
  let wireLength = if info.paddedV1Span > 0: info.paddedV1Span else: info.totalLength
  let rem = wireLength mod info.pieceLength.int64
  if rem == 0: info.pieceLength
  else: rem.int

proc pieceSize*(info: TorrentInfo, index: int): int =
  ## Actual file bytes to request and store, excluding any alignment suffix.
  if info.trees != nil:
    let fi = info.fileForPiece(index)
    if fi < 0: raise newException(MetainfoError, "invalid BEP 52 piece index")
    let relative = index.int64 * info.pieceLength - info.files[fi].logicalStart
    return int(min(info.pieceLength.int64, info.files[fi].length - relative))
  result = info.v1SpanSize(index)
  if info.paddedV1Span > 0:
    if index < 0 or index >= info.pieceCount:
      raise newException(MetainfoError, "invalid padded piece index")
    # A v1 piece can span several payload files, even in a padded torrent.
    # Only the file covering its final wire byte can contribute a gap.
    let last = index.int64 * info.pieceLength + (result - 1)
    let file = addr info.files[info.fileAt(last)]
    if last >= file.logicalStart + file.length:
      result -= file.padLength.int

proc lastPieceLength*(info: TorrentInfo): int =
  ## Payload size of the last piece (may be smaller than pieceLength).
  info.pieceSize(info.pieceCount - 1)

proc pieceSpanSize*(info: TorrentInfo, index: int): int =
  ## Uploads to v1 peers may include the synthetic zero suffix.
  if info.trees == nil: return info.v1SpanSize(index)
  result = info.pieceSize(index)
  if info.hasV1 and result < info.pieceLength:
    result += int(info.files[info.fileForPiece(index)].padLength)

proc pieceCheck*(info: TorrentInfo, index: int): PieceCheck {.gcsafe.} =
  ## Copy only the expected digests and sizes to the verification worker.
  result.size = info.pieceSize(index)
  result.v1 = info.hasV1
  if result.v1: result.sha1Hash = info.pieceHash(index)
  if info.trees == nil:
    if info.paddedV1Span > 0: result.padding = info.v1SpanSize(index) - result.size
    return
  let fi = info.fileForPiece(index)
  let file = addr info.files[fi]
  if result.v1 and result.size < info.pieceLength:
    result.padding = file.padLength.int
  if info.legacyOnly: return
  result.v2 = true
  if file.length <= info.pieceLength:
    result.piecesRoot = file.piecesRoot
    result.leafCount = 1 shl treeHeight(1 + (result.size - 1) div MerkleBlockSize)
  else:
    let part = index - int(file.logicalStart div info.pieceLength)
    result.leafCount = info.pieceLength div MerkleBlockSize
    info.trees.layers.withValue(file.piecesRoot, layer):
      result.piecesRoot = readHash(layer[], part * 32)
    do:
      raise newException(MetainfoError, "piece layer not authenticated")

proc infoHashHex*(info: TorrentInfo): string =
  ## Info hash as lowercase hex string.
  result = newStringOfCap(40)
  for b in info.infoHash:
    result.add(HexLower[b.int shr 4])
    result.add(HexLower[b.int and 0x0F])

proc infoHashUrlEncoded*(info: TorrentInfo): string =
  ## Info hash as URL-encoded string for tracker requests.
  result = newStringOfCap(60)
  for b in info.infoHash:
    result.add('%')
    result.add(HexUpper[b.int shr 4])
    result.add(HexUpper[b.int and 0x0F])

proc fileLength(node: BencodeValue, context: string): int64 =
  result = node.requireInt("length", context)
  if result < 0:
    raise newException(MetainfoError, "negative file length in " & context)

proc validateComponent(name: string) =
  if name.len == 0 or name in [".", ".."] or name.find({'/', '\\', '\0'}) >= 0:
    raise newException(MetainfoError, "invalid file path component")

proc payloadPathKey*(path: string, ignoreCase: bool): string =
  ## A disk comparison key only. On macOS, canonically equivalent Unicode
  ## spellings can refer to the same entry even with case-sensitive lookup.
  when defined(macosx):
    for c in path:
      if c >= '\x80':
        result = normalizedFilename(path, ignoreCase)
        if result.len > 0: return
        break
  else:
    if ignoreCase and path.validateUtf8 < 0: return path.toLower
  result = if ignoreCase: path.toLowerAscii else: path

proc validatePayloadPaths*(files: openArray[FileEntry], ignoreCase = false,
                           forStorage = false) =
  ## Check all declared files before creating any of them. A path component
  ## under a given parent is either one file (-1) or one directory (>0).
  ## Enable ignoreCase only when the target volume folds case. Parsing
  ## preserves valid names that are distinct on a case-sensitive volume.
  if files.len < 2: return
  var nodes: Table[(int, string), int]
  for file in files:
    let normalized = if forStorage or ignoreCase: payloadPathKey(file.path, ignoreCase)
                     else: ""
    let path {.cursor.} = if forStorage or ignoreCase: normalized else: file.path
    var parent, start: int
    while true:
      let slash = path.find('/', start)
      if slash < 0:
        if nodes.hasKeyOrPut((parent, path.substr(start)), -1):
          raise newException(MetainfoError, "duplicate payload path or folder: " & file.path)
        break
      parent = nodes.mgetOrPut((parent, path.substr(start, slash - 1)), nodes.len + 1)
      if parent < 0:
        raise newException(MetainfoError, "payload file used as folder: " & file.path)
      start = slash + 1

proc parseFileEntry(fileNode: BencodeValue): FileEntry =
  if fileNode.kind != bkDict:
    raise newException(MetainfoError, "invalid file entry")
  result.length = fileNode.fileLength("file entry")
  result.isPadding = 'p' in fileNode.optStr("attr")
  # A padding path is advisory. It may be omitted or repeated.
  if result.isPadding: return
  let pathNode = fileNode.getOrDefault("path")
  if pathNode == nil or pathNode.kind != bkList or pathNode.len == 0:
    raise newException(MetainfoError, "missing 'path' in file entry")
  for part in pathNode.listVal:
    if part.kind != bkStr:
      raise newException(MetainfoError, "invalid file path")
    validateComponent(part.strVal)
    if result.path.len > 0: result.path.add('/')
    result.path.add(part.strVal)

proc checkedAdd(total: var int64, length: int64) =
  if length > high(int64) - total:
    raise newException(MetainfoError, "total file length exceeds the int64 range")
  total += length

proc takeInfoString(infoNode: BencodeValue, key: string): string =
  # Both parsing entry points own a fresh decode tree. The original bytes
  # used for hashing and BEP 9 are separate from these decoded fields.
  let field = infoNode.getOrDefault(key)
  if field == nil or field.kind != bkStr:
    raise newException(MetainfoError, "missing '" & key & "' in info dict")
  move(field.strVal)

proc parseV1(infoNode: BencodeValue, info: var TorrentInfo) =
  info.pieces = infoNode.takeInfoString("pieces")
  if info.pieces.len mod 20 != 0:
    raise newException(MetainfoError, "pieces length not multiple of 20")
  let filesNode = infoNode.getOrDefault("files")
  var padding: int64
  if filesNode != nil:
    info.multiFile = true
    if filesNode.kind != bkList or "length" in infoNode:
      raise newException(MetainfoError, "invalid multi-file layout")
    var lastPayload = -1
    for fileNode in filesNode.listVal:
      let fe = parseFileEntry(fileNode)
      let start = info.totalLength
      info.totalLength.checkedAdd(fe.length)
      if fe.isPadding and info.metaVersion != 2:
        # BEP 47 in v1. A gap must fill exactly the current piece's tail.
        # Hybrid validation needs the original v1 list, including its pads.
        let gap = info.pieceLength - start mod info.pieceLength
        if lastPayload < 0 or gap == info.pieceLength or fe.length != gap or
            info.pieceLength > MaxAlignedPieceLength:
          raise newException(MetainfoError, "invalid v1 alignment padding")
        info.files[lastPayload].padLength = gap
        padding += gap
      else:
        if fe.length > 0: lastPayload = info.files.len
        info.files.add(fe)
    if info.metaVersion != 2: validatePayloadPaths(info.files)
  else:
    let length = infoNode.fileLength("single-file info")
    info.totalLength = length
    info.files = @[FileEntry(path: info.name, length: length)]
  let expected = if info.totalLength == 0: 0'i64
                 else: 1 + (info.totalLength - 1) div info.pieceLength
  if info.pieceCount.int64 != expected:
    raise newException(MetainfoError, "piece hash count mismatch, expected " &
      $expected & " and found " & $info.pieceCount)
  if padding > 0:
    # Keep wire offsets for file mapping while counting only payload bytes
    # toward transfer progress, selection and disk space.
    info.paddedV1Span = info.totalLength
    info.totalLength -= padding
    var offset: int64
    for file in info.files.mitems:
      file.logicalStart = offset
      offset += file.length + file.padLength

proc parseTree(node: BencodeValue, path: var string, files: var seq[FileEntry]) =
  if node.kind != bkDict or node.len == 0:
    raise newException(MetainfoError, "invalid BEP 52 file tree")
  let properties = node.getOrDefault("")
  if properties != nil:
    if path.len == 0 or node.len != 1 or properties.kind != bkDict:
      raise newException(MetainfoError, "file cannot be the root or a directory")
    let attr = properties.optStr("attr")
    if 'p' in attr or 'l' in attr:
      raise newException(MetainfoError, "padding and links are not payload files")
    var entry = FileEntry(path: path, length: properties.fileLength("file tree"))
    let root = properties.getOrDefault("pieces root")
    if entry.length > 0:
      if root == nil or root.kind != bkStr or root.strVal.len != 32:
        raise newException(MetainfoError, "missing or invalid pieces root")
      entry.piecesRoot = readHash(root.strVal)
    elif root != nil:
      raise newException(MetainfoError, "empty file cannot have a pieces root")
    files.add(move(entry))
    return
  var previous: string
  for component, child in node.dictVal:
    validateComponent(component)
    if previous.len > 0 and cmp(previous, component) >= 0:
      raise newException(MetainfoError, "unordered BEP 52 file tree")
    previous = component
    let start = path.len
    if start > 0: path.add('/')
    path.add(component)
    parseTree(child, path, files)
    path.setLen(start)

proc validateHybrid(legacy: seq[FileEntry], files: var seq[FileEntry], pieceLength: int) =
  # Traverse both descriptions in wire order. Padding names are advisory
  # and may repeat, but the bytes before every real file must agree.
  var next = 0
  var lastContent = -1
  var position: int64
  for fe in legacy:
    if fe.isPadding:
      let gap = pieceLength - (position mod pieceLength)
      if lastContent < 0 or gap == pieceLength or fe.length != gap:
        raise newException(MetainfoError, "invalid hybrid alignment padding")
      files[lastContent].padLength = gap
    else:
      if next >= files.len or files[next].path != fe.path or
          files[next].length != fe.length or (fe.length > 0 and position mod pieceLength != 0):
        raise newException(MetainfoError, "hybrid file layout mismatch")
      if fe.length > 0: lastContent = next
      inc next
    position.checkedAdd(fe.length)
  if next != files.len:
    raise newException(MetainfoError, "hybrid file count mismatch")

proc parseV2(node: BencodeValue, info: var TorrentInfo) =
  let length = info.pieceLength
  # A single piece must fit the largest leaf-hash reply we can service.
  if length < MerkleBlockSize or (length and (length - 1)) != 0 or
      length > MaxAlignedPieceLength:
    raise newException(MetainfoError, "invalid BEP 52 piece length")
  var path: string
  var files: seq[FileEntry]
  parseTree(node.requireDict("file tree", "info dict"), path, files)
  let hybrid = info.pieces.len > 0
  if hybrid: validateHybrid(info.files, files, length)
  else: info.multiFile = files.len != 1 or files[0].path != info.name
  var lastContent = files.high
  while lastContent >= 0 and files[lastContent].length == 0: dec lastContent
  if lastContent < 0:
    raise newException(MetainfoError, "empty BEP 52 torrent")
  let trees = FileTrees()
  var offset, payload: int64
  for i, file in files.mpairs:
    file.logicalStart = offset
    if file.length == 0: continue
    let count = 1 + (file.length - 1) div length
    if count > high(int32).int64 - trees.count or
        (file.length - 1) div MerkleBlockSize > high(uint32).int64:
      raise newException(MetainfoError, "too many pieces or blocks in file tree")
    trees.count += count.int
    if file.piecesRoot in trees.byRoot:
      if files[trees.byRoot[file.piecesRoot]].length != file.length:
        raise newException(MetainfoError, "inconsistent lengths for shared pieces root")
    else:
      trees.byRoot[file.piecesRoot] = i
      if count > 1: inc trees.missing
    if not hybrid and i != lastContent and file.length mod length != 0:
      file.padLength = length - file.length mod length
    payload.checkedAdd(file.length)
    offset.checkedAdd(file.length)
    offset.checkedAdd(file.padLength)
  if hybrid and trees.count != info.pieceCount:
    raise newException(MetainfoError, "hybrid piece count mismatch")
  info.totalLength = payload
  info.files = move(files)
  info.trees = trees

proc pieceParents(layer: string, base: int): seq[seq[Hash256]] =
  # Store only real ancestors so a hash reply costs O(request + proof)
  # regardless of file size. The complete padding subtrees are implicit.
  var count = layer.len div 32
  var pad = zeroNode(base)
  while count > 1:
    let pairs = (count + 1) div 2
    var upper = newSeq[Hash256](pairs)
    for i in 0 ..< pairs:
      template child(n: int): Hash256 =
        if n >= count: pad
        elif result.len == 0: readHash(layer, n * 32)
        else: result[^1][n]
      upper[i] = merkleParent(child(i * 2), child(i * 2 + 1))
    result.add(move(upper))
    count = pairs
    if count > 1: pad = merkleParent(pad, pad)

proc pieceNode*(info: TorrentInfo, fileIndex, height, index: int): Hash256 =
  ## Read an authenticated hash at or above the BEP 52 piece layer.
  let file = addr info.files[fileIndex]
  let base = pieceLevel(info.pieceLength)
  let count = int((file.length - 1) div info.pieceLength + 1)
  if height < base or height > base + treeHeight(count) or index < 0:
    raise newException(MetainfoError, "invalid piece layer position")
  let level = height - base
  if index >= ((count - 1) shr level) + 1: return zeroNode(height)
  if count == 1: return file.piecesRoot
  if not info.hasLayer(file.piecesRoot):
    raise newException(MetainfoError, "missing piece layer")
  if level == 0: return info.trees.layers[file.piecesRoot].readHash(index * 32)
  info.trees.parents[file.piecesRoot][level - 1][index]

proc installPieceLayer*(info: var TorrentInfo, root: Hash256, layer: sink string) =
  ## Authenticate a complete BEP 52 layer before allowing pieces to use it.
  ## Only mutate the layout during metadata assembly, before sharing with storage.
  let index = info.fileForRoot(root)
  if index < 0 or info.hasLayer(root) or info.files[index].length <= info.pieceLength:
    raise newException(MetainfoError, "unexpected piece layer")
  let expected = 1 + (info.files[index].length - 1) div info.pieceLength
  if layer.len.int64 != expected * 32:
    raise newException(MetainfoError, "incorrect piece layer size")
  var parents = pieceParents(layer, pieceLevel(info.pieceLength))
  if parents[^1][0] != root:
    raise newException(MetainfoError, "piece layer does not match pieces root")
  info.trees.layers[root] = move(layer)
  info.trees.parents[root] = move(parents)
  dec info.trees.missing

proc encodePieceLayers*(info: TorrentInfo): string =
  ## Export authenticated layers for a BEP 9 metadata cache.
  if info.trees == nil: return ""
  if not info.layersComplete:
    raise newException(MetainfoError, "incomplete BEP 52 piece layers")
  let dict = bDict()
  for root, layer in info.trees.layers:
    dict[root.hashBytes] = bStr(layer)
  encode(dict)

proc parseInfoFields(infoNode: BencodeValue, raw: string, info: var TorrentInfo) =
  # Check the protocol version before interpreting any version-specific keys.
  if "meta version" in infoNode:
    let version = infoNode.requireInt("meta version", "info dict")
    if version != 2:
      raise newException(MetainfoError, "unsupported torrent meta version " & $version)
    info.metaVersion = 2
  info.name = infoNode.takeInfoString("name")
  # The client joins this component onto the selected download directory
  # before storage validates any per-file relative paths.
  validateComponent(info.name)
  let pieceLength = infoNode.requireInt("piece length", "info dict")
  if pieceLength <= 0:
    raise newException(MetainfoError, "piece length must be positive")
  when sizeof(int) < sizeof(int64):
    if pieceLength > high(int).int64:
      raise newException(MetainfoError, "piece length exceeds the platform integer range")
  info.pieceLength = pieceLength.int
  info.isPrivate = infoNode.optInt("private") == 1
  if info.metaVersion != 2 or "pieces" in infoNode or "files" in infoNode or "length" in infoNode:
    parseV1(infoNode, info)
    info.infoHash = sha1(raw)
    info.infoHashV1 = info.infoHash
    if info.metaVersion == 2 and info.pieces.len == 0:
      raise newException(MetainfoError, "empty hybrid v1 layout")
  if info.metaVersion == 2:
    parseV2(infoNode, info)
    info.infoHashV2 = sha256(raw)
    if not info.hasV1: info.infoHash = info.infoHashV2.truncated

proc parseAnnounceTiers(root: BencodeValue): seq[seq[string]] =
  ## Parse BEP 12 announce-list tiers.
  let node = root.getOrDefault("announce-list")
  if node == nil or node.kind != bkList: return
  for tier in node.listVal:
    if tier.kind == bkList:
      var urls: seq[string]
      for url in tier.listVal:
        if url.kind == bkStr and url.strVal.len > 0:
          urls.add(url.strVal)
      if urls.len > 0:
        result.add(urls)

proc parseTorrent*(data: string): TorrentMetainfo =
  ## Parse a .torrent file from raw bytes.
  try:
    var parsed = decodeMetainfo(data)
    let root = parsed.value
    if root.kind != bkDict:
      raise newException(MetainfoError, "torrent root is not a dictionary")

    result.announce = root.optStr("announce")
    result.announceList = parseAnnounceTiers(root)
    result.comment = root.optStr("comment")
    result.createdBy = root.optStr("created by")
    result.creationDate = root.optInt("creation date")

    let infoNode = root.requireDict("info", "torrent")

    result.rawInfoDict = move(parsed.rawInfo)
    parseInfoFields(infoNode, result.rawInfoDict, result.info)
    if result.info.metaVersion == 2:
      let layers = root.requireDict("piece layers", "torrent")
      for key, layer in layers.dictVal:
        if key.len != 32 or layer.kind != bkStr:
          raise newException(MetainfoError, "malformed piece layer")
        result.info.installPieceLayer(readHash(key), layer.strVal)
      if not result.info.layersComplete:
        raise newException(MetainfoError, "missing piece layer")
      result.rawPieceLayers = encode(layers)

    result.urlList = root.optStrList("url-list")
    result.httpSeeds = root.optStrList("httpseeds")
  except BencodeError as e:
    raise newException(MetainfoError, e.msg)
  except ValueError as e:
    raise newException(MetainfoError, "invalid bencoded number, " & e.msg)

proc parseRawInfoDict*(rawInfoDict: string, infoHash: array[20, byte],
                       allowV1Fallback = false): TorrentInfo =
  ## Parse a raw bencoded info dict into TorrentInfo.
  ## Used for BEP 9 metadata exchange (magnet links).
  try:
    let infoNode = decodeMetainfo(rawInfoDict).value
    if infoNode.kind != bkDict:
      raise newException(MetainfoError, "info dict is not a dictionary")
    parseInfoFields(infoNode, rawInfoDict, result)
    if result.infoHash != infoHash:
      if result.metaVersion != 2 or result.infoHashV2.truncated != infoHash:
        raise newException(MetainfoError, "metadata does not match the requested info hash")
      # A v2-only magnet can resolve to hybrid metadata. Keep its active swarm.
      result.infoHash = infoHash
    elif allowV1Fallback and result.hasV1 and not result.layersComplete:
      result.legacyOnly = true
  except BencodeError as e:
    raise newException(MetainfoError, e.msg)
  except ValueError as e:
    raise newException(MetainfoError, "invalid bencoded number, " & e.msg)

proc parseTorrentFile*(path: string): TorrentMetainfo =
  ## Parse a .torrent file from disk (blocking I/O).
  parseTorrent(readFile(path))
