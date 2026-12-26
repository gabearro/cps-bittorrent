## BEP 9: Extension for Peers to Send Metadata Files.
##
## Allows peers to exchange torrent metadata (info dict) over the wire.
## Essential for magnet link support - download metadata from peers
## instead of requiring a .torrent file.

import std/[strutils, sets]
from std/net import isIpAddress
import bencode
import sha1
import merkle
import utils

const
  UtMetadataName* = "ut_metadata"  ## Extension name for BEP 9
  MetadataBlockSize* = 16384       ## 16 KiB per metadata piece
  MaxMetadataSize* = 64 * 1024 * 1024  ## Bound magnet assembly to 4096 pieces
  MaxMagnetPeers* = 32         ## Bound the dial and DNS work from a single link.
  MaxMagnetSources* = 4        ## Bound optional exact-source lookups.
  MaxMagnetSeeds* = 16         ## Maximum BEP 19 mirrors from one magnet.

type
  MetadataMsgType* = enum
    mtRequest = 0
    mtData = 1
    mtReject = 2

  MetadataExchange* = ref object
    infoHash*: array[20, byte]
    infoHashV2*: Hash256
    hasV1*: bool
    totalSize*: int           ## Total metadata size in bytes
    numPieces*: int           ## Number of metadata pieces
    pieces*: seq[string]      ## Downloaded metadata pieces
    received*: seq[bool]      ## Which pieces we have
    receivedCount*: int       ## Count distinct pieces without rescanning the bitmap
    complete*: bool           ## All pieces received and verified

  MagnetPeer* = object
    host*: string              ## Hostname or canonical IP without brackets.
    port*: uint16

  MagnetLink* = object
    ## Full BEP 9 identity. Hybrid links bind both exact topics.
    infoHash*: array[20, byte] ## Routing key for the initial swarm
    infoHashV2*: Hash256
    hasV1*: bool
    displayName*: string
    trackers*: seq[string]
    exactSources*: seq[string]  ## xs: URL of a candidate .torrent, never a tracker
    webSeeds*: seq[string]      ## ws: BEP 19 payload mirrors
    peerHints*: seq[MagnetPeer] ## Optional BEP 9 x.pe endpoints
    selectedFiles*: seq[int]

proc newMetadataExchange*(infoHash: array[20, byte],
                          infoHashV2 = default(Hash256), hasV1 = true): MetadataExchange =
  ## Retain every supplied identity throughout metadata retries.
  MetadataExchange(infoHash: infoHash, infoHashV2: infoHashV2, hasV1: hasV1)

proc initFromSize*(me: MetadataExchange, size: int) =
  ## Initialize piece tracking once we know the metadata size.
  if me.totalSize > 0 or size <= 0 or size > MaxMetadataSize:
    return
  me.totalSize = size
  me.numPieces = (size + MetadataBlockSize - 1) div MetadataBlockSize
  me.pieces = newSeq[string](me.numPieces)
  me.received = newSeq[bool](me.numPieces)

# --- Encoding ---

proc encodeMetadataRequest*(piece: int): string =
  ## Encode a metadata request message.
  let d = bDict()
  d["msg_type"] = bInt(mtRequest.int64)
  d["piece"] = bInt(piece.int64)
  encode(d)

proc encodeMetadataData*(piece: int, totalSize: int, data: string): string =
  ## Encode a metadata data message (dict + raw data appended).
  let d = bDict()
  d["msg_type"] = bInt(mtData.int64)
  d["piece"] = bInt(piece.int64)
  d["total_size"] = bInt(totalSize.int64)
  encode(d) & data

proc encodeMetadataReject*(piece: int): string =
  ## Encode a metadata reject message.
  let d = bDict()
  d["msg_type"] = bInt(mtReject.int64)
  d["piece"] = bInt(piece.int64)
  encode(d)

# --- Decoding ---

proc decodeMetadataMsg*(payload: string): tuple[msgType: MetadataMsgType,
                                                 piece: int,
                                                 totalSize: int,
                                                 data: string] =
  ## Decode a metadata exchange message.
  ## For mtData, the raw metadata piece follows the bencoded dict.
  let parsed = decodePartial(payload, 0)
  let root = parsed.value
  if root.kind != bkDict:
    raise newException(ValueError, "metadata message not a dict")

  let rawMsgType = root.requireInt("msg_type")
  if rawMsgType < ord(MetadataMsgType.low).int64 or rawMsgType > ord(MetadataMsgType.high).int64:
    raise newException(ValueError, "invalid msg_type: " & $rawMsgType)
  result.msgType = MetadataMsgType(rawMsgType)
  let piece = root.requireInt("piece")
  if piece < int.low.int64 or piece > int.high.int64:
    raise newException(ValueError, "metadata piece out of range")
  result.piece = piece.int

  if result.msgType == mtData:
    let totalSize = root.optInt("total_size")
    if totalSize < int.low.int64 or totalSize > int.high.int64:
      raise newException(ValueError, "metadata size out of range")
    result.totalSize = totalSize.int
    result.data = payload.substr(parsed.endPos)

# --- Piece tracking ---

proc receivePiece*(me: MetadataExchange, piece: int, data: string): bool =
  ## Store a received metadata piece. Returns true if all pieces received.
  if piece < 0 or piece >= me.numPieces:
    return false
  let expected = min(MetadataBlockSize, me.totalSize - piece * MetadataBlockSize)
  if data.len != expected:
    return false
  if me.received[piece]:
    return false

  me.pieces[piece] = data
  me.received[piece] = true

  inc me.receivedCount
  me.receivedCount == me.numPieces

proc assembleAndVerify*(me: MetadataExchange): string =
  ## Assemble metadata from pieces and verify against info hash.
  ## Returns the raw info dict on success, empty string on failure.
  if me.numPieces == 0 or me.receivedCount != me.numPieces: return ""
  var assembled = newStringOfCap(me.totalSize)
  for p in me.pieces:
    assembled.add(p)

  if (me.hasV1 and sha1(assembled) != me.infoHash) or
      (not me.hasV1 and me.infoHashV2 == default(Hash256)) or
      (me.infoHashV2 != default(Hash256) and sha256(assembled) != me.infoHashV2):
    me.receivedCount = 0
    for i in 0 ..< me.numPieces:
      me.received[i] = false
      me.pieces[i] = ""
    return ""

  me.complete = true
  assembled

proc getNeededPieces*(me: MetadataExchange): seq[int] =
  ## Get list of pieces we still need.
  for i in 0 ..< me.numPieces:
    if not me.received[i]:
      result.add(i)

proc getMetadataPiece*(infoDict: string, piece: int): string =
  ## Extract a metadata piece from the complete info dict (for serving to peers).
  if piece < 0 or infoDict.len == 0 or piece > (infoDict.len - 1) div MetadataBlockSize:
    return ""
  let offset = piece * MetadataBlockSize
  let length = min(MetadataBlockSize, infoDict.len - offset)
  infoDict.substr(offset, offset + length - 1)

# --- Magnet link parsing ---

proc decodeBase32Hash(s: string): array[20, byte] =
  ## Decode a base32 (RFC 4648) encoded info hash.
  const base32Chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
  var bits = 0
  var value = 0
  var idx = 0
  for c in s:
    let upper = if c >= 'a' and c <= 'z': char(ord(c) - 32) else: c
    let charIdx = base32Chars.find(upper)
    if charIdx < 0:
      raise newException(ValueError, "invalid base32 info hash")
    value = (value shl 5) or charIdx
    bits += 5
    if bits >= 8:
      bits -= 8
      if idx < 20:
        result[idx] = byte((value shr bits) and 0xFF)
        idx += 1

proc parseHexHash(s: string): array[20, byte] =
  ## Parse a 40-char hex string into a 20-byte info hash.
  if not s.allCharsInSet(HexDigits):
    raise newException(ValueError, "invalid hexadecimal info hash")
  for i in 0 ..< 20:
    result[i] = byte(hexDigitToInt(s[i * 2]) shl 4 or hexDigitToInt(s[i * 2 + 1]))

proc parseMagnetPeer(raw: string): MagnetPeer =
  # Optional bad hints do not invalidate the authenticated exact topics.
  # Treat a colon in the host as IPv6 only inside BEP 9 brackets.
  if raw.len > 3 * 260: return
  for i, c in raw:
    if c == '%' and (i + 2 >= raw.len or raw[i+1] notin HexDigits or raw[i+2] notin HexDigits):
      return
  let value = percentDecode(raw)
  let endHost = value.rfind(':')
  if endHost notin 1..254 or value.len - endHost notin 2..6: return
  let digits = value[endHost + 1 .. ^1]
  if not digits.allCharsInSet(Digits): return
  let port = safeParseInt(digits)
  if port notin 1..65535: return
  var host = value[0 ..< endHost].toLowerAscii()
  if host[0] == '[':
    if host[^1] != ']' or ':' notin host: return
    host = host[1 .. ^2]
    if not isIpAddress(host): return
    host = unmapIpv4(canonicalizeIpv6(host))
  elif host.allCharsInSet(Digits + {'.'}):
    if not isIpAddress(host): return
  else:
    let name = if host[^1] == '.': host[0 .. ^2] else: host
    if name.len notin 1..253: return
    for label in name.split('.'):
      if label.len notin 1..63 or label[0] == '-' or label[^1] == '-' or
          not label.allCharsInSet({'a'..'z', '-'} + Digits):
        return
  MagnetPeer(host: host, port: uint16(port))

proc parseMagnet*(uri: string): MagnetLink =
  ## Parse BEP 9 v1, v2 or hybrid exact topics, preserving the full v2 digest.
  ## BEP 53: `so` parameter specifies file indices to download (comma-separated,
  ## supports ranges like "0-4,6,8"). Tracker URLs and file indices keep their
  ## first occurrence. Invalid BTIH values, invalid selections, and more than
  ## one million expanded indices (including duplicates) raise ValueError.
  if uri.len < 8 or cmpIgnoreCase(uri[0..<8], "magnet:?") != 0:
    raise newException(ValueError, "not a magnet link")

  var trackersSeen: HashSet[string]
  var filesSeen: HashSet[int]
  # Bound the total expansion work, including repeated/overlapping ranges.
  var remaining = 1_000_000
  let fragment = uri.find('#', 8)
  let query = if fragment < 0: uri[8..^1] else: uri[8 ..< fragment]
  for param in query.split('&'):
    let eqIdx = param.find('=')
    if eqIdx < 0:
      continue
    let key = param[0 ..< eqIdx]
    let raw = param[eqIdx + 1 .. ^1]
    if key in ["xs", "ws"]:
      # Optional hints are decoded exactly once. Discard malformed escapes
      # instead of silently turning them into a different URL.
      if raw.len notin 1..6144: continue
      var valid = true
      for i, c in raw:
        if c == '%' and (i+2 >= raw.len or raw[i+1] notin HexDigits or raw[i+2] notin HexDigits):
          valid = false
          break
      if not valid: continue
      let hint = percentDecode(raw)
      if hint.len > 2048 or hint.find({'\0'..' ', '\127'}) >= 0: continue
      if key == "xs":
        if result.exactSources.len < MaxMagnetSources and hint notin result.exactSources:
          result.exactSources.add(hint)
      elif result.webSeeds.len < MaxMagnetSeeds and hint notin result.webSeeds:
        result.webSeeds.add(hint)
      continue
    if key == "x.pe":
      if result.peerHints.len < MaxMagnetPeers:
        let hint = parseMagnetPeer(raw)
        if hint.port != 0 and hint notin result.peerHints:
          result.peerHints.add(hint)
      continue
    let value = percentDecode(raw)
    case key
    of "xt":
      if value.len >= 9 and cmpIgnoreCase(value[0..<9], "urn:btih:") == 0:
        let hashStr = value[9..^1]
        let hash = case hashStr.len
        of 40: parseHexHash(hashStr)
        of 32: decodeBase32Hash(hashStr)
        else: raise newException(ValueError, "invalid info hash length")
        if hash == default(array[20, byte]) or (result.hasV1 and result.infoHash != hash):
          raise newException(ValueError, "invalid or conflicting BTIH topics")
        result.hasV1 = true
        result.infoHash = hash
      elif value.len >= 9 and cmpIgnoreCase(value[0..<9], "urn:btmh:") == 0:
        # Multihash 0x12 (SHA-256), 0x20 (32 bytes).
        if value.len != 77 or value[9 .. 12] != "1220" or
            not value[13 .. ^1].allCharsInSet(HexDigits):
          raise newException(ValueError, "invalid SHA-256 BTMH topic")
        let hash = readHash(parseHexStr(value[13 .. ^1]))
        if hash == default(Hash256) or
            (result.infoHashV2 != default(Hash256) and hash != result.infoHashV2):
          raise newException(ValueError, "invalid or conflicting BTMH topics")
        result.infoHashV2 = hash
    of "dn":
      result.displayName = value
    of "tr":
      if value.len > 0 and not trackersSeen.containsOrIncl(value):
        result.trackers.add(value)
    of "so":
      for part in value.split(','):
        let bounds = part.split('-', maxsplit = 1)
        if bounds.len == 0 or not bounds[0].allCharsInSet(Digits) or
           not bounds[^1].allCharsInSet(Digits):
          raise newException(ValueError, "invalid file selection")
        let first = safeParseInt(bounds[0], -1)
        let last = safeParseInt(bounds[^1], -1)
        if first < 0 or last < first or last - first >= remaining:
          raise newException(ValueError, "invalid or excessive file selection")
        let count = last - first + 1
        remaining -= count
        for offset in 0 ..< count:
          let index = first + offset
          if not filesSeen.containsOrIncl(index):
            result.selectedFiles.add(index)

  if not result.hasV1:
    if result.infoHashV2 == default(Hash256):
      raise newException(ValueError, "magnet link missing valid xt (info hash)")
    result.infoHash = result.infoHashV2.truncated

proc parseMagnetLink*(uri: string): tuple[infoHash: array[20, byte],
                                           displayName: string,
                                           trackers: seq[string],
                                           selectedFiles: seq[int]] =
  ## Legacy v1 tuple. Use parseMagnet for full v2 and hybrid identities.
  let link = parseMagnet(uri)
  if not link.hasV1:
    raise newException(ValueError, "use parseMagnet for v2-only links")
  (link.infoHash, link.displayName, link.trackers, link.selectedFiles)
