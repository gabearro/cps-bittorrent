## Tests for torrent metainfo parsing.

import std/strutils
import cps/bittorrent/bencode
import cps/bittorrent/metainfo
import cps/bittorrent/sha1

# Create a minimal valid torrent and verify parsing
block testSingleFileTorrent:
  let info = bDict()
  info["name"] = bStr("test_file.txt")
  info["piece length"] = bInt(262144)
  info["length"] = bInt(1000)
  # Create 1 piece hash (20 bytes)
  var fakeHash = ""
  for i in 0 ..< 20:
    fakeHash.add(char(i))
  info["pieces"] = bStr(fakeHash)

  let root = bDict()
  root["announce"] = bStr("http://tracker.example.com/announce")
  root["info"] = info
  root["comment"] = bStr("test torrent")
  root["created by"] = bStr("test suite")
  root["creation date"] = bInt(1700000000)

  let encoded = encode(root)
  let meta = parseTorrent(encoded)

  assert meta.announce == "http://tracker.example.com/announce"
  assert meta.comment == "test torrent"
  assert meta.createdBy == "test suite"
  assert meta.creationDate == 1700000000

  assert meta.info.name == "test_file.txt"
  assert meta.info.pieceLength == 262144
  assert meta.info.totalLength == 1000
  assert meta.info.files.len == 1
  assert meta.info.files[0].path == "test_file.txt"
  assert meta.info.files[0].length == 1000
  assert not meta.info.isPrivate

  # Info hash should be SHA1 of the raw bencoded info dict
  let rawInfo = extractRawValue(encoded, "info")
  let expectedHash = sha1(rawInfo)
  assert meta.info.infoHash == expectedHash

  echo "PASS: single file torrent"

# Multi-file torrent
block testMultiFileTorrent:
  let info = bDict()
  info["name"] = bStr("my_album")
  info["piece length"] = bInt(262144)

  let file1 = bDict()
  file1["length"] = bInt(5000)
  file1["path"] = bList(bStr("track01.mp3"))

  let file2 = bDict()
  file2["length"] = bInt(3000)
  file2["path"] = bList(bStr("subdir"), bStr("track02.mp3"))

  info["files"] = bList(file1, file2)

  # Need ceil(8000/262144) = 1 piece hash
  var fakeHash = ""
  for i in 0 ..< 20:
    fakeHash.add(char(i))
  info["pieces"] = bStr(fakeHash)

  let root = bDict()
  root["announce"] = bStr("http://tracker.example.com/announce")
  root["info"] = info

  let meta = parseTorrent(encode(root))
  assert meta.info.name == "my_album"
  assert meta.info.totalLength == 8000
  assert meta.info.files.len == 2
  assert meta.info.files[0].path == "track01.mp3"
  assert meta.info.files[0].length == 5000
  assert meta.info.files[1].path == "subdir/track02.mp3"
  assert meta.info.files[1].length == 3000

  echo "PASS: multi-file torrent"

# Private flag
block testPrivateFlag:
  let info = bDict()
  info["name"] = bStr("private.txt")
  info["piece length"] = bInt(262144)
  info["length"] = bInt(100)
  var fakeHash = ""
  for i in 0 ..< 20: fakeHash.add(char(i))
  info["pieces"] = bStr(fakeHash)
  info["private"] = bInt(1)

  let root = bDict()
  root["announce"] = bStr("http://private-tracker.example.com/announce")
  root["info"] = info

  let meta = parseTorrent(encode(root))
  assert meta.info.isPrivate

  echo "PASS: private flag"

# Announce list (BEP 12)
block testAnnounceList:
  let info = bDict()
  info["name"] = bStr("test")
  info["piece length"] = bInt(262144)
  info["length"] = bInt(100)
  var fakeHash = ""
  for i in 0 ..< 20: fakeHash.add(char(i))
  info["pieces"] = bStr(fakeHash)

  let root = bDict()
  root["announce"] = bStr("http://primary.example.com/announce")
  root["announce-list"] = bList(
    bList(bStr("http://primary.example.com/announce"), bStr("http://backup.example.com/announce")),
    bList(bStr("udp://tracker2.example.com:6969/announce"))
  )
  root["info"] = info

  let meta = parseTorrent(encode(root))
  assert meta.announceList.len == 2
  assert meta.announceList[0].len == 2
  assert meta.announceList[0][0] == "http://primary.example.com/announce"
  assert meta.announceList[1].len == 1
  assert meta.announceList[1][0] == "udp://tracker2.example.com:6969/announce"

  echo "PASS: announce list"

# Piece count and piece hash
block testPieceHelpers:
  let info = bDict()
  info["name"] = bStr("test")
  info["piece length"] = bInt(100)
  info["length"] = bInt(250)  # 3 pieces: 100, 100, 50
  var piecesStr = ""
  for p in 0 ..< 3:
    for i in 0 ..< 20:
      piecesStr.add(char(p * 20 + i))
  info["pieces"] = bStr(piecesStr)

  let root = bDict()
  root["announce"] = bStr("http://example.com")
  root["info"] = info

  let meta = parseTorrent(encode(root))
  assert meta.info.pieceCount == 3
  assert meta.info.pieceSize(0) == 100
  assert meta.info.pieceSize(1) == 100
  assert meta.info.pieceSize(2) == 50
  assert meta.info.lastPieceLength == 50

  let h0 = meta.info.pieceHash(0)
  assert h0[0] == 0
  let h2 = meta.info.pieceHash(2)
  assert h2[0] == 40

  echo "PASS: piece helpers"

# Info hash encoding
block testInfoHashEncoding:
  let info = bDict()
  info["name"] = bStr("test")
  info["piece length"] = bInt(262144)
  info["length"] = bInt(100)
  var fakeHash = ""
  for i in 0 ..< 20: fakeHash.add(char(i))
  info["pieces"] = bStr(fakeHash)

  let root = bDict()
  root["announce"] = bStr("http://example.com")
  root["info"] = info

  let meta = parseTorrent(encode(root))

  let hex = meta.info.infoHashHex
  assert hex.len == 40
  for c in hex:
    assert c in {'0'..'9', 'a'..'f'}

  let urlEnc = meta.info.infoHashUrlEncoded
  assert urlEnc.len == 60  # 20 * 3 (%XX)
  assert urlEnc.startsWith("%")

  echo "PASS: info hash encoding"

# Error handling
block testMissingInfo:
  let root = bDict()
  root["announce"] = bStr("http://example.com")

  var caught = false
  try:
    discard parseTorrent(encode(root))
  except MetainfoError:
    caught = true
  assert caught
  echo "PASS: missing info dict error"

block testInvalidPiecesLength:
  let info = bDict()
  info["name"] = bStr("test")
  info["piece length"] = bInt(262144)
  info["length"] = bInt(100)
  info["pieces"] = bStr("not_multiple_of_20")

  let root = bDict()
  root["announce"] = bStr("http://example.com")
  root["info"] = info

  var caught = false
  try:
    discard parseTorrent(encode(root))
  except MetainfoError:
    caught = true
  assert caught
  echo "PASS: invalid pieces length error"

proc layout(pieceLength: int64, hashes: string,
            lengths: varargs[int64]): BencodeValue =
  result = bDict()
  result["name"] = bStr("demo")
  result["piece length"] = bInt(pieceLength)
  result["pieces"] = bStr(hashes)
  if lengths.len == 1:
    result["length"] = bInt(lengths[0])
  else:
    let files = bList()
    for i, length in lengths:
      let file = bDict()
      file["length"] = bInt(length)
      file["path"] = bList(bStr("file" & $i))
      files.listVal.add(file)
    result["files"] = files

proc parseBoth(node: BencodeValue): TorrentInfo =
  let raw = encode(node)
  let torrent = parseTorrent("d4:info" & raw & "e")
  doAssert torrent.rawInfoDict == raw
  result = parseRawInfoDict(raw, sha1(raw))
  doAssert result == torrent.info

proc rejectBoth(raw, detail: string) =
  for wrapped in [true, false]:
    try:
      if wrapped:
        discard parseTorrent("d4:info" & raw & "e")
      else:
        discard parseRawInfoDict(raw, sha1(raw))
      doAssert false, "accepted invalid metadata with " & detail
    except MetainfoError as err:
      doAssert detail in err.msg, err.msg

block testOwnedInfoFields:
  # Retain exact wire order and binary strings independently of the decoded
  # layout, including when a caller mutates or drops its input buffer.
  let hashes = repeat("\0\xff", 20 * 1024)
  let raw = "d6:pieces" & $hashes.len & ":" & hashes &
    "4:name4:demo12:piece lengthi4e6:lengthi8192ee"
  var wire = "d4:info" & raw & "e"
  var meta = parseTorrent(wire)
  wire[7] = '!'
  doAssert meta.rawInfoDict == raw and meta.info.pieces == hashes
  doAssert meta.info.infoHash == sha1(raw) and meta.info.pieceCount == 2048
  let magnet = parseRawInfoDict(meta.rawInfoDict, meta.info.infoHash)
  meta.info.pieces[0] = '!'
  meta.info.name[0] = '!'
  doAssert meta.rawInfoDict == raw and meta.info.files[0].path == "demo"
  doAssert magnet.pieces == hashes and magnet.name == "demo"
  for key in ["name", "pieces"]:
    let malformed = layout(4, newString(20), 4)
    malformed[key] = bInt(4)
    rejectBoth(encode(malformed), "missing '" & key & "' in info dict")
  echo "PASS: owned metadata preserves exact wire bytes and independent decoded strings"

block testFileGeometry:
  # Files "abc", "", and "def" share a piece across two file boundaries.
  var hashes = ""
  for piece in ["abcd", "ef"]:
    for b in sha1(piece): hashes.add(char(b))
  let info = parseBoth(layout(4, hashes, 3, 0, 3))
  doAssert info.files.len == 3 and info.files[1].length == 0
  doAssert info.totalLength == 6 and info.pieceCount == 2
  doAssert info.pieceSize(0) == 4 and info.pieceSize(1) == 2
  doAssert info.pieceHash(0) == sha1("abcd") and info.pieceHash(1) == sha1("ef")
  let exact = parseBoth(layout(4, hashes[0 ..< 20], 4))
  doAssert exact.pieceCount == 1 and exact.lastPieceLength == 4
  doAssert parseBoth(layout(4, "", 0)).pieceCount == 0
  doAssert parseBoth(layout(4, "", 0, 0)).pieceCount == 0
  when sizeof(int) == 8:
    let half = high(int64) div 2
    let huge = parseBoth(layout(half + 1, hashes, half, half + 1))
    doAssert huge.totalLength == high(int64) and huge.lastPieceLength == half
  echo "PASS: both parsers handle empty files and exact or short final pieces"

block testInvalidGeometry:
  let oneHash = newString(20)
  let twoHashes = newString(40)
  rejectBoth(encode(layout(0, oneHash, 1)), "piece length must be positive")
  rejectBoth(encode(layout(-1, "", 0)), "piece length must be positive")
  rejectBoth(encode(layout(4, "", -1)), "negative file length")
  rejectBoth(encode(layout(4, oneHash, 5, -1)), "negative file length")
  rejectBoth(encode(layout(4, "", high(int64), 1)), "total file length")
  rejectBoth(encode(layout(4, oneHash, 5)), "expected 2 and found 1")
  rejectBoth(encode(layout(4, twoHashes, 1, 3)), "expected 1 and found 2")
  rejectBoth(encode(layout(4, oneHash, 0)), "expected 0 and found 1")
  rejectBoth(encode(layout(1, "", high(int64))), "expected " & $high(int64))
  let oversized = encode(layout(4, oneHash, 4)).replace("6:lengthi4e",
    "6:lengthi9223372036854775808e")
  rejectBoth(oversized, "invalid bencoded number")
  echo "PASS: both parsers reject invalid lengths, overflow and incorrect hash counts"

block testDestinationComponents:
  for bad in ["", ".", "..", "../sibling", "/absolute", "nested/file", "a\\b", "a\0b"]:
    let node = layout(4, newString(20), 2, 2)
    node["name"] = bStr(bad)
    rejectBoth(encode(node), "invalid file path component")
    node["name"] = bStr("demo")
    node["files"].listVal[0]["path"] = bList(bStr(bad))
    rejectBoth(encode(node), "invalid file path component")
  echo "PASS: torrent and magnet names and files remain single path components"

block testPayloadCollisions:
  for paths in [["a/b", "other", "a/b"], ["a", "a-1", "a/b"],
                ["a/b", "other", "a"], ["a/b/c", "a/d", "a/b"]]:
    let node = layout(4, newString(20), 1, 0, 3)
    for i, path in paths:
      let parts = bList()
      for component in path.split('/'): parts.listVal.add(bStr(component))
      node["files"].listVal[i]["path"] = parts
    rejectBoth(encode(node), "payload")
  echo "PASS: duplicate payloads and non-adjacent file/folder collisions fail in either order"

block testV1Alignment:
  var hashes = ""
  for piece in ["abc\0", "def\0", "g"]:
    for b in sha1(piece): hashes.add(char(b))
  let node = layout(4, hashes, 2, 1, 1, 3, 0, 1, 1)
  let files = node["files"]
  files.listVal[1]["path"] = bList(bStr(".pad"))
  for i in [2, 5]:
    files.listVal[i]["path"] = bList(bStr(".pad"), bStr("1"))
    files.listVal[i]["attr"] = bStr("ph")
  let info = parseBoth(node)
  doAssert info.files.len == 5 and info.totalLength == 7
  doAssert info.files[1].path == ".pad" and info.files[1].padLength == 1
  doAssert info.fileOffset(1) == 2 and info.fileOffset(2) == 4 and info.fileOffset(4) == 8
  doAssert info.pieceCheck(0).checkPiece("abc") and info.pieceCheck(1).checkPiece("def")
  doAssert info.lastPieceLength == 1 and info.pieceSpanSize(2) == 1
  doAssert info.pieceCheck(2).checkPiece("g")
  node["pieces"] = bStr(newString(40))
  rejectBoth(encode(node), "expected 3")
  for size in [0, 2, 4, 5]:
    files.listVal[2]["length"] = bInt(size)
    rejectBoth(encode(node), "alignment padding")
  files.listVal[0]["attr"] = bStr("p")
  rejectBoth(encode(node), "alignment padding")
  let huge = layout(256 * 1024 * 1024, newString(20), 1, 256 * 1024 * 1024 - 1)
  huge["files"].listVal[1]["attr"] = bStr("p")
  rejectBoth(encode(huge), "alignment padding")
  echo "PASS: v1 shared pieces, repeated synthetic pads, real .pad file and unpadded final piece"

echo "ALL METAINFO TESTS PASSED"
