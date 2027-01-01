## Tests for BEP 19: HTTP/FTP Seeding (GetRight-style).

import std/[strutils, importutils]
import cps/[runtime, eventloop]
import cps/io/[buffered, streams]
import cps/bittorrent/webseed
import cps/bittorrent/metainfo

block test_build_range_url_single_file:
  var info: TorrentInfo
  info.pieceLength = 262144  # 256 KiB
  info.totalLength = 1048576  # 1 MiB
  info.files = @[FileEntry(path: "test.dat", length: 1048576)]
  info.pieces = newString(info.totalLength div info.pieceLength * 20)

  let rr = buildRangeUrl(
    "http://example.com/test.dat", info, 0, 0, 16384)
  assert rr.url == "http://example.com/test.dat"
  assert rr.rangeStart == 0
  assert rr.rangeEnd == 16383
  echo "PASS: buildRangeUrl single file first piece"

block test_build_range_url_single_file_offset:
  var info: TorrentInfo
  info.pieceLength = 262144
  info.totalLength = 1048576
  info.files = @[FileEntry(path: "test.dat", length: 1048576)]
  info.pieces = newString(info.totalLength div info.pieceLength * 20)

  let rr = buildRangeUrl(
    "http://example.com/test.dat", info, 2, 1000, 5000)
  # globalStart = 2 * 262144 + 1000 = 525288
  assert rr.url == "http://example.com/test.dat"
  assert rr.rangeStart == 525288
  assert rr.rangeEnd == 525288 + 4999
  echo "PASS: buildRangeUrl single file with offset"

block test_build_range_url_single_file_directory_base:
  ## Some BEP 19 single-file torrents publish directory URLs in url-list.
  var info: TorrentInfo
  info.pieceLength = 262144
  info.totalLength = 1048576
  info.files = @[FileEntry(path: "archlinux-2026.03.01-x86_64.iso", length: 1048576)]
  info.pieces = newString(info.totalLength div info.pieceLength * 20)

  let rr = buildRangeUrl(
    "https://mirror.example/iso/2026.03.01/", info, 0, 0, 4096)
  assert rr.url == "https://mirror.example/iso/2026.03.01/archlinux-2026.03.01-x86_64.iso"
  assert rr.rangeStart == 0
  assert rr.rangeEnd == 4095
  echo "PASS: buildRangeUrl single file directory base"

block test_build_range_url_single_file_root_base:
  ## Host-only base URLs should map to /<filename> for single-file torrents.
  var info: TorrentInfo
  info.pieceLength = 262144
  info.totalLength = 1048576
  info.files = @[FileEntry(path: "test.dat", length: 1048576)]
  info.pieces = newString(info.totalLength div info.pieceLength * 20)

  let rr = buildRangeUrl("https://mirror.example", info, 0, 0, 1024)
  assert rr.url == "https://mirror.example/test.dat"
  echo "PASS: buildRangeUrl single file root base"

block test_build_range_url_multi_file_first:
  var info: TorrentInfo
  info.pieceLength = 262144
  info.files = @[
    FileEntry(path: "dir/file1.txt", length: 300000),
    FileEntry(path: "dir/file2.txt", length: 500000),
    FileEntry(path: "dir/file3.txt", length: 200000),
  ]
  info.totalLength = 1000000
  info.pieces = newString(info.totalLength div info.pieceLength * 20 + 20)

  # Request in first file
  let rr = buildRangeUrl(
    "http://example.com/dir", info, 0, 0, 1000)
  assert rr.url == "http://example.com/dir/dir/file1.txt"
  assert rr.rangeStart == 0
  assert rr.rangeEnd == 999
  echo "PASS: buildRangeUrl multi-file first file"

block test_build_range_url_multi_file_second:
  var info: TorrentInfo
  info.pieceLength = 262144
  info.files = @[
    FileEntry(path: "file1.txt", length: 300000),
    FileEntry(path: "file2.txt", length: 500000),
  ]
  info.totalLength = 800000
  info.pieces = newString(info.totalLength div info.pieceLength * 20 + 20)

  # Request starting in second file
  # globalStart = 1 * 262144 + 100000 = 362144
  # 362144 >= 300000 (file1 ends) → in file2
  let rr = buildRangeUrl(
    "http://example.com/", info, 1, 100000, 1000)
  assert rr.url == "http://example.com/file2.txt"
  assert rr.rangeStart == 362144 - 300000  # = 62144, offset within file2
  assert rr.rangeEnd == rr.rangeStart + 999
  echo "PASS: buildRangeUrl multi-file second file"

block test_build_range_url_trailing_slash:
  # Multi-file torrent to test trailing slash on base URL
  var info: TorrentInfo
  info.pieceLength = 262144
  info.files = @[
    FileEntry(path: "data.bin", length: 300000),
    FileEntry(path: "extra.bin", length: 200000),
  ]
  info.totalLength = 500000
  info.pieces = newString(info.totalLength div info.pieceLength * 20 + 20)

  # URL with trailing slash
  let url1 = buildRangeUrl("http://example.com/dir/", info, 0, 0, 100).url
  assert url1 == "http://example.com/dir/data.bin"

  # URL without trailing slash
  let url2 = buildRangeUrl("http://example.com/dir", info, 0, 0, 100).url
  assert url2 == "http://example.com/dir/data.bin"
  echo "PASS: buildRangeUrl trailing slash handling"

block test_build_range_url_out_of_bounds:
  # Multi-file torrent - range past all files should raise
  var info: TorrentInfo
  info.pieceLength = 100
  info.files = @[
    FileEntry(path: "a.dat", length: 50),
    FileEntry(path: "b.dat", length: 50),
  ]
  info.totalLength = 100
  info.pieces = newString(20)

  var caught = false
  try:
    discard buildRangeUrl("http://example.com", info, 10, 0, 100)
  except WebSeedError:
    caught = true
  assert caught, "should raise for out-of-bounds range"
  echo "PASS: buildRangeUrl out of bounds"

block test_build_piece_ranges_spans_files:
  ## Piece ranges should fully cover pieces that cross multi-file boundaries.
  var info: TorrentInfo
  info.pieceLength = 16
  info.files = @[
    FileEntry(path: "a.bin", length: 10),
    FileEntry(path: "b.bin", length: 10),
  ]
  info.totalLength = 20
  info.pieces = newString(40)  # 2 pieces

  let ranges = buildPieceRanges("http://example.com/root", info, 0, 16, maxChunk = 8)
  assert ranges.len == 3
  assert ranges[0].url == "http://example.com/root/a.bin"
  assert ranges[0].rangeStart == 0
  assert ranges[0].rangeEnd == 7
  assert ranges[0].pieceOffset == 0

  # Boundary split in file1 (only 2 bytes remain there).
  assert ranges[1].url == "http://example.com/root/a.bin"
  assert ranges[1].rangeStart == 8
  assert ranges[1].rangeEnd == 9
  assert ranges[1].pieceOffset == 8

  # Remaining bytes from file2.
  assert ranges[2].url == "http://example.com/root/b.bin"
  assert ranges[2].rangeStart == 0
  assert ranges[2].rangeEnd == 5
  assert ranges[2].pieceOffset == 10

  var covered = 0
  for rr in ranges:
    covered += int(rr.rangeEnd - rr.rangeStart + 1)
  assert covered == 16
  echo "PASS: buildPieceRanges spans files"

block test_build_piece_ranges_single_file_chunks:
  var info: TorrentInfo
  info.pieceLength = 32
  info.files = @[FileEntry(path: "one.bin", length: 64)]
  info.totalLength = 64
  info.pieces = newString(40)

  let ranges = buildPieceRanges("http://example.com/one.bin", info, 1, 32, maxChunk = 10)
  assert ranges.len == 4
  assert ranges[0].rangeStart == 32 and ranges[0].rangeEnd == 41 and ranges[0].pieceOffset == 0
  assert ranges[1].rangeStart == 42 and ranges[1].rangeEnd == 51 and ranges[1].pieceOffset == 10
  assert ranges[2].rangeStart == 52 and ranges[2].rangeEnd == 61 and ranges[2].pieceOffset == 20
  assert ranges[3].rangeStart == 62 and ranges[3].rangeEnd == 63 and ranges[3].pieceOffset == 30
  echo "PASS: buildPieceRanges single-file chunks"

block test_multi_file_url_encoding:
  ## Multi-file paths with special chars should be URL-encoded
  var info: TorrentInfo
  info.pieceLength = 262144
  info.files = @[
    FileEntry(path: "my album/track 01.mp3", length: 500000),
    FileEntry(path: "my album/track 02.mp3", length: 500000),
  ]
  info.totalLength = 1000000
  info.pieces = newString(info.totalLength div info.pieceLength * 20 + 20)

  let url = buildRangeUrl("http://example.com/music", info, 0, 0, 1000).url
  # Path should be URL-encoded (spaces → %20), NOT contain raw spaces
  assert "track 01" notin url, "multi-file URL should not contain raw spaces, got: " & url
  assert "track%2001" in url or "track+01" in url,
    "multi-file URL should be percent-encoded, got: " & url
  echo "PASS: multi-file URL encoding"

block test_new_web_seed:
  let ws = newWebSeed("http://example.com/file.torrent")
  assert ws.url == "http://example.com/file.torrent"
  assert ws.state == wssIdle
  assert ws.failCount == 0
  echo "PASS: newWebSeed"

block test_web_seed_retry:
  let ws = newWebSeed("http://example.com/file")
  doAssert ws.retryDelayMs() == 0
  for i in 1 .. 12:
    ws.recordFailure("temporarily unavailable")
    let remaining = ws.retryDelayMs()
    let expected = min(60_000, 500 shl (i - 1))
    doAssert remaining > expected div 2 and remaining <= expected
    doAssert ws.state == wssFailed and ws.failCount == i and ws.lastError.len > 0
  ws.recordSuccess()
  doAssert ws.retryDelayMs() == 0 and ws.state == wssIdle
  doAssert ws.failCount == 0 and ws.lastError.len == 0
  echo "PASS: web seed backoff caps at one minute and resets on success"

block test_parse_web_seeds:
  var meta: TorrentMetainfo
  meta.urlList = @["http://seed1.com/file", "http://seed2.com/file"]
  let urls = parseWebSeeds(meta)
  assert urls.len == 2
  assert urls[0] == "http://seed1.com/file"
  assert urls[1] == "http://seed2.com/file"
  echo "PASS: parseWebSeeds"

block scriptQueryDelimiters:
  let info = TorrentInfo(name: "demo", pieceLength: 4, totalLength: 8,
    files: @[FileEntry(path: "demo", length: 8)], pieces: newString(40))
  const script = "http://fixture.test/seed"
  # A literal question mark can terminate a value, including before a fragment.
  for (suffix, prefix) in [("", "?"), ("?", "?"), ("?tag=x", "?tag=x&"),
      ("?tag=x&", "?tag=x&"), ("?tag=x%3F", "?tag=x%3F&"),
      ("?tag=x?", "?tag=x?&"), ("?tag=x?#section", "?tag=x?&")]:
    let seed = newWebSeed(script & suffix, wskHttpSeed)
    var pending = @[seed.buildRangeUrl(info, 1, 0, 1), seed.buildRangeUrl(info, 1, 2, 1)]
    var index = 0
    let request = nextHttpSeedRange(info, 1, pending, index, 4)
    doAssert index == 2
    doAssert request.url == script & prefix & "info_hash=" & info.infoHashUrlEncoded &
      "&piece=1&ranges=0-0,2-2"
  echo "PASS: HTTP seed queries retain literal question marks before disjoint ranges"

block responseFraming:
  privateAccess(WebSeedConn)
  discard getEventLoop()
  const url = "http://fixture.test/a"
  const response = "HTTP/1.1 206 OK\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\n\r\ndata"
  for tail in ["", "unexpected"]:
    let stream = newBufferStream()
    stream.AsyncStream.write(response & tail).read()
    stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
      completedVoidFuture()
    let conn = WebSeedConn(stream: stream, reader: newBufferedReader(stream),
                           hostHeader: "fixture.test")
    doAssert runCps(conn.fetchRange(url, 0, 3)) == "data"
    if tail.len > 0:
      doAssert conn.closed and not conn.canReuse()
    else:
      doAssert conn.canReuse()
      let reading = conn.fetchRange(url, 0, 3)
      doAssert not conn.canReuse()
      let overlapping = conn.fetchRange(url, 0, 3)
      doAssert overlapping.finished and overlapping.hasError
      doAssert not reading.finished
      conn.close()
      doAssert reading.finished and reading.hasError
      doAssert not conn.canReuse()
  echo "PASS: web seeds reject overlapping requests and discard trailing bytes"

block chunkedOwnership:
  privateAccess(WebSeedConn)
  const url = "http://fixture.test/script"
  const header = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
  let stream = newBufferStream()
  let feed = stream.writeProc
  stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    completedVoidFuture()
  let conn = WebSeedConn(stream: stream, reader: newBufferedReader(stream),
                         hostHeader: "fixture.test")
  let first = conn.fetchRange(url, 0, 5, wskHttpSeed)
  feed(stream, header & "3\r\na\0b\r\n3\r\n").read()
  doAssert not first.finished
  feed(stream, "c\xffd\r\n0\r\n\r\n").read()
  doAssert runCps(first) == "a\0bc\xffd"
  doAssert conn.canReuse()
  feed(stream, header & "4\r\nnext\r\n0\r\n\r\n").read()
  doAssert runCps(conn.fetchRange(url, 0, 3, wskHttpSeed)) == "next"
  conn.close()
  doAssert first.read() == "a\0bc\xffd"
  echo "PASS: chunked web seed responses survive a subsequent request and close"

block boundedRanges:
  privateAccess(WebSeedConn)
  let stream = newBufferStream()
  stream.AsyncStream.write("HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nab\x00\xff1234").read()
  stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    doAssert "Range: bytes=2-5\r\n" in data
    completedVoidFuture()
  let conn = WebSeedConn(stream: stream, reader: newBufferedReader(stream),
                         hostHeader: "fixture.test")
  const url = "http://fixture.test/a"
  for (first, last) in [(-1'i64, 1'i64), (5'i64, 3'i64), (0'i64, high(int64))]:
    let res = conn.fetchRange(url, first, last)
    doAssert res.finished and res.hasError and not conn.closed
  doAssert runCps(conn.fetchRange(url, 2, 5)) == "\x00\xff12"
  conn.close()
  echo "PASS: web seeds reject invalid ranges before sending and return exact binary slices"

echo "All webseed tests passed!"
