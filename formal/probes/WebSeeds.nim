## Run the client planner, HTTP writer/reader and range copier against an
## in-memory origin. Neither the client session nor any dial is started.
include cps/bittorrent/client
import std/[importutils, uri]
import cps/io/buffered
privateAccess(WebSeedConn)

const Origin = "seed.invalid"
const Name = "set +%"

type Fixture = ref object
  script, wholeResponse: bool
  path, logical, requested, identity: string
  parameters, objects: Table[string, string]
  width: int

proc queryFields(query: string): Table[string, string] =
  for key, value in decodeQuery(query):
    if key.len > 0: result[key] = value

proc pathEntry(path: string, length: int, padding = false): BencodeValue =
  result = bDict()
  result["path"] = bList()
  for part in path.split('/'): result["path"].listVal.add(bStr(part))
  result["length"] = bInt(length)
  if padding: result["attr"] = bStr("p")

proc prepare(f: Fixture, protocol, target, files: string, width, unit: int): TorrentMetainfo =
  f.width = width * unit
  f.script = protocol == "17"
  f.wholeResponse = protocol == "19full"
  let url = "http://" & Origin & target
  let address = parseUri(url)
  f.path = address.path
  f.parameters = queryFields(address.query)
  let root = bDict()
  let info = bDict()
  root["info"] = info
  info["name"] = bStr(Name)
  info["piece length"] = bInt(f.width)
  if f.script: root["httpseeds"] = bList(bStr(url))
  else: root["url-list"] = bList(bStr(url))
  let directory = '+' in files
  if directory: info["files"] = bList()
  let entries = files.strip(chars = {'+'}).split('+')
  for i, token in entries:
    var contents = ""
    var padding = 0
    for ch in token:
      if ch == '_': padding += unit
      elif ch != '~': contents.add(repeat(ch, unit))
    f.logical.add(contents)
    f.logical.add(newString(padding))
    if directory:
      let path = "sub/f" & $i & " +%.bin"
      info["files"].listVal.add(pathEntry(path, contents.len))
      if padding > 0:
        info["files"].listVal.add(pathEntry(".pad/" & $padding, padding, true))
      f.objects[f.path & Name & "/" & path] = contents
    else:
      info["length"] = bInt(contents.len)
      f.objects[if f.path.endsWith("/"): f.path & Name else: f.path] = contents
  # The planner needs only layout information and an opaque wire identity.
  info["pieces"] = bStr(newString(20 * ((f.logical.len + f.width - 1) div f.width)))
  result = parseTorrent(encode(root))
  for b in result.info.infoHash: f.identity.add(char(b))

proc requestedBytes(contents, interval: string): string =
  let ends = interval.split('-', 1)
  let first = parseInt(ends[0])
  let last = parseInt(ends[1])
  if first < 0 or first > last or last >= contents.len:
    raise newException(ValueError, "unsatisfiable range")
  contents[first .. last]

proc answer(f: Fixture, request: string): string =
  # Model the origin solely from the HTTP request line and headers. A script
  # exposes a logical piece space and a mirror only its physical files.
  let lines = request.split("\r\n")
  let target = lines[0].split(' ')[1].split('?', 1)
  let path = decodeUrl(target[0], decodePlus = false)
  let fields = queryFields(if target.len == 2: target[1] else: "")
  var interval, contentRange, body: string
  for line in lines:
    if line.startsWith("Range: bytes="): interval = line["Range: bytes=".len .. ^1]
  let refused = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
  for key, value in f.parameters:
    if key notin fields or fields[key] != value: return refused
  var status = "200 OK"
  try:
    if f.script:
      if path != f.path or interval.len > 0 or fields.getOrDefault("info_hash") != f.identity:
        return refused
      let i = parseInt(fields.getOrDefault("piece"))
      if i < 0 or i * f.width >= f.logical.len: return refused
      let data = f.logical[i * f.width ..< min((i + 1) * f.width, f.logical.len)]
      if "ranges" in fields:
        for span in fields["ranges"].split(','): body.add(requestedBytes(data, span))
      else:
        body = data
      f.requested.add(body)
    else:
      if path notin f.objects or interval.len == 0: return refused
      let data = f.objects[path]
      let part = requestedBytes(data, interval)
      f.requested.add(part)
      if f.wholeResponse:
        body = data
      else:
        status = "206 Partial Content"
        contentRange = "Content-Range: bytes " & interval & "/" & $data.len & "\r\n"
        body = part
  except ValueError:
    return refused
  "HTTP/1.1 " & status & "\r\n" & contentRange & "Content-Length: " &
    $body.len & "\r\n\r\n" & body

proc fetch(f: Fixture, r: WebSeedRange): string =
  let stream = newBufferStream()
  let supply = stream.writeProc
  stream.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    supply(s, f.answer(data))
  let conn = WebSeedConn(stream: stream, reader: newBufferedReader(stream), hostHeader: Origin)
  defer: conn.close()
  runCps(conn.fetchRange(r.url, r.rangeStart, r.rangeEnd, r.kind))

proc compact(bytes: string, unit: int): string =
  for i, ch in bytes:
    if i mod unit == 0: result.add(if ch == '\0': '_' else: ch)
    elif ch != bytes[i-1]: return "mixed-block"
  if bytes.len mod unit != 0: return "short-block"

proc replay(line: string): string =
  let input = line.splitWhitespace()
  let fixture = Fixture()
  let pi = parseInt(input[4])
  let mask = input[5]
  let unit = if mask == "bytes": 1 else: BlockSize
  let meta = fixture.prepare(input[0], input[1], input[3], parseInt(input[2]), unit)
  let tc = newTorrentClient(meta, ClientConfig(enableWebSeed: true, bandwidthPercent: 100,
    downloadBandwidth: parseInt(input[6]) * 20 * BlockSize))
  defer:
    tc.stop()
    tc.releaseTransfers()
  let pm = tc.pieceMgr
  if unit == BlockSize:
    for i, flag in mask:
      if flag == '0': discard pm.receiveBlock(pi, i * unit, repeat('.', unit))
  var offsets: seq[int]
  var n, cursor: int
  var pending = tc.webRanges(tc.webSeeds[0], pi, offsets, n)
  var data = repeat('.', meta.info.pieceSize(pi))
  try:
    while cursor < pending.len:
      let request = tc.nextWebRange(pending, cursor, pi)
      let body = fixture.fetch(request)
      request.copyRange(data, body)
  except WebSeedError as err:
    return err.msg
  var asked = compact(fixture.requested, unit)
  asked.sort()
  "asked=" & asked & ",piece=" & compact(data, unit)

discard getEventLoop()
for trace in stdin.lines: echo replay(trace)
