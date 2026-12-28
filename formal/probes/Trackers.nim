## Drive the real tracker session without opening listeners or contacting hosts.
## Only address discovery and the announce transport are replaced by local hooks.
import cps/runtime
import cps/bittorrent/tracker
import std/strutils

type Exchange = object
  url: string
  request: AnnounceParams
  reply: CpsFuture[TrackerResponse]

var attempts: seq[Exchange]
var draining: bool

proc getLocalIpv6(): string = ""
proc announce(url: string, params: AnnounceParams): CpsFuture[TrackerResponse] =
  result = newCpsFuture[TrackerResponse]()
  attempts.add(Exchange(url: url, request: params, reply: result))
  if draining or params.event == teStopped: result.complete(TrackerResponse())

include cps/bittorrent/client

proc endpoint(name: char): string = "http://" & name & ".invalid/announce"

proc fixture(legacy = "a", tiers = "-", private = false): TorrentClient =
  let root = bDict()
  if legacy != "-": root["announce"] = bStr(endpoint(legacy[0]))
  if tiers != "-":
    root["announce-list"] = bList()
    for name in tiers:
      root["announce-list"].listVal.add(bList(bStr(endpoint(name))))
  let info = bDict()
  info["length"] = bInt(4)
  info["name"] = bStr("demo")
  info["piece length"] = bInt(4)
  info["pieces"] = bStr(repeat('x', 20))
  if private: info["private"] = bInt(1)
  root["info"] = info
  newTorrentClient(parseTorrent(encode(root)), ClientConfig(listenPort: 6881))

proc checked(task: CpsVoidFuture) =
  runCps(task)
  task.read()

proc runSessionTrace(words: seq[string]): string =
  let private = words[0] == "private"
  let client = if private: fixture(words[1], words[2], true) else: fixture()
  if words[0] == "seed":
    client.pieceMgr.restoreVerifiedPiece(0)
    client.state = csSeeding
  else:
    client.state = csDownloading
  let workers = client.trackerLoop()
  var replies = 0
  for i in (if private: 3 else: 1) ..< words.len:
    case words[i]
    of "force":
      discard client.forceReannounce()
    of "finish":
      checked(lock(client.mtx))
      try:
        client.pieceMgr.restoreVerifiedPiece(0)
        checked(client.onPieceVerified(0, ""))
      finally:
        unlock(client.mtx)
    of "stop":
      client.stop()
      checked(workers)
      checked(client.finishAnnouncements(true))
    else:
      let data = bDict()
      if words[i] in ["refuse", "defer"]:
        data["failure reason"] = bStr("refused")
        if words[i] == "defer": data["min interval"] = bInt(3600)
      else:
        inc replies
        data["interval"] = bInt(120)
        data["min interval"] = bInt(parseInt(words[i]))
        data["peers"] = bStr("")
        data["tracker id"] = bStr($replies)
      if attempts.len == 0 or attempts[^1].reply.finished:
        result = "no-pending-request"
        break
      let pending = attempts[^1].reply
      pending.complete(parseTrackerResponse(encode(data)))

  if result.len == 0:
    if private:
      for call in attempts:
        if call.request.event == teStarted: result.add(call.url["http://".len])
      if result.len == 0: result = "-"
    else:
      var messages: seq[string]
      for call in attempts:
        let req = call.request
        let kind = if req.event == teNone: "update" else: $req.event
        let label = if req.trackerId.len > 0: req.trackerId else: "-"
        messages.add(kind & "/" & $req.left & "/" & label)
      result = messages.join(" ")
      let tr = client.trackerRuntime.getOrDefault(endpoint('a'))
      if not workers.finished and tr.nextAnnounce > 0:
        result.add(" @" & $int(tr.nextAnnounce - tr.lastAnnounce))

  # A prefix may end in flight. Join its workers after taking the observation.
  if not workers.finished:
    draining = true
    client.stop()
    for call in attempts:
      if not call.reply.finished: call.reply.complete(TrackerResponse())
    checked(workers)
    checked(client.finishAnnouncements(true))
  client.releaseTransfers()
  attempts.setLen(0)
  draining = false

proc counts(raw: string): BencodeValue =
  result = bDict()
  if raw == "refuse":
    result["failure reason"] = bStr("refused")
  else:
    let fields = raw.split('/')
    if fields[0] != "-": result["complete"] = bInt(parseInt(fields[0]))
    if fields[1] != "-": result["incomplete"] = bInt(parseInt(fields[1]))

proc announceData(raw: string): TrackerResponse =
  let data = counts(raw)
  if raw != "refuse":
    data["interval"] = bInt(120)
    data["peers"] = bStr("")
  parseTrackerResponse(encode(data))

proc runOverlap(words: seq[string]): string =
  let client = fixture()
  let url = endpoint('a')
  let scrape = bDict()
  scrape["files"] = bDict()
  let entry = counts(words[3])
  entry["downloaded"] = bInt(7)
  scrape["files"][nodeIdToStr(client.metainfo.info.infoHash)] = entry
  let data = parseScrapeResponse(encode(scrape), client.metainfo.info.infoHash)
  client.noteAnnounce(url, teStarted, announceData(words[1]), 10, 120)
  client.beginTracker(url, srPrimary, scrape = true)
  client.beginTracker(url, srPrimary, scrape = false)
  client.noteAnnounce(url, teNone, announceData(words[2]), 131, 120)
  client.noteScrape(url, data, "", 130, 132)
  let row = client.trackerRuntime[url]
  result = $row.seeders & "/" & $row.leechers
  client.stop()
  client.releaseTransfers()

for line in stdin.lines:
  let words = line.splitWhitespace()
  if words[0] == "overlap": echo runOverlap(words)
  else: echo runSessionTrace(words)
