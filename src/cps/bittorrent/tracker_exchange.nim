## BEP 28 tracker exchange. The legacy libtorrent lt_trackers plugin uses
## the name lt_tex on the wire. Peers must never receive URL credentials.

import std/[algorithm, sets, strutils, uri]
import ./[bencode, sha1, utils]

const
  TexInterval* = 120.0      ## Minimum time between updates to the same peer.
  TexLimit* = 32            ## Bound each torrent's exchanged URL set.
  MaxTexBytes* = 16384      ## Maximum encoded message size in bytes.
  MaxTrackerUrls* = 128     ## Limit for an explicit list of tracker overrides.

proc publicTrackerAddress*(ip: string): bool =
  ## Check the selected numeric endpoint before opening any socket to an
  ## untrusted tracker, including after resolving DNS and on later retries.
  if ':' in ip:
    try:
      let a = parseIpv6Words(ip)
      return (a[0] and 0xe000'u16) == 0x2000 and a[0] != 0x2002 and
        not (a[0] == 0x2001 and (a[1] < 0x0200 or a[1] == 0x0db8)) and
        (a[0] and 0xfff0'u16) != 0x3ff0
    except ValueError:
      return false
  let a = parseIpv4(ip)
  let x = a[0]
  let y = a[1].int
  x notin [0'u8, 10, 127] and x < 224 and
    not (x == 100 and y in 64..127) and not (x == 169 and y == 254) and
    not (x == 172 and y in 16..31) and not (x == 192 and
      (y == 168 or (y == 0 and a[2] in [0'u8, 2]) or (y == 88 and a[2] == 99))) and
    not (x == 198 and (y in 18..19 or (y == 51 and a[2] == 100))) and
    not (x == 203 and y == 0 and a[2] == 113)

proc normalizedTrackerUrl*(url: string): string =
  ## Lowercase scheme and authority and normalize percent escapes per BEP 28.
  ## Use this only for equality and digest calculation. Requests keep the
  ## exact user-supplied path, query and case.
  let scheme = url.find("://")
  if scheme <= 0: return
  let start = url.find({'/', '?', '#'}, scheme + 3)
  if start < 0: return url.toLowerAscii
  result = url[0 ..< start].toLowerAscii
  var i = start
  while i < url.len:
    if url[i] == '%':
      if i + 2 >= url.len or url[i+1] notin HexDigits or url[i+2] notin HexDigits:
        return ""
      let c = char(parseHexInt(url[i+1 .. i+2]))
      if c in Letters + Digits + {'-', '_', '.', '!', '~', '*', '\'', '(', ')'}:
        result.add(c)
      else:
        result.add('%')
        result.add(url[i+1].toLowerAscii)
        result.add(url[i+2].toLowerAscii)
      i += 3
    else:
      result.add(url[i])
      inc i

proc isWebSocketTracker*(url: string): bool {.inline.} =
  ## WebTorrent trackers negotiate WebRTC rather than returning IP lists.
  url.startsWith("wss://") or url.startsWith("ws://")

proc validTrackerUrl*(url: string, exchange = false): bool =
  ## Local tracker edits may use LAN addresses and private paths. TEX uses
  ## only conventional public announce URLs without passkeys or arguments.
  if url.len notin 8..2048 or url.find({'\0'..' ', '\127', '\\', '#'}) >= 0: return
  let split = url.find("://")
  if split < 0 or url[0 ..< split] notin ["http", "https", "udp", "ws", "wss"]: return
  if exchange and url.isWebSocketTracker: return
  let start = split + 3
  let tail = url.find({'/', '?'}, start)
  let authority = if tail < 0: url[start .. ^1] else: url[start ..< tail]
  if authority.len == 0 or authority[^1] == ':' or '@' in authority or '%' in authority:
    return
  try:
    let parts = parseUri(url)
    if parts.port.len > 0:
      if parts.port.len > 5 or not parts.port.allCharsInSet(Digits) or
          parseInt(parts.port) notin 1..65535: return
    elif parts.scheme == "udp": return
    let host = parts.hostname.toLowerAscii
    if host.len notin 1..253: return
    let hostText = if ':' in host: "[" & host & "]" else: host
    if authority.toLowerAscii != hostText & (if parts.port.len > 0: ":" & parts.port else: ""):
      return
    if ':' in host:
      discard parseIpv6Words(host)
      if exchange and not publicTrackerAddress(host): return
    elif host.allCharsInSet(Digits + {'.'}):
      if ipv4ToString(parseIpv4(host)) != host: return
      if exchange and not publicTrackerAddress(host): return
    else:
      for label in host.split('.'):
        if label.len notin 1..63 or label[0] == '-' or label[^1] == '-' or
            not label.allCharsInSet(Letters + Digits + {'-'}): return
      if exchange and ('.' notin host or host.endsWith(".local") or host.endsWith(".localhost") or
                       host.endsWith(".internal") or host.endsWith(".lan") or host.endsWith(".home.arpa")):
        return
    if exchange and (url.len > 480 or '?' in url or
        parts.path notin ["", "/", "/announce", "/announce.php"]): return
    result = normalizedTrackerUrl(url).len > 0
  except ValueError:
    discard

proc trackerListHash*(urls: openArray[string]): string =
  ## Raw 20-byte BEP 28 digest covering only verified, exchangeable URLs.
  var entries: seq[string]
  for url in urls: entries.add(normalizedTrackerUrl(url))
  entries.sort()
  let digest = sha1(entries.join(""))
  result = newString(20)
  for i, b in digest: result[i] = char(b)

proc encodeTrackerExchange*(urls: openArray[string]): string =
  ## Encode an added-only update. Empty updates need no wire message.
  let added = bList()
  var sent: HashSet[string]
  for url in urls:
    if sent.len >= TexLimit: break
    if validTrackerUrl(url, exchange = true) and not sent.containsOrIncl(normalizedTrackerUrl(url)):
      added.listVal.add(bStr(url))
  if added.listVal.len == 0: return
  let message = bDict()
  message["added"] = added
  encode(message)

type TrackerExchangeReport* = object
  ## Counts only. Never preserve rejected inputs, even for diagnostics.
  valid*: bool
  received*, duplicate*, invalid*, sensitive*, nonPublic*: int

proc decodeTrackerExchange*(payload: string, report: var TrackerExchangeReport,
                            countOnly = false): seq[string] =
  ## Validate the whole bounded envelope first. A policy or pacing drop
  ## only needs its URL count, without parsing or normalizing each URL.
  report = TrackerExchangeReport()
  if payload.len == 0 or payload.len > MaxTexBytes: return
  try:
    let added = decode(payload).getOrDefault("added")
    if added == nil or added.kind != bkList or added.listVal.len > TexLimit: return
    for entry in added.listVal:
      if entry.kind != bkStr: return
    report.valid = true
    report.received = added.listVal.len
    if countOnly: return
    var seen: HashSet[string]
    for entry in added.listVal:
      let url {.cursor.} = entry.strVal
      if validTrackerUrl(url, exchange = true):
        if seen.containsOrIncl(normalizedTrackerUrl(url)): inc report.duplicate
        else: result.add(url)
      elif '@' in url or '?' in url or '#' in url:
        inc report.sensitive
      elif url.len > 480 or not validTrackerUrl(url):
        inc report.invalid
      elif parseUri(url).path notin ["", "/", "/announce", "/announce.php"]:
        inc report.sensitive
      else:
        inc report.nonPublic
  except BencodeError, ValueError:
    report = TrackerExchangeReport()
    return @[]

proc decodeTrackerExchange*(payload: string): seq[string] =
  ## Drop oversized or malformed frames and filter untrusted suggestions.
  var report: TrackerExchangeReport
  decodeTrackerExchange(payload, report)
