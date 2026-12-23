## BEP 14: Local Service Discovery (LSD).
##
## Discovers peers on the local network using multicast UDP.
## Announces and listens for peers sharing the same torrent
## on the LAN without needing a tracker.

import std/strutils
import utils

const
  LsdMulticastAddr* = "239.192.152.143"
  LsdPort* = 6771
  LsdAnnounceInterval* = 300  ## Announce every 5 minutes (seconds)
  LsdMaxAnnounceRate* = 1     ## Max 1 announce per minute per dispatcher
  LsdBatchHashes* = 24        ## Leaves room for the envelope under 1400 bytes

type
  LsdAnnounce* = object
    infoHash*: array[20, byte]
    port*: uint16
    cookie*: string  ## Optional session cookie

proc hexToInfoHash(hex: string): array[20, byte] {.inline.} =
  ## Decode a 40-char hex string directly into a 20-byte info hash.
  for i in 0 ..< 20:
    result[i] = byte(hexDigitToInt(hex[i * 2]) shl 4 or
                     hexDigitToInt(hex[i * 2 + 1]))

proc encodeLsdBatch*(hashes: openArray[array[20, byte]], port: uint16,
                     cookie = "", groupPort = LsdPort): string =
  ## Announce a bounded batch sharing a listening port and session cookie.
  if hashes.len notin 1 .. LsdBatchHashes or groupPort notin 1 .. 65535 or
      cookie.len > 64 or cookie.find({'\r', '\n'}) >= 0:
    raise newException(ValueError, "Invalid local discovery announcement")
  result = newStringOfCap(88 + cookie.len + 52 * hashes.len)
  result.add("BT-SEARCH * HTTP/1.1\r\nHost: ")
  result.add(LsdMulticastAddr)
  result.add(":")
  result.add($groupPort)
  result.add("\r\nPort: ")
  result.add($port)
  for hash in hashes:
    result.add("\r\nInfohash: ")
    result.add(bytesToHex(hash))
  if cookie.len > 0:
    result.add("\r\ncookie: ")
    result.add(cookie)
  # BEP 14 terminates the final header with CRLF and two empty lines.
  result.add("\r\n\r\n\r\n")

proc encodeLsdAnnounce*(infoHash: array[20, byte],
                        port: uint16,
                        cookie: string = "",
                        alternate = default(array[20, byte])): string =
  ## Encode a BEP 14 announcement, with both hashes for a hybrid torrent.
  if alternate != default(array[20, byte]) and alternate != infoHash:
    encodeLsdBatch([infoHash, alternate], port, cookie)
  else:
    encodeLsdBatch([infoHash], port, cookie)

proc decodeLsdAnnounce*(data: string): seq[LsdAnnounce] =
  ## Decode one or more LSD announce messages.
  ## Multiple Infohash headers produce multiple results.
  const requestLine = "BT-SEARCH * HTTP/1.1\r\n"
  if not data.startsWith(requestLine):
    return @[]

  var pos = requestLine.len

  var port: uint16 = 0
  var cookie = ""
  var hashes: seq[array[20, byte]]

  while pos < data.len:
    let lineEnd = data.find("\r\n", pos)
    if lineEnd < 0 or lineEnd == pos:
      break  # malformed or empty line = end of headers
    let colonIdx = data.find(':', pos)
    if colonIdx > pos and colonIdx < lineEnd:
      let key = data[pos ..< colonIdx]
      let value = data[colonIdx + 1 ..< lineEnd].strip()
      if cmpIgnoreCase(key, "Port") == 0:
        if value.len notin 1 .. 5 or not value.allCharsInSet(Digits): return @[]
        let parsed = parseInt(value)
        if parsed > 65535: return @[]
        port = uint16(parsed)
      elif cmpIgnoreCase(key, "Infohash") == 0:
        if value.len == 40 and value.allCharsInSet(HexDigits):
          let hash = hexToInfoHash(value)
          if hash notin hashes: hashes.add(hash)
      elif cmpIgnoreCase(key, "cookie") == 0:
        cookie = value
    pos = lineEnd + 2

  result = newSeqOfCap[LsdAnnounce](hashes.len)
  for hash in hashes:
    result.add(LsdAnnounce(infoHash: hash, port: port, cookie: cookie))
