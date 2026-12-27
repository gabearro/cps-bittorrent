## WebTorrent's WebSocket tracker protocol. Identifiers are JSON strings
## of 20 Latin-1 codepoints, not hex or an arbitrary UTF-8 byte sequence.
## This module is independent of the WebRTC carrier and performs no I/O.

import std/[json, sysrand]
from std/unicode import validateUtf8, runes
import ./tracker

const
  MaxWebOffers* = 5
  MaxWebSdpBytes* = 64 * 1024
  MaxWebSignalBytes* = 128 * 1024

type
  WebTorrentId* = array[20, byte]
  WebTorrentOffer* = object
    id*: WebTorrentId
    sdp*: string
  WebTorrentSignalKind* = enum
    wtIgnore, wtAnnounce, wtOffer, wtAnswer, wtFailure
  WebTorrentSignal* = object
    kind*: WebTorrentSignalKind
    response*: TrackerResponse
    peerId*, offerId*: WebTorrentId
    sdp*: string

proc newWebTorrentOfferId*(): WebTorrentId =
  ## Use a fresh, unpredictable correlation ID for each pending offer.
  if not urandom(result): raise newException(IOError, "Cannot generate WebTorrent offer ID")

proc binaryString*(id: WebTorrentId): string =
  ## Encode WebTorrent tracker binary strings as valid UTF-8 for JSON.
  result = newStringOfCap(40)
  for c in id:
    if c < 128: result.add(char(c))
    else:
      result.add(char(0xc0 or (c shr 6)))
      result.add(char(0x80 or (c and 0x3f)))

proc readId(value: JsonNode, id: var WebTorrentId): bool =
  let text = value.getStr()
  if text.len notin 20..40 or text.validateUtf8 != -1: return false
  var i = 0
  for c in text.runes:
    if int(c) notin 0..255 or i >= id.len: return false
    id[i] = byte(c)
    inc i
  i == id.len

proc announceFields(params: AnnounceParams): JsonNode =
  result = %*{"action": "announce", "info_hash": binaryString(params.infoHash),
              "peer_id": binaryString(params.peerId), "uploaded": max(0'i64, params.uploaded),
              "downloaded": max(0'i64, params.downloaded), "left": max(0'i64, params.left)}
  if params.trackerId.len in 1..512: result["trackerid"] = %params.trackerId

proc checkSdp(sdp: string) =
  if sdp.len notin 1..MaxWebSdpBytes or '\0' in sdp or sdp.validateUtf8 != -1:
    raise newException(ValueError, "Invalid WebTorrent description")

proc webTorrentAnnounce*(params: AnnounceParams, offers: openArray[WebTorrentOffer]): string =
  ## Encode an announce. Completion and stop are events without new offers.
  if offers.len > MaxWebOffers: raise newException(ValueError, "Too many WebTorrent offers")
  var msg = announceFields(params)
  if params.event != teNone: msg["event"] = %($params.event)
  if params.event notin {teStopped, teCompleted}:
    let batch = newJArray()
    for offer in offers:
      checkSdp(offer.sdp)
      batch.add(%*{"offer_id": binaryString(offer.id),
                   "offer": {"type": "offer", "sdp": offer.sdp}})
    msg["numwant"] = %batch.len
    msg["offers"] = batch
  result = $msg

proc webTorrentAnswer*(params: AnnounceParams, peerId, offerId: WebTorrentId,
                       sdp: string): string =
  ## Route the answer through the same tracker, swarm and offer ID.
  checkSdp(sdp)
  var msg = announceFields(params)
  msg["to_peer_id"] = %binaryString(peerId)
  msg["offer_id"] = %binaryString(offerId)
  msg["answer"] = %*{"type": "answer", "sdp": sdp}
  $msg

proc boundedJson(text: string): bool =
  # The schema is shallow. Reject pathological nesting before the general
  # JSON parser allocates recursive nodes for data we don't need.
  if text.len notin 2..MaxWebSignalBytes or text.validateUtf8 != -1: return false
  var quoted, escaped: bool
  var depth, fields: int
  for c in text:
    if escaped: escaped = false
    elif quoted and c == '\\': escaped = true
    elif c == '"': quoted = not quoted
    elif not quoted:
      if c in {'{', '['}:
        inc depth
        if depth > 8: return false
      elif c in {'}', ']'}:
        dec depth
        if depth < 0: return false
      elif c == ',':
        inc fields
        if fields > 256: return false
  depth == 0 and not quoted

proc decodeWebTorrentSignal*(text: string, infoHash, ourId: WebTorrentId): WebTorrentSignal =
  ## Ignore unrelated swarms, reflected signals, and incomplete or invalid
  ## responses. Never return error text or arbitrary URLs from the tracker.
  if not boundedJson(text): return
  var msg: JsonNode
  try: msg = parseJson(text)
  except CatchableError: return
  if msg.kind != JObject or msg{"action"}.getStr() != "announce": return
  var target: WebTorrentId
  if not readId(msg{"info_hash"}, target) or target != infoHash: return
  if msg.hasKey("failure reason"):
    result.kind = wtFailure
    result.response = TrackerResponse(failureReason: "WebSocket tracker declined the announce",
      complete: -1, incomplete: -1)
    return
  if msg.hasKey("offer") or msg.hasKey("answer"):
    if msg.hasKey("offer") and msg.hasKey("answer"): return
    let field = if msg.hasKey("offer"): "offer" else: "answer"
    let desc = msg[field]
    if desc.kind != JObject or desc{"type"}.getStr() != field: return
    if not readId(msg{"peer_id"}, result.peerId) or result.peerId == ourId or
        not readId(msg{"offer_id"}, result.offerId): return
    if msg.hasKey("to_peer_id") and (not readId(msg{"to_peer_id"}, target) or target != ourId):
      return
    let sdp = desc{"sdp"}.getStr()
    if sdp.len notin 1..MaxWebSdpBytes or '\0' in sdp: return
    result.sdp = sdp
    result.kind = if field == "offer": wtOffer else: wtAnswer
    return
  let complete = msg{"complete"}.getBiggestInt(-1)
  let incomplete = msg{"incomplete"}.getBiggestInt(-1)
  let interval = msg{"interval"}.getBiggestInt(-1)
  if complete < 0 and incomplete < 0 and interval < 1: return
  result.kind = wtAnnounce
  result.response = TrackerResponse(
    # Long waits are broken up by the session timer, never shortened.
    interval: if interval <= 0: 120 else: int(clamp(interval, 15, high(int32))),
    minInterval: int(clamp(msg{"min interval"}.getBiggestInt(15), 15, high(int32))),
    complete: int(clamp(complete, -1, high(int32))),
    incomplete: int(clamp(incomplete, -1, high(int32))))
  let trackerId = msg{"tracker id"}.getStr()
  if trackerId.len in 1..512: result.response.trackerId = trackerId
