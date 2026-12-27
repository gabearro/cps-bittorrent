## WebTorrent tracker messages must survive JSON/Latin-1 translation,
## reject cross-swarm delivery and avoid logging remote text or SDP.
import std/[json, strutils]
import cps/bittorrent/[tracker, tracker_exchange, webtorrent]

proc id(offset: int): WebTorrentId =
  for i in 0..<result.len: result[i] = byte((i + offset) and 255)

const offerSdp = "v=0\r\ns=-\r\nt=0 0\r\n"
let target = id(235)
let remote = id(123)
let ours = id(0)
let offer = newWebTorrentOfferId()
var params = AnnounceParams(infoHash: target, peerId: ours, left: 123'i64,
                            uploaded: 5_000_000_001'i64, event: teStarted)
let body = parseJson(webTorrentAnnounce(params, [WebTorrentOffer(id: offer, sdp: offerSdp)]))
doAssert body["action"].getStr == "announce" and body["event"].getStr == "started"
doAssert body["numwant"].getInt == 1 and body["offers"].len == 1
doAssert body["uploaded"].getBiggestInt == 5_000_000_001'i64
doAssert body["offers"][0]["offer"]["sdp"].getStr == offerSdp
doAssert body["info_hash"].getStr == target.binaryString
doAssert body["peer_id"].getStr == ours.binaryString
for event in [teStopped, teCompleted]:
  params.event = event
  let msg = parseJson(webTorrentAnnounce(params, [WebTorrentOffer(id: offer, sdp: offerSdp)]))
  doAssert msg["event"].getStr == $event and not msg.hasKey("offers")
echo "PASS: announces, byte totals, stop and completion"

for i in 0..255:
  let peer = id(i)
  let msg = %*{"action":"announce", "info_hash":target.binaryString,
               "peer_id": peer.binaryString, "offer_id":offer.binaryString,
               "offer":{"sdp":offerSdp,"type":"offer"}}
  let signal = decodeWebTorrentSignal($msg, target, ours)
  if peer == ours: doAssert signal.kind == wtIgnore
  else:
    doAssert signal.kind == wtOffer and signal.peerId == peer and signal.offerId == offer
    doAssert signal.sdp == offerSdp
    let answer = webTorrentAnswer(params, peer, signal.offerId, offerSdp)
    let reply = decodeWebTorrentSignal(answer, target, peer)
    doAssert reply.kind == wtAnswer and reply.peerId == ours and reply.offerId == offer
    doAssert decodeWebTorrentSignal(answer, id(6), peer).kind == wtIgnore
    doAssert decodeWebTorrentSignal(answer, target, ours).kind == wtIgnore
echo "PASS: all 256 octets, peer and swarm isolation and targeted answers"

let reply = %*{"action":"announce","info_hash":target.binaryString,
               "complete": 7, "incomplete": 4, "interval": 1, "tracker id":"opaque"}
let parsed = decodeWebTorrentSignal($reply, target, ours)
doAssert parsed.kind == wtAnnounce and parsed.response.complete == 7
doAssert parsed.response.incomplete == 4 and parsed.response.interval == 15
doAssert parsed.response.trackerId == "opaque"
reply["interval"] = %10_800
reply["min interval"] = %7200
let longReply = decodeWebTorrentSignal($reply, target, ours)
doAssert longReply.response.interval == 10_800 and longReply.response.minInterval == 7200
reply["failure reason"] = %"sensitive https://example.org/passkey"
let failure = decodeWebTorrentSignal($reply, target, ours)
doAssert failure.kind == wtFailure and "sensitive" notin failure.response.failureReason
for invalid in ["", "null", "[]", "true", "1.0", "{}", "{", repeat('[', 1000),
                repeat(' ', MaxWebSignalBytes+1), "\xff\xff"]:
  doAssert decodeWebTorrentSignal(invalid, target, ours).kind == wtIgnore
let frame = %*{"action":"announce","info_hash":target.binaryString,
               "peer_id":remote.binaryString,"offer_id":offer.binaryString,
               "offer":{"type":"offer","sdp":offerSdp}}
for bad in ["π".repeat(20), "a".repeat(19), "b".repeat(21), ""]:
  frame["offer_id"] = %bad
  doAssert decodeWebTorrentSignal($frame, target, ours).kind == wtIgnore
frame["offer_id"] = %offer.binaryString
frame["answer"] = frame["offer"]
doAssert decodeWebTorrentSignal($frame, target, ours).kind == wtIgnore
for uri in ["wss://tracker.example.org","ws://127.0.0.1:8000/announce"]:
  doAssert validTrackerUrl(uri) and not validTrackerUrl(uri, exchange = true)
for uri in ["wss://user:password@tracker.example.org","ws://host:0","wss://#"]:
  doAssert not validTrackerUrl(uri)
echo "PASS: tracker counts, bounded input, redaction and tracker exchange policy"
