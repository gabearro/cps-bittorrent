# Download ownership

Two endpoints request one final 15-byte block. Each new transport has its own generation. [BEP 3, peer messages](https://www.bittorrent.org/beps/bep_0003.html) describes ordinary choking and cancelling competing endgame requests. [BEP 6, Fast Extension](https://www.bittorrent.org/beps/bep_0006.html) separates a choke from an explicit answer. An allowed-fast grant authorizes a request only for a piece that peer offers. The model also checks mandatory connection closure for unnegotiated Fast messages and never-requested Fast payloads.

Immediate two-peer racing, retry cooldown, ignoring a mismatched rejection, and independent HTTP reservations are engine policies. The Lean proof covers arbitrary event histories. Every pending owner belongs to a live, offering connection that issued a request. At most one delivery wins, no pending owner survives a win, and stale generations cannot change state.

The adapter uses real incoming handshakes, framed reads and writes over in-memory streams, the locked client event handler, and isolated temporary storage. A digit after A or B identifies its connection. Old-generation events enter directly at the handler. `grant` means unchoke. `timeout` advances the request scheduler once beyond the silence threshold. `R` and `C` are emitted REQUEST and CANCEL frames. `free` counts blocks returned by the normal picker.

The `web` fixture keeps another piece in flight with a third peer, allowing endgame overlap. It reserves piece zero with `reserveWebPiece` and `webRanges`, stopping before any HTTP connection. Peer queues and wire logs cover A and B only. The HTTP reservation remains independent of the two-peer limit. No peer discovery, network, storage failure, optimistic voting or performance timing is modeled.

## Baseline at 859156f

Forward and reverse replay gave 25 differing observations among 222 distinct traces. Prefixes and permutations can expose the same issue.

- **11 Fast choke differences.** `A1.fast A1.grant A1.choke` should retain A until a response. The client released A and made the block free. Appending `A1.allow` sent a second REQUEST. When another racer won before A's explicit rejection, A received no CANCEL. See `client.nim:5602–5610`.
- **8 HTTP reservation differences.** `web A1.fast A1.grant A1.close` returned `bsEmpty free=1 web=1` instead of `bsRequested free=0 web=1`. Rejections, ordinary chokes and timeouts also exposed the in-flight block to the ordinary picker. The reservation in `client.nim:8230` had no separate owner in `pieces.nim:712–735`.
- **6 invalid-wire controls.** A plain handshake followed by HAVE_ALL, HAVE_NONE, SUGGEST_PIECE, ALLOWED_FAST or REJECT_REQUEST left the connection open. `A1.plain A1.allow` even sent a REQUEST while choked. `A1.fast A1.block` silently ignored a never-requested PIECE. See `peer.nim:1417–1499` and `client.nim:5731–5732`. Late requested payloads, ordinary endgame success and old-transport replays behaved as expected.

## Local correction

Fast CHOKE now waits for an explicit answer. Expected choke rejections free work without penalizing the source. The reader rejects unnegotiated Fast messages. The client distinguishes never-requested payloads from crossed cancellations and recent replays. A per-connection queue retains up to 1,024 unanswered cancellation tuples and the existing diagnostic history covers the last 16 matched blocks. Exceptionally delayed responses outside both bounds may be treated as unsolicited. An HTTP reservation now occupies a separate flag on its exact block through peer withdrawals.

`python3 formal/check.py Blocks --repeat` found **0 differences across 222 cases** in either order. The added Nim regressions also exercise reissue before a late rejection, peer retirement and releasing HTTP before the last peer.
