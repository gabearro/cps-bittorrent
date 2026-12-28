# Tracker sessions

At `859156f`, 47 of 893 trace prefixes differed. After the fixes **all 893 matched in both replay orders**. The table and line numbers below refer to the baseline.

| Input | Expected | Observed | Differences |
| --- | --- | --- | ---: |
| `private a b` | `b` | `a` | 28 |
| `private a ab defer refuse force refuse` | `abb` | `abba` | 2 |
| `overlap -/1 -/- 0/0` | `0/0` | `0/1` | 17 |

The fix uses the same tier precedence for routing, the engine’s tracker list API, restore and exact-source documents. Explicit magnet trackers retain priority. Private failover now skips URLs with unexpired minima and can still use an eligible backup. Each count records when an announce last supplied it.

## Private tracker selection

In `private LEGACY TIERS`, each letter names a distinct URL, each tier contains one URL and `-` means absent. The output lists the destinations of successive started requests. [BEP 12](https://www.bittorrent.org/beps/bep_0012.html) makes a valid announce-list authoritative. [BEP 27](https://www.bittorrent.org/beps/bep_0027.html) keeps private transfers on one tracker until it fails. Singleton tiers remove any choice of within-tier order.

1. An old announce URL can take priority over the entire list, even when absent from it. `metainfo.nim:538–539` preserves both fields. `client.nim:1423–1430` prepends the legacy URL, then `private/tracker_session.nim.inc:173–175,218–227` starts the first resulting URL. An accepted response there can leave the intended first tier unused indefinitely. Primary-only fallback and matching-primary controls passed.
2. A refusal with a one-hour minimum (`defer`) suspends that URL. A refusal without one (`refuse`) allows immediate manual retry. In the example, A defers, B refuses, then a manual retry of B fails. The client immediately contacts A again. This violates the project's minimum handling for refusals and forced retries, a scheduling policy beyond the BEPs. See `tracker.nim:326–330` and `private/tracker_session.nim.inc:27–35`. The minimum in `client.nim:6286–6290,6363–6391` belongs to a worker that ends at failover. A replacement starts with zero. Lean proves an already suspended URL cannot appear in any remaining same-instant attempt plan.

## Concurrent counts

`overlap OLD ANNOUNCE SCRAPE` supplies seeder/leecher pairs. A dash omits a field. A scrape begins after OLD, an announce replies, then that scrape returns. The expected merge gives the newer announce priority only for fields it supplied. This is a local freshness policy for [BEP 48](https://www.bittorrent.org/beps/bep_0048.html) counts. `client.nim:6129–6142,6156–6169` advances a single announce timestamp even for omissions and refusals. The scrape can therefore leave older known values in the tracker row. For example, `overlap 2/3 refuse 5/6` keeps `2/3` despite a successful scrape reporting `5/6`. Unknown fields and complete newer reports passed.

## Controls and scope

All 775 single-route prefixes through five inputs passed. In `download` and `seed` traces a number accepts the pending request with that minimum in seconds, a 120-second interval and a fresh sequential tracker ID. `force`, `finish` and `stop` request a refresh, verify the last piece and stop after a reply. Outputs record event/bytes-left/tracker-ID and any published delay in seconds. Lean proves an upper bound of one completion for a downloader and zero for an initial seed across arbitrary input histories. The event contract follows [BEP 3](https://www.bittorrent.org/beps/bep_0003.html#trackers). Coalescing and the minimum on manual refresh are project policies.

The adapter parses in-memory metainfo and replies. It drives `trackerLoop`, `forceReannounce`, `onPieceVerified` and teardown with a future in place of transport and IPv6 discovery disabled. Overlap traces invoke `beginTracker`, `noteAnnounce` and `noteScrape` with explicit timestamps. No socket, timer expiry, public-tier scheduling, same-tier shuffle or live tracker is tested. The proofs concern the model. The replay tests the engine.
