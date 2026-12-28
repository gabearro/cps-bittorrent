# WebTorrent signaling

At `859156f`, 72 of 760 trace prefixes differed. After the fixes **all 760 matched in both replay orders**. The two examples show the first wrong frames. Counts group longer traces by their first differing prefix.

| Input | Expected events | Baseline events | Differences |
| --- | --- | --- | ---: |
| `public force ack tick` | started | started, update | 61 |
| `public ack tick tick finish stop` | started, update, completed, stopped | started, update, stopped | 11 |

An `ack` accepts a pending announce with a 60-second ordinary interval and a 30-second minimum. A `tick` advances the simulated monotonic clock by 30 seconds. A real peer object fills the only slot, preventing extra offers. The model emits the wire identity, event and bytes left for each frame.

1. The project promises to coalesce refreshes during a request in `private/tracker_session.nim.inc:12–35`. The WebSocket read in `private/webtorrent_session.nim.inc:409–435` also used the wake handle while awaiting a reply. This left a manual refresh armed after the reply, causing an extra request at the minimum. The loop now consumes the refresh while that request is pending.
2. The completion contract follows [BEP 3 tracker events](https://www.bittorrent.org/beps/bep_0003.html#trackers) as used by this project's WebTorrent client. If the last piece verified during a regular update, the loop deferred completion until the reply. A normal stop before that reply skipped completion in `private/webtorrent_session.nim.inc:472–485`. The close path now queues the owed completion before the stop within the existing 200 ms deadline. It leaves previously sent completions and the separate application shutdown policy alone.

Lean proves that any number of in-flight refreshes have no effect on future outputs. It also proves that an admitted route with a pending update and an owed completion emits completion then stop on a clean stop, with no later frames.

The probe drives `startAnnounces`, `webDialog`, `forceReannounce`, `onPieceVerified` and teardown with in-memory WebSocket frames. Controls follow the [project's WebTorrent settings](../../README.md#webtorrent). They cover public v1, outbound-only, hybrids with either primary identity, disabled, private, proxy, binding, filtering, forced RC4 and v2-only routes. The `members` probes compare identity presence, active membership and pending handshake state for TCP, uTP and synthetic WebRTC handoffs. They call `webPeerPresent`, `finishWebHandshake`, `activePeers` and `webTorrentStats`.

The tests exercise scheduling and membership on the engine executor. They do not open sockets or run ICE, WebRTC setup, a real handshake or a tracker service.
