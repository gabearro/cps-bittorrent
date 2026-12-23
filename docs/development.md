# BitTorrent developer guide

The package separates immutable torrent metadata, peer wire state, piece and
storage state, discovery services, and the long-running client orchestrator.
That keeps protocol helpers testable without joining a public swarm.

## Source layout

| Path | Responsibility |
| --- | --- |
| `bencode`, `metainfo` | Bencoding, torrent files, magnet metadata |
| `peer_protocol`, `peer` | Handshake, peer messages, and connection state |
| `pieces`, `storage` | Block scheduling, verification, and multi-file I/O |
| `merkle`, `hash_exchange` | v2 piece checks and BEP 52 layer proofs |
| `fast_resume` | File identity and clean-stop checkpoints |
| `private/disk.nim.inc`, `private/client_disk.nim.inc` | Bounded queues, batch I/O and playback |
| `private/disk_resources.nim.inc` | Shared verification and write permits, upload read cache |
| `peer_filter`, `peer_cache`, `private/peer_*.nim.inc` | Peer admission, live controls and local history |
| `network_route`, `private/magnet_peers.nim.inc` | Bound sockets, proxy tunnels and magnet hint resolution |
| `ratelimit` | Shared and per-transfer budgets |
| `tracker` | HTTP, HTTPS, and UDP announce/scrape |
| `tracker_exchange`, `private/tracker_*.nim.inc` | Exchange policy, edits and route lifecycle |
| `webseed`, `private/http_redirect.nim` | File mirrors, HTTP seed scripts and redirect rules |
| `dht`, `dht_cache`, `private/dht_*.nim.inc` | KRPC codecs, routing, items, samples, shared lookups and persistence |
| `private/seeding.nim.inc` | Super-seeding offers and share-mode demand |
| `private/seed_discovery.nim.inc` | Live PEX contacts for trackerless public seeds |
| `utp`, `utp_stream` | uTP packet and stream transport |
| `extensions`, `metadata`, `pex` | Extension protocol, metadata, and peer exchange |
| `mse` | Message-stream encryption |
| `holepunch`, `nat`, `lsd` | Connectivity and local discovery |
| `client` | Session ownership, peer orchestration, and events |

## Data flow

Metainfo defines piece hashes and file ranges. Trackers, DHT, PEX, LSD, and
incoming sockets produce peer candidates. Peer connections exchange availability
and requests. The piece manager assigns blocks, storage persists complete data,
and verification marks a piece complete before it is announced to peers.

## Invariants

- Untrusted bencoded lengths, paths, offsets, and message sizes are bounded.
- Torrent paths cannot escape the configured download directory.
- A block belongs to one piece range and is written only inside that range.
- A piece is complete only after its hash matches metainfo.
- A hybrid has two wire identities and one storage owner. Keep both full
  digests for verification. A route change may alter the handshake, tracker
  state and retry deadline. It must preserve outstanding work for the other
  identity. Validate the piece layer against its root before using it.
- Padding is virtual. Use file offsets when crossing piece boundaries and
  exclude padding from selected payload, disk paths and file indices.
- Private torrents exclude DHT, PEX, LSD, hole punching, manual peers,
  cached contacts, magnet hints and tracker exchange.
- When a magnet first reveals private metadata, discard discovery candidates
  and retire their connections before publishing the local bitfield. Preserve
  tracker-authorized endpoints and incoming sessions unless the active
  private tracker changes. Withdraw PEX and hole punching with zero BEP 10
  IDs and reject late discovery callbacks. Private tracker failover retires
  the old routes and disconnects their swarm before starting the backup.
- Track wire traffic separately from useful file data. Tracker download totals
  use accepted peer payload and web seed bytes, including retries. Rechecking
  existing files changes verified progress without creating network traffic.
- Announce to each tracker on its own schedule. Honor minimum intervals and
  keep scrape failures separate from announce status.
- Count both live peers and pending dials before filling connection slots.
  Return outstanding requests to the scheduler on disconnect or deselection.
- Keep peer interest current even when the remaining selection is unavailable.
  Cache a matching piece per peer. When it commits, search for the next one
  and wrap to include earlier HAVEs. Refresh after replacing the bitfield,
  changing selection, rolling back a check or restoring missing data.
- Keep `reqq`, measured peer capacity and local disk pressure separate.
  Exclude local pacing and inbox waits from peer timeouts. Read block
  state with `blockAt` or `blockEntries` to avoid pinning lazy storage.
- Count a partially requested piece once, including races. The active limit
  is `max(1, partialBytes div pieceLength)` and a single additional slot
  supports a seek or a second source. Charge idle partials for payload,
  block tables and agreements. A disconnect can preserve progress within
  that budget. Deselection and stop release unused partial data and advance
  the map revision. The disk queue has its own budget.
- Run commit and upload reads on the blocking pool with exclusive ownership
  of storage. Publish HAVE only after a successful hash and write. Stop the
  affected client on a write failure.
- Fence outstanding reads and writes before changing storage selection or
  rechecking files. Never hold an address into a mutable sequence across
  an await. A playback read may wait for verification, seek or cancel.
  Only a successfully committed piece is eligible for playback.
- Consume clean checkpoints before accepting writes. A missing, changed
  or uncertain file stamp invalidates every piece touching that file.
  Include boundary fragments for skipped files. A recheck reads the data
  even on a checkpoint hit.
- Read-only sources use `sskFile` or `sskFolder`. Open every member read-only,
  insist on exact sizes and verify all pieces. Ignore fragments and resume
  checkpoints. Abort a failed recheck before reopening the request queue.
  `test_storage` and `test_lifecycle` cover mismatches and source replacement.
- With optimistic verification enabled, the active hash and waiting pieces
  share a four-piece, 16 MiB limit per client. Hash a detached buffer outside
  the mutex, then check ownership again before writing. Skip, recheck and
  stop invalidate pending work. Use `verifiedCount` for availability and
  completion. The picker's `completedCount` includes assembled, unverified
  pieces. Targeted sample requests use recent piece starts and spend at most
  one extra request per 32 useful requests, in addition to normal races.
  Sampling backs off as far as one per 256 after enough failed or costly
  groups. Do not spend a sample credit for a rejected command.
- Peer, DHT, and tracker failures remain isolated from the client session.

For peers behind a gateway, keep the bound address separate from a granted
external port. Announce the current lease for public IPv4 endpoints and
retain the bound port for LAN or native IPv6 endpoints. Let the owner of the
shared listeners start renewal and release the mappings.

Track BEP 10 extension IDs in each direction. Incremental handshakes
preserve unmentioned IDs and a zero ID disables that extension. Remove
relay routes on disconnect, extension disable or a PEX drop. A BEP 55
introduction still consumes a normal dial slot. Exercise this path with
`test_holepunch_client` in both `nimble test` and `nimble testMt`.
Count a rendezvous once at the requester and once at the responder when it
accepts the invitation. A crossed SYN can replace a pending outbound dial.
Cancel only that dial and keep the shared listener and other transfers alive.
If the relay's CONNECT arrives after an inbound uTP connection, match the
exact UDP endpoint within the same 30-second rendezvous window. Update
the existing peer even at capacity and count success only after its
handshake completes. Keep the transport direction separate from the
discovery source when setting the outgoing flag in peer exchange.

An admitted uTP dial can race a relay request in the same slot. Try
same-swarm PEX routes first. For DHT targets without a usable hint,
rotate across active peers that negotiated ut_holepunch. Limit direct
races to three requests per five-second window and unadvertised guesses
to one every five seconds per transfer. A guess cannot establish a PEX
route or earn credit without a matching CONNECT and handshake.

Reserve capacity for at most three live introductions for 1.5 seconds.
An ordinary dial to the same target can use its reservation. An unsolicited
CONNECT that arrives before the SYN when the outbound dial cannot start
has a separate two-second grace period. Keep at most 16 such invitations
per client. They grant no slot and never initiate another dial. Apply
the same arrival time, ownership and swarm checks when a relay closes
after sending its final CONNECT. Match the requested handshake hash before
a hybrid upgrade. Retire the attribution on replacement or shutdown.

Use `test_holepunch_scheduler` to check rotation across targets, per-relay
cooldowns, peer limits and per-recipient PEX updates. A relay that explicitly
rejects an endpoint should not block other relays. A late error for an old
route must leave the current attempt alone. Each active relay's
`PeerConn.relayedConnections` counts completed introductions on that
connection. Match both endpoint and generation before incrementing it.
Keep the original discovery source available to the transport and UI.

Send a single opening uTP SYN and let the retransmission timer handle loss.
On a shared listener an accepted stream may still be waiting for enough
handshake bytes to identify its torrent. For a hole punch only, a pending
incoming stream from that exact endpoint gets up to 600 ms to identify
itself. Publish the winning peer generation before retiring the losing dial.
Canceling the dial can immediately dispatch its disconnect event.

Keep the uTP send congestion window separate from the receiver's byte
budget. Charge unread and reordered payload together. Leave room for a
missing packet and bound the reorder index even for tiny messages. A
reordered FIN takes effect only after the missing sequence arrives.
Consuming data reopens the receive window. If that update is lost, probe
with a tracked byte of the pending write so a retry never adds a second
copy to the stream.

Echo the timestamp difference measured at packet receipt. Estimate queue
delay relative to the rolling baseline in the wrapping clock domain.
Selective acknowledgments start two packets past the cumulative ACK.
Charge acknowledged bytes once and exclude retransmitted packets from RTT
samples. Back off timeouts on the oldest missing packet. A normal close can
retain a bounded final send window for repair. Retirement or shutdown must
drop that window immediately.

One writer serializes each peer's messages. It can pack up to 32 queued
fixed-size controls into one stream write without a timer. Keep payload,
hash, bitfield and extension frames separate. Leave paced uploads on the
per-message path. A queued PIECE remains cancellable during the preceding
write even if the writer has already removed it from the channel.

## Discovery and transport ownership

Construct clients and shared resources on the same CPS runtime. Call
`route.prepareRoute()` to snapshot the selected interface and address before
opening sockets. Keep proxy destination names intact until CONNECT or SOCKS5.
Apply the route again on every HTTP redirect. Bound DNS needs the runtime's
`resolveScoped` API. A proxy disables UDP and inbound services. The
[route table](../README.md#network-routes) lists the supported combinations.

Run synchronous peer controls on the owning executor under `client.mtx`.
Use an endpoint and `connGeneration` together when retiring a connection.
Check peer policy on admission and again before dialing. Keep the 64
in-memory diagnostic events separate from the optional, per-torrent
contact cache. Only successful outbound contributors to committed pieces
qualify for that cache. Recheck expiry and the IP policy before reuse.

Tracker tasks belong to a URL and swarm identity. Reuse unchanged tasks.
Retire removed tasks and finish any stopped announcement before re-adding
that route. A forced announce must respect the last minimum interval.
Keep [BEP 28](https://www.bittorrent.org/beps/bep_0028.html) suggestions
out of saved tiers. Limit exchange to one update per peer per direction
every 120 seconds. Check public addresses again after DNS. Exchanged routes
skip scrapes and retire their announce task after two consecutive failures.

The shared DHT owns one socket and separate IPv4 and IPv6 tables. PORT
hints require a live, negotiated connection and known public metadata.
Confirm the endpoint with a ping before inserting it. Recheck the
originating client's stop signal after acquiring a permit. The FIFO
allows four concurrent rounds of up to six probes with a 1.5-second
response timeout. Match a reply by transaction ID and source endpoint.
An incoming query alone cannot replace a confirmed contact.

The first lookup on each swarm requests peer addresses. Request a
[BEP 33](https://www.bittorrent.org/beps/bep_0033.html) estimate on a
later refresh when needed. Some nodes return only filters when asked to
scrape. Metadata previews request addresses only and never announce.
Offer replies with addresses to the peer queue as they arrive. If the
client mutex is busy, preserve the batch for the next reply or deliver it
after releasing the round permit. Retain the original deadline, service
pacing and token selection across partial replies.

Decode each `values` entry as one six- or eighteen-byte endpoint. Count
admissions after filtering, deduplication and retry checks. The DHT routing
table belongs to the service. `dhtDials` counts outbound attempts and
completed, non-self peer handshakes for one transfer. A transport fallback
within that generation counts once. A new dial counts again. For a failed
dial, `recentPeerEvents` retains the final operation, source, transport and
bounded local reason. Read the counters and history under `client.mtx`.

Keep [BEP 44](https://www.bittorrent.org/beps/bep_0044.html) verification
on the canonical wire value. Check tokens before accepting writes, enforce
mutable sequence and compare-and-swap rules and verify signatures with
OpenSSL 3. The in-memory store holds up to 256 items with two-hour expiry.
Sampling draws only from the peer store. The last subscriber joins the
receiver, maintenance and PORT workers and drops transient data. Only
confirmed routing contacts and the node identity belong in the snapshot.

## Scheduling and disk pressure

Record a request mark only after enqueue succeeds. Match response samples
by piece and offset, discount queued work when estimating flight time and
exclude local waits. A cancelled request carries no reliability penalty.
Use `peerScheduling(peer)` under the client mutex for scheduler data.
For transport RTT, import `cps/bittorrent/peer` and call `peer.roundTripMs()`
on the socket executor. Zero means unavailable. A proxied TCP measurement
covers the connection to the proxy.

Playback deadlines follow the first byte needed from each piece. Extending
the window at a fixed offset preserves its clock. At most one early backup
per refresh can preempt ordinary work when disk pressure is below half.
Share mode keeps its single authorized piece across seeks. At the connection
limit, consider replacing at most one stale peer every 30 seconds. Preserve
active uploads, relays and sole providers of needed pieces.

The disk pipeline admits at most 32 pieces per transfer and reserves space
for one full piece. Batch up to eight writes within 4 MiB, allowing one
larger piece. Upload reads and playback requests have separate queue limits
of 128 and 32. Shared resources use FIFO permits for hashes and batch writes.
Scans also take a scan permit so incoming data retains a verification lane
when two or more are available. Return grants even when cancellation races
handoff. The shared cache adapts upload read-ahead from 16 to 256 KiB as
locality changes. Invalidate cached windows when their storage owner changes,
on recheck and before releasing files.

## Adding protocol support

Name the BEP and keep its codec separate from client policy. Add malformed
wire cases, size boundaries, and state-transition tests. Features that discover
or announce peers must respect the private-torrent gate.

Every exported callable needs a `##` comment. Wire helpers describe their
encoding. Stateful methods describe ownership, retry/backoff, or completion.
Storage methods describe offsets and failure behavior.

## Validation

```sh
nimble checkDocs
nimble docs
nimble test
nimble testMt
nimble testMms
```

The generated Nim API reference is committed under `docs/api`. Open
`docs/api/theindex.html` to search exported symbols and their `##` docstrings.

Use local peers and deterministic fixtures for the default suite. Public swarm
tests are opt-in and must not be required to validate a release.

For a focused run, use `nim c -r tests/bittorrent/test_dht_extensions.nim`.
Repeat with `--threads:on --mm:atomicArc -d:testDhtMt` before the file name
to exercise worker scheduling. The package manifest lists the flags for the
other worker variants.

| Change | Focused suites in `tests/bittorrent` |
| --- | --- |
| Binding, proxies, tracker edits and HTTP seeds | `test_network_route`, `test_tracker_control`, `test_tracker_protocol`, `test_httpseed` |
| Admission, local lists and magnet hints | `test_peer_filter`, `test_peer_controls`, `test_magnet_peers` |
| DHT routing, wire vectors, Ed25519, PORT and stop | `test_dht_bootstrap`, `test_dht_service`, `test_dht_items`, `test_dht_extensions` |
| Deadlines, rotation, upload grants and distribution | `test_peer_scheduling`, `test_seeding`, `test_unchoke` |
| DHT admissions, metadata rotation and discovery | `test_dht_extensions`, `test_trackerless_pex`, `test_lsd_dispatch`, `test_lsd_interop` |
| Peer transport fallback and ordered control writes | `test_peer_handshakes`, `test_peer_controls`, `test_pacing` |
| Hole punching, relay ownership and crossed SYNs | `test_holepunch_client`, `test_holepunch_ipv6`, `test_holepunch_swarm`, `test_holepunch_scheduler` |
| Selective ACKs, window recovery, delay samples and close | `test_utp_stream`, `test_utp_ledbat`, `test_utp_congestion` |
| Tracker exchange and protocol switches | `test_tracker_exchange_interop`, `test_protocol_preferences` |
| Disk permits, read cache, history and cancellation | `test_resource_scheduling`, `test_disk_pipeline`, `test_lifecycle` |

### Measuring requests and transport

Run the peer writer on the app's one-worker scheduler and compare the
wire bytes and number of stream writes. The in-memory recorder excludes
socket and encryption costs. Without `-d:benchPeerMt` a synchronous
receiver can resume inline before the producer enqueues the next frame.
The uTP benchmark uses loopback UDP and verifies both readers' contents.

```sh
nim c -d:release --mm:atomicArc --threads:on -d:benchPeerMt -r benchmarks/peer_control.nim
nim c -d:release --mm:atomicArc --threads:on benchmarks/utp_burst.nim
benchmarks/utp_burst
benchmarks/utp_burst 1024 3
benchmarks/utp_burst 8188 3
benchmarks/utp_burst 0 0 120000000
```

The optional arguments set the first loss offset in KiB, the number of
first transmissions to suppress and the receiver clock offset in µs.

### Libtorrent interoperability

The [BEP 52 test](../tests/bittorrent/interop_v2.py) exercises independent
v2 and hybrid files, magnets, multi-range proofs and discovery through only
the second swarm. It uses the same local Python bindings as the BEP 55 test.

```sh
python3 tests/bittorrent/interop_v2.py
```

The optional [BEP 55 test](../tests/bittorrent/interop_holepunch.py) requires
Python 3.9 or later, the libtorrent 2.x Python bindings, Nim, and IPv4 and
IPv6 loopback. Run it from the package root with the bindings installed.

```sh
python3 tests/bittorrent/interop_holepunch.py
```

The first two cases introduce libtorrent and CPS through a CPS relay.
Only the seed has the source data. Both receivers must verify all pieces
over direct uTP and match every byte of the 1 MiB file. With libtorrent
as sender the CPS reader has a 64 KiB receive window and a 512 KiB/s
rate limit. A peer can choose different IDs for the control and data
connections.

The first two cases also check that the TCP control connection receives
exactly one introduction credit when the direct peer connects.

The third case uses libtorrent as the relay. Two CPS clients learn the
route through peer exchange, use BEP 55 and check each other's IDs on their
direct uTP connection. All cases use temporary files, disable port mapping
and public peer discovery, and need no public tracker or swarm.
