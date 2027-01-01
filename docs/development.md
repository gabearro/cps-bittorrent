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
| `private/seed_discovery.nim.inc` | Seed discovery, dial pacing and retention of useful PEX contacts |
| `private/pex_transport.nim.inc` | Per-source transport hints and withdrawal on disconnect |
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
- A nonempty announce-list supersedes the legacy announce URL. Announce to
  each eligible tracker on its own schedule. Honor minimum intervals even
  across private failover. Keep scrape failures separate from announce
  status. Withdraw a pending completion when verified data is lost.
- Count both live peers and pending dials before filling connection slots.
  Return outstanding requests to the scheduler on disconnect or deselection.
- Fast peers answer ordinary requests explicitly on choke. Retain ownership
  until the reply or a separate cancellation, timeout or disconnect. A
  local choke retires pending ordinary upload reads even if another grant
  follows immediately. Preserve eligible Allowed Fast reads.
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
  even on a checkpoint hit. Compare file observations around every scan
  and retry once on a change before returning an error.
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
route. For both hinted and unhinted targets, an inbound SYN can claim
the reserved slot but needs a matching CONNECT and a successful peer
handshake for attribution. A decline leaves an independent arrival
connected without introduction credit.

Reserve capacity for at most three live introductions for 1.5 seconds.
An ordinary dial to the same target can use its reservation. An unsolicited
CONNECT that arrives before the SYN when the outbound dial cannot start
has a separate two-second grace period. Compare the CONNECT receipt time
with the first accepted SYN. An encrypted routing prefix or a wait for the
client mutex can take longer. Keep at most 16 invitations for up to 30
seconds to cover that wait. They grant no slot and never initiate another
dial. Apply the same checks to the last frame buffered before relay EOF
or a BEP 10 withdrawal. The reader stamps only negotiated frames with
the local extension ID. A later handshake cannot authorize an earlier
frame. After withdrawal, use a previously negotiated CONNECT only for
attribution and recheck the local mapping, swarm and policy at delivery.

Keep the relay generation and the requested swarm on the winning peer.
A hybrid can hold one candidate per wire hash until its greeting arrives.
Use the hash requested before a v1 to v2 upgrade. Record a successful
introduction once, even if the peer closed before its events were consumed.
Reject frames received after the peer closed. Keep recent endpoint
ownership separate from the inspector history, with a limit of 2,048
retirements per transfer. Only the losing dial of the current rendezvous
can hand its pending result to an incoming winner.

Use `test_holepunch_scheduler` to check rotation across targets, per-relay
cooldowns, peer limits and per-recipient PEX updates. A relay that explicitly
rejects an endpoint should not block other relays. A late error for an old
route must leave the current attempt alone. Each active relay's
`PeerConn.relayedConnections` counts completed introductions on that
connection. Match both endpoint and generation before incrementing it.
Treat `introducedBy` on a uTP connection as confirmation for the UI.
The source alone can describe a pending attempt. Socket direction stays
independent of the confirmed introduction.

Set `ClientConfig.disableIncomingPeers` to skip TCP listen entirely,
including ephemeral fallback. The owner of a shared uTP manager calls
`setIncomingPeersEnabled(false)` once per policy change. Outbound
streams and established peers stay active. New inbound SYNs require
a confirmed BEP 55 CONNECT. Keep a bounded, short-lived copy of an early
SYN without allocating a stream or sending STATE. Check its first arrival
against the introduction and verify the wire swarm again before replying
to the BitTorrent handshake. Never grant access based on a PEX hint or
an unanswered RENDEZVOUS.

Let the kernel reserve an exclusive UDP endpoint for a uTP manager, DHT
service or UDP tracker that requests port zero. Two sockets that both
enable address reuse can receive the same ephemeral port on Linux. A
reset delivered to the wrong manager then leaves the original stream
retransmitting. Keep explicit listener ports and multicast discovery on
their configured reuse policy.

Send a single opening uTP SYN and let the retransmission timer handle loss.
Start each listener at a random nonzero connection ID pair. Never accept
a STATE or RESET for a pending dial unless its ID and acknowledgment match the
opening SYN. Test this by rebinding the same UDP port and delivering the
previous listener's reply before the current one. Keep deterministic
IDs in the fixtures which explicitly force a crossed SYN election.
An explicit uTP dial must release its slot on a matched RESET and retain
the transport failure in History. Ordinary dials can still retry over TCP.
Check backlog space before acknowledging a new stream or retiring a dial.
On a shared manager the SYN cannot identify its torrent. Defer a crossed
dial for up to 600 ms or a quarter of its timeout, whichever is shorter.
Only the client selected by the routing handshake can retire that dial.
Preserve the original SYN time through plain and encrypted wrappers.
Publish the winning peer generation before canceling the losing dial,
since cancellation can dispatch its disconnect event immediately.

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

Use the first response of a delivery train as a lower bound when estimating
the request window. A gap between refills lowers the measured delivery rate.
Subtracting the full queue time at that lower rate can erase the path delay
and shrink the next window again. Require a sustained burst before probing
a larger window. Respect BEP 10 `reqq` even during a probe. Under an upload
cap, a batch of at most 32 HAVE, REQUEST and CANCEL frames may pass queued
PIECE messages. Charge all bytes and serve the next upload before repeating.

New peers start with 8 to 16 requests each, subject to the remote limit.
Scale their starting depth to the remaining selected bytes and connected
peer count so a small transfer has work left for later arrivals.
After 16 timed responses, a fast first burst on a distant path can justify
a temporary probe of up to 192 blocks. A coalesced read alone cannot
trigger the probe. The delivery score still uses actual responses. Trim
excess buffering on short paths and refill earlier when a flight nearly
fills the negotiated window. Ordinary refills advance by up to eight
requests when this avoids a nearly empty control write after a full
group of 32. Disk pressure, rejection backoff and local bandwidth limits
still apply.

On uncapped TCP and WebRTC connections, one ordered write can contain up
to four consecutive PIECE frames and 64 KiB of payload. The writer takes
only ready frames and stops at a control message or cancelled request.
The inspector marks all committed blocks as Writing. Their payload stays
charged against the shared budget until completion or disconnect. A failed
write earns no block receipts. Capped connections and uTP keep individual
payload writes so the next queued block remains cancellable.

For consecutive small control frames the writer combines up to 32 frames
or 544 bytes. A rate limit reduces the batch to at most 10 ms of the
tighter global or per-transfer allowance. Below 34 bytes per interval the
writer sends individual frames. The separate rule for passing queued
uploads above still applies. Never move a frame across an extension or a
change in interest when prioritizing requests.

On uTP, defer a HAVE only when the remote peer already advertised that
piece. Flush after eight such pieces, on the next 500 ms progress tick,
before a useful HAVE or retiring interest, or when the peer reports
losing the piece. Recheck drops announcements for invalidated pieces.
The first frame in a known batch can let a waiting writer yield once on
an inline channel handoff. This hint stays local. A receiver still sees
ordered, individual BEP 3 frames. `test_peer_scheduling` covers the
flush rules and `test_pacing` counts writes on both executors.

When no more than twice the outstanding work remains unclaimed, reduce
refill headroom on measured peers whose full queues fit at least three
times in the current flight. Preserve the measured latency and jitter
allowance and drain existing requests normally. Playback and share mode
use their own limits. Once all selected blocks have owners, give backup
slots to the sources with the earliest estimated delivery. Count duplicate
owners across the swarm. Above four remaining blocks, the usual budget is
one extra owner per 16 blocks, rounded up and capped at 16. A reliable
source can use more of those 16 slots to rescue a much slower queue.
Avoid putting a duplicate behind a second measured queue with a delivery
estimate of at least one second. Idle peers and the last four blocks can
still use immediate backups.

Ordinary refills reuse a bounded per-peer list of equally ranked or rarer
choices. Revalidate each entry against the live bitfield and request index.
Rebuild after availability changes or a newly reopened piece. Partial bytes,
file priorities, allowed-fast requests and playback deadlines remain live.
Maintain the requestable piece count with the bitfield. Releasing the last
owner of a missing block must reopen unique work and end racing for that
selection. A full disk queue should wait on a matching final block, while
earlier partial and duplicate replies can still drain from the inbox.

For each valid reply, feed the frame's header and payload grant waits
to `recordDownloadWait`. Sample eight frames or half a second of waiting,
whichever comes first. This limits queued work when a shared cap gives a
peer only a fraction of the configured bandwidth. Count frames so the
estimate also works with short final blocks. Exclude event inbox and disk
stalls. Apply the result only to `requestTarget`, preserving the underlying
network estimate and honoring smaller peer and storage limits.

Playback deadlines follow the first byte needed from each piece. Extending
the window at a fixed offset preserves its clock. At most one early backup
per refresh can preempt ordinary work when disk pressure is below half.
Share mode keeps its single authorized piece across seeks. At the connection
limit, consider replacing at most one stale peer every 30 seconds. Preserve
active uploads, relays and sole providers of needed pieces.

The disk pipeline admits at most 32 pieces per transfer and reserves space
for one full piece. Batch up to eight writes within 4 MiB, allowing one
larger piece. Playback has a separate queue of 32 requests. Upload reads
signal pressure at 128 outstanding descriptors. Beyond this point only
unchoked peers can add requests. Bound each peer's pending reads plus
queued replies to its advertised 64 requests and the torrent to 4,096
read descriptors. Each descriptor holds a peer and a range. The worker
issues one read at a time, in turns of up to four contiguous requests per
connection. A cancellation removes its descriptor immediately except when
that request owns a submitted read. A full 8 MiB payload queue parks upload
reads until a writer returns space. Playback and writes can continue.

When the disk worker is idle, a verified block already in cache can go
straight to the writer. Check peer limits and byte credit first. The writer
still owns cancellation, rejection and byte accounting. A miss or existing
work goes through the normal queue. Only the worker counts a miss and
updates the read-ahead predictor for it, so probing the cache twice cannot
inflate demand. Keep this ordering covered by `test_disk_pipeline` and
`test_unchoke`, including a cached reply queued before a choke.

The disk worker submits the next cache miss before publishing up to 16
staged cache hits to the writers. Only one job owns the file handles.
With caching disabled, combine at most 64 KiB of adjacent requested
ranges for the same peer and piece. Stop at a gap, a peer turn or the
remaining payload budget. Recheck the live requests on completion so
cancellation and changes in upload permission still take effect.

Shared resources use FIFO permits for hashes and batch writes.
Scans also take a scan permit so incoming data retains a verification lane
when two or more are available. Return grants even when cancellation races
handoff. The shared cache adapts upload read-ahead from 16 to 256 KiB as
locality changes. A smaller request caps speculation at 16 times its size.
The predictor tracks interleaved pieces in 16 fixed slots per transfer.
Each 256 KiB range of a large piece can retain its own window. A write
invalidates every resident range of that piece using its per-piece list.

The shared read cache keeps recent and reused windows on separate LRU
lists. A new window starts as recent. Overlap with the served prefix or a
match in a bounded history of evicted ranges promotes it. The history
contains only numeric range keys and write revisions. It never retains
payloads. A revision change invalidates every hint for a piece even if
all of its windows have already been evicted. A
sequential read of the speculative tail counts as a hit without promotion.
The recent budget starts at up to 16 MiB or a quarter of the limit,
whichever is larger, capped at the configured limit. After one turnover it
shrinks toward a quarter of the limit with a 4 MiB floor for larger caches.
If another torrent has already reduced the budget, the first reads of a
new torrent can grow it back to the initial target. These allowances
never add up across owners.
Repeated demand can occupy up to three quarters of the cache. Inactive
windows lose protection after four turnovers. Invalidate cached windows on
writes and clear the owner's windows on recheck and before releasing files.
Run `nim c -r -d:release --mm:atomicArc benchmarks/cache_reuse.nim` to
compare admission and read-ahead on deterministic traces.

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
| Request ownership, wire limits and connection admission | `test_request_management` |
| DHT admissions, metadata rotation and discovery | `test_dht_extensions`, `test_trackerless_pex`, `test_lsd_dispatch`, `test_lsd_interop` |
| Peer transport fallback and ordered control writes | `test_peer_handshakes`, `test_peer_controls`, `test_pacing` |
| Hole punching, relay ownership and crossed SYNs | `test_holepunch_client`, `test_holepunch_ipv6`, `test_holepunch_swarm`, `test_holepunch_scheduler`, `test_holepunch_ordering` |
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
benchmarks/utp_burst --requests 1400 1 0
benchmarks/utp_burst --requests 2800 1 0
benchmarks/utp_burst --requests 0 4 0
benchmarks/utp_burst --requests 0 2 0 256 3
benchmarks/utp_burst --requests 0 1 4
```

The optional arguments set the first loss offset in KiB, the number of
first transmissions to suppress and the receiver clock offset in µs.

Prefix the arguments with `--requests WINDOW_BYTES MIB_PER_WRITER READER_MS`
to simulate 17-byte requests in one direction and 16,397-byte writes in
the other. Each reader pipelines up to nine requests. A zero window argument
leaves the advertised window unchanged. A positive value caps it in bytes.
Choose 1–8 MiB per writer and 0–20 ms of reader delay per 16 KiB. Compare
`cpu_ms`, `elapsed_ms`, `tiny_data` (forward DATA below 150 payload bytes)
and `request_packets` (reverse DATA datagrams). Check `repair_us` and
`other_at_first_pct` for changes in loss recovery and fairness.

For sustained TCP transfers with shared disk budgets, use the same release
binary for capped and uncapped measurements. The default sustained run
transfers 512 MiB at 8 MiB/s. It checks every piece and compares the output
byte for byte. Set `TMPDIR` to an empty scratch directory on the test drive
with room for both copies.

```sh
nim c -d:release --mm:atomicArc --threads:on benchmarks/loopback_transfer.nim
benchmarks/loopback_transfer --sustained
benchmarks/loopback_transfer 512 --sustained --rate-mib=0
benchmarks/loopback_transfer 512 --sustained --rate-mib=0 --cache-mib=0
benchmarks/loopback_transfer 256 --sustained --duplex --rate-mib=0
benchmarks/loopback_transfer 64 --sustained --duplex --rate-mib=8
```

Use the interior sample intervals to compare steady rates. The first
interval can include a startup burst and the final one can be partial.
The 10 ms scheduler timer reports its longest gap. Request samples of
`-1` mean the meter skipped a busy mutex. Cache occupancy covers retained
payload bytes. Use the process's peak RSS to measure total memory.

With `--duplex`, one client starts with even-numbered pieces and the other
with odd-numbered pieces. They exchange the missing halves on one TCP
connection and verify both completed files. Rates combine both directions.
The cap applies to each direction separately. `both_advanced_ticks` counts
intervals with new payload at both ends. During those intervals the meter
counts distinct pieces with outstanding requests on each side.
`simultaneous_pieces_each_way` is the highest observed minimum of those
two counts. Busy locks and work completed between ticks can hide a peak.

To isolate the writer, send a window of 64 ordered blocks through real
loopback streams. The optional last argument pauses the receiving side
for that many milliseconds. CPU time covers both ends and validation.
On macOS and Linux, `peak_rss_bytes` includes process setup. On macOS,
`socket_sends` counts all messages sent by the process.

```sh
nim c -d:release -d:cpsWebTorrent --threads:on --mm:atomicArc -o:/tmp/cps-writer benchmarks/peer_upload.nim
/tmp/cps-writer tcp 64
/tmp/cps-writer utp 64 100
/tmp/cps-writer web 64
```

### Measuring seed utilization

Read `client.uploadScheduling()` under `client.mtx`. It returns a value
snapshot of the most recent decision. Before the first decision the
interval is zero. Keep the distinction between interest and requests.

| Field | Observation |
| --- | --- |
| `interested`, `granted`, `waiting` | Eligible peers at the start of the decision. Granted plus waiting equals interested. |
| `sending`, `pending`, `idle` | Granted peers with completed payload, queued work only or two silent observations. A first silent observation is still in the grace period. |
| `untried`, `returning` | Waiting peers without a sampled grant, and previously sampled waiters that received payload or need a retry after local overload. Peers whose latest grant went silent count only toward `waiting`. |
| `deferred` | Additional peers waiting for queue capacity after a legacy overload. |
| `payloadBytes`, `intervalSeconds` | Completed payload over a monotonic interval, including writes to a peer that has left. |
| `rateLimited`, `queuePressure` | Near the configured cap or waiting for bandwidth during automatic seeding, and local writer or read queue pressure. |
| `target`, `chokes`, `unchokes`, `probing` | Chosen budget, successfully enqueued transitions from this decision and whether a short follow-up is due. |

Track positive transport reports for at most 2,000 endpoints and six
sources per endpoint. Check the current reports at dial time. A PEX
drop removes only the reporting source. A missing flags string leaves
existing evidence intact. Refresh BEP 55 reservations before choosing
the next dial. An exact endpoint can join its introduction while a
ready downloader on another IP can use any spare capacity.

During seeding, prefer potential downloaders to PEX referrals marked
seed-only once trackerless discovery has enough contacts. Keep those
referrals available if other candidates run out. Preserve manual dials,
reserved introductions and metadata scheduling.

Use `nim c -r --mm:atomicArc benchmarks/seed_discovery.nim` to replay
ten minutes of DHT and PEX discovery without a network. Compare the
counts of ordinary connection attempts and immediately admitted live
referrals. With two usable PEX contacts on the same public swarm, each
16, 32 and 64 unclassified attempts without new interest increase the
minimum interval to 1.25, 2.5 and 5 seconds respectively. The ordinary
token buckets continue to apply. An interested peer resets exploration
for that swarm. A manual dial, introduction or recent downloader hint
never waits for the exploration timer.

Run the same loopback driver and compiler flags on both revisions. The
first case puts silent peers first. The second isolates disk queue
admission with eight fixed grants. The third fills the writer queue on a
paced link. The last two exercise optimistic rotation at the cap and
ramp-up on an 8 MiB/s link. No public swarm, user files or gateway
mappings are needed.

```sh
nim c --threads:on --mm:atomicArc -d:release -d:useMalloc -o:/tmp/cps-seed benchmarks/seed_upload.nim
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --repeat 3 --idle 4 0 2
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --seconds 12 --idle 0 --slots 8 --depth 32 --rate-kib 1024
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --seconds 12 --idle 0 --peers 16 --slots 16 --depth 64 --rate-kib 1024 --cap-kib 2048
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --seconds 55 --idle 4 --rate-kib 256 --cap-kib 1024
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --seconds 12 --idle 0 --peers 16 --depth 16 --rate-kib 1024 --cap-kib 8192
```

Each receiver validates unique block IDs and contents. Compare the JSON
records on stdout for verified payload in the measurement window, grants
and first-payload delay per peer. The driver cancels outstanding requests
and drains replies before reconciling all received bytes with the seed's
counter. Short capped runs can include the token bucket's initial burst.
For long simulated runs, `benchmarks/unchoke.nim` measures utilization
against the smaller of receiver demand and link capacity.

Use saturated receivers to measure the cost of seeding separately from
the downloader. Each receiver requests the whole fixture once. Give each
one a slot and leave the upload cap off. The seed reports its own CPU
time and peak RSS. The Python process checks each block and measures
the elapsed time to receive all copies.

```sh
python3 benchmarks/seed_upload.py --bin /tmp/cps-seed --saturate --peers 4 --slots 4 --depth 64 --size-mib 128 --repeat 5
```

### Measuring download scheduling

The controlled swarm driver runs the engine over loopback TCP with
independently delayed, rate-limited FIFO sources. It uses no tracker,
public swarm or saved profile. The downloader hashes and stores every
piece, then compares the finished file byte for byte with the generator.
Use the same driver source, compiler flags and dependencies for both builds.

```sh
nim c --threads:on --mm:atomicArc -d:release -o:/tmp/current-swarm benchmarks/swarm_transfer.nim
python3 benchmarks/swarm_transfer.py --repeat 4 --baseline /tmp/old-swarm /tmp/current-swarm \
  local medium far capped mixed many steady hundred stalled multitail blocked large broadband sustained
python3 benchmarks/swarm_transfer.py --size-mib 128 --repeat 3 --baseline /tmp/old-swarm \
  /tmp/current-swarm steady hundred
```

Omit `--baseline` for one build. With two builds, successive runs alternate
their order. Set `CPS_SWARM_TRACE=1` for queue depth and response samples.
Use `--size-mib` to change the file size without changing the links or piece
length. Each run has a 120-second timeout. Choose sizes that both builds
can finish within that window.
Compare verified MiB/s over the whole transfer, time to finish, CPU time
and extra payload bytes. The middle rate uses the 25% and 75% verification
events and can reflect batch commits. The driver omits that estimate for
windows under 100 ms. The `blocked` case starts with 32 slow peers that
could claim the whole file before a faster seed unchokes. The `steady`
case tests 30 equally rated sources.
The `hundred` case admits 100 peers in waves under the handshake limit.
Loopback cannot establish internet throughput, congestion or packet loss.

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
direct uTP connection.

Nine more cases disable PEX and use a loopback DHT `get_peers` reply.
The requester races a direct dial against a real libtorrent relay. Cases
cover a lost direct SYN, a late CONNECT after direct success, a declined
request, a late CONNECT after inbound success and a competing dial while
the listener is accepting the winning stream. Additional cases exercise
relay EOF, an already yielded outgoing dial, a shared UDP listener and
delayed handshake routing. Each case checks one DHT
handshake, route attribution, slot ownership, payload bytes and cleanup.
All cases use temporary files, disable port mapping and public peer
discovery, and need no public tracker or swarm.
