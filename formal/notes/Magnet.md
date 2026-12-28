# A private magnet loses a tracker-confirmed candidate

The transfer has a single tracker and a single wire swarm. No candidate has
started dialing. A and B have the same IP but different ports. Only their
presence in the pending queue matters. Each should occur at most once.
For a public torrent all three sources are permitted. For a newly private
one, the tracker must have reported that exact endpoint. This is the
[engine's documented transition policy](../../docs/development.md#invariants).
Retaining a confirmed endpoint is a **progress** property. Discarding an
unconfirmed one is a separate property.

The Lean specification queries a set of evidence. It knows nothing about
the heap, source promotion, or the time at which privacy becomes known.
It proves stability under arbitrary permutations, and equivalence to
tracker membership for every private history. It enumerates up to three
reports from three sources on two endpoints, resolving metadata at each
possible cut. The Nim probe feeds the real candidate queue, negotiates
metadata with one in-memory peer and delivers the requested BEP 9 reply
through the client event handler. It never dials a peer.

| Trace | Expected AB | Observed AB |
|---|---|---|
| `dhtA trackerA private` | 10 | 00 |
| `pexA trackerA private` | 10 | 00 |
| `trackerA dhtA private` | 10 | 10 |
| `dhtA private trackerA` | 10 | 10 |
| `dhtA trackerB private` | 01 | 01 |
| `dhtA trackerA public` | 10 | 10 |

At engine `859156f`, **80 of 1,970** histories differ. All differences
lose a confirmed endpoint. None retains an unconfirmed endpoint in private
mode. Identical results with the lockfile dependencies and local checkouts.

[queuePeerIfNeeded](../../src/cps/bittorrent/client.nim) used to remember
tracker confirmation for certain explicit and cached hints. A DHT or PEX
entry kept its old source. `applyPrivateProtocolGating` then removed it.
A busy transfer can leave these candidates pending until
metadata arrives, delaying the next opportunity to dial until a fresh
tracker response.

The client now records tracker evidence for the same endpoint and swarm
until metadata arrives or the candidate is removed. Public peers retain
their discovery source. On a private transition a discovery-only session
closes and a confirmed address can be dialed through the tracker.
**All 1,970 traces match in both orders**. The
[Nim tests](../../tests/bittorrent/test_peer_controls.nim) also check
active peers, manual reprioritization, hybrid routes and eviction.
The model excludes switching trackers, live socket timing and evictions.
