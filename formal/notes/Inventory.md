# Availability across metadata installation

What a peer said about a piece should have the same meaning on either
side of metadata arrival. Each source contributes at most one copy and
disconnecting it must leave the other sources' counts intact. With a
normal download and no requests in flight, interest should reflect the
intersection of its offers and the missing pieces. See the peer protocol
in [BEP 3](https://www.bittorrent.org/beps/bep_0003.html),
[BEP 6](https://www.bittorrent.org/beps/bep_0006.html) availability
shortcuts and [BEP 54](https://www.bittorrent.org/beps/bep_0054.html)
withdrawals.

The [model](../Swarm/Inventory.lean) looks up the latest applicable
claim for each piece. It proves that a withdrawal makes that piece
unavailable, that copy counts are bounded by the number of sources and
that a closed source contributes nothing. It does not encode bitfields,
track changes to cached counts or process a metadata transition.

The [adapter](../probes/Inventory.nim) uses two synthetic peers, the
client's normal event handler, metadata installation and tiny payloads
in a temporary folder. A nine-piece layout crosses a bitfield byte
boundary. The local payload is absent, valid only at the two ends,
or fully verified. `edges Aall Bedges ready A-8` tests a full source,
a second source holding the endpoints, and a withdrawal on the first
source after install. Results give the nine live copy counts and each
source's piece count and interest status. A departed source reports
zero and false.

All **3,102 traces matched** on `859156f` in both replay orders.
No correction was needed for these cases. This covers reported
availability in a serialized event loop with both sources choking.
It does not estimate swarm-wide availability, model pending data
requests or verify transport delivery.
