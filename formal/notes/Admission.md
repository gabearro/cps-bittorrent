# Finding metadata peers

Before a magnet has its info dictionary, either wire identity of a hybrid
can supply it. The [Lean model](../Swarm/Admission.lean) treats the
per-address limit and the overall connection cap as simultaneous
constraints. It asks which actions make progress, without choosing an
ordering for the peer heap. It proves that a dial is chosen exactly when
there is both capacity and a free host, that a rotation can make a dial
possible, and that no second retirement occurs during a handoff.

These are local scheduling policies. Handshakes and closing streams still
own their address. A stale connection can yield after the extension
handshake grace period, provided no peer is serving metadata and no other
handoff is in progress. A free route can be used even during that wait.

The [probe](../probes/Admission.nim) exercises one or two connections,
a full cap or one spare slot, and eight queues in single, dual and
mixed-swarm configurations. A letter names an IP, with a different
port for its new offer. A serving peer has a real metadata request
pending. The probe observes the referral consumed by `nextPeer` and the
number of streams closed by `nextDial`. It polls a second time before
dispatching any disconnects. It does not open a socket. `busy-IP` records
the selection of an IP that the subsequent `addPeer` check would refuse.
The model excludes backoff, fixed-budget discovery probes, simultaneous
rendezvous reservations and actual network outcomes.

## Baseline at 859156f

Of 1,440 cases, 497 differed. In 375 a dial consumed a busy IP, sometimes
after a retirement. In 21 two successive polls retired two peers for one
opening. In the remaining 101 the scheduler retired a peer unnecessarily,
missed a useful retirement or waited despite a free route.

For example, `dual 2 staleA offerA poll` retired A and then used its IP
before the disconnect event. The correct sequence is `retire wait`.
In `single 2 tryingA offerA poll` no address is free yet.

## Replay

`preferredMetadataDial` counts owners through disconnect, scans for a
usable candidate and preserves the busy referral in the queue. It shares
host accounting with [piece-layer acquisition](Hybrid.md). The ordinary
transfer and seeding paths do not pay for this scan.

`python3 formal/check.py Admission Hybrid --repeat` passed all 1,888
cases in both orders. The `metadataHandoff` regression in
[`test_metadata_scheduler.nim`](../../tests/bittorrent/test_metadata_scheduler.nim)
also delivers the final disconnect and checks the formerly blocked port.
