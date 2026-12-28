# Hybrid

[BEP 52 peer messages](https://www.bittorrent.org/beps/bep_0052.html#peer-messages)
describe piece layer requests and the
[upgrade path](https://www.bittorrent.org/beps/bep_0052.html#upgrade-path)
allows hybrids to participate in both swarms. This model covers the
[client's hybrid magnet support](../../README.md#magnets-hybrid-torrents-and-shared-services)
after obtaining the info dictionary and before completing the piece layers.
Choosing a v2 referral, limiting peers per IP, and waiting for a handoff
are local scheduling policies.

The Lean proofs show that every selected referral has a free IP and a
free slot. A queued v2 route takes priority when no peer can serve layers.
Once a retirement is pending, any sequence of model events before a drain
leaves the set of closing peers unchanged. A retirement observation counts
closures without requiring a specific victim among interchangeable peers.

The probe feeds the existing [hybrid fixture](../../tests/bittorrent/v2_fixture.nim)
to `receiveMetainfo`. It treats both identities and the layer as opaque.
`primary1` starts with a dual magnet, `primary2` with its v2 identity alone.
Letters name hosts. A referral uses another port unless marked `alias`.
`trying` is a handshake, `legacy` a connected v1 peer, `ready` a v2 source
and `closing` a stream awaiting disconnect processing. `finish` completes a
legacy handshake. `poll` calls `nextDial` and consumes the selected route via
`nextPeer`. `drain` dispatches disconnects through `handlePeerEvent`.
Observations include queued referrals, closing streams and actual outgoing
layer requests. The traces stop at selection of a usable dial. They omit
network I/O, dial outcomes, peer cooldowns and delivery of the layer.

## Baseline at 859156f

Of 448 traces, 144 differed in both replay orders, evenly split across
the two primary identities. Grouping by the first differing action gives
three effects in `client.nim:6448–6511`.

| Traces | Example | Observed | Expected |
|---:|---|---|---|
| 104 | `primary1 2 tryingA v2A poll` | Consumed v2A | Keep the referral queued until A is free |
| 32 | `primary1 2 legacyB legacyC v2A poll poll` | Closed two peers | Close one and wait for disconnect processing |
| 8 | `primary1 2 legacyA v2A v2C poll` | Closed A | Select v2C in the free slot |

The old scheduler looked only at active peers and returned the heap head
immediately if a v2 source was serving requests. Handshakes and closing
streams still count toward the IP limit in `addPeer` at lines 2447–2458.
`connectLoop` pops the referral before admission at lines 6642–6647.
A same-IP rejection then loses a possible layer source until rediscovery.
Two scheduler wakeups before a disconnect event can also retire two peers
for one opening. The probe observes the pop and retirement directly.
Subsequent rejection follows from the admission check.

## Local fix and replay

`preferredMetadataDial` now counts all owners of an IP, retains blocked
referrals and prefers an immediately usable v2 route. If a replacement
is necessary it waits for the current handoff to finish. A usable source
restores ordinary priority among free hosts. [Admission](Admission.md)
checks the same handoff before the info dictionary arrives.

`python3 formal/check.py Hybrid --repeat` passed all 448 traces in both
orders. The `layerSlotHandoff` regression in
[`test_v2_client.nim`](../../tests/bittorrent/test_v2_client.nim)
failed on the original selection and passed after the change, alongside
the existing scarce metadata and layer slot tests.
