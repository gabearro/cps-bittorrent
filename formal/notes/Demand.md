# Useful requests after a change of peers

The [Lean model](../Swarm/Demand.lean) asks which blocks can be fetched.
Each peer can serve the entire tiny file. No deadlines, racing, disk
pressure, pauses or bandwidth limits compete with it. A block needs one
owner exactly when at least one peer both offers it and permits requests
for it. The model proves this for any number of sources and proves that
losing a connection removes only its own contribution. An Allowed Fast
grant alone does not establish that the remote has a piece.

The [probe](../probes/Demand.nim) exercises two connected peers and
three one-block pieces. The mask for each peer uses bit zero for piece
zero. The 22 tapes cover unchokes in both orders, ordinary choke,
disconnect, HAVE, withdrawal, and explicit Allowed Fast grants while
choked. The fast cases avoid introducing a new choke with a pending
request, which has a different [reply obligation](Blocks.md).

For `standby` the real client starts in discovery-only mode. The test
checks for no premature block ownership, observes the number of sources
that can supply data, and wakes the client. `run` exercises immediate
refill. The result gives owners per piece, whether the scheduler can yield,
and the count of ready peers. The probe checks the peer request lists,
block reservations and race tracker together, leaving the choice among
equivalent owners unconstrained.

All **2,816** cases matched on engine `859156f` in both orders. This is a
control for the request ownership changes. It does not imply optimal
throughput or that every available peer should receive work. Two peers
can legitimately offer the same last block, and assigning it twice
would contradict the configuration of this test.
