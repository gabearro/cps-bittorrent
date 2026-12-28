# Ordinary peer dials

The [client's peer policy](../../README.md#peer-controls-and-distribution)
counts in-progress handshakes toward the connection cap. It also limits
concurrent attempts to one per IP. A public address can have several
listening ports. Two representations of one address and port are the same
endpoint, while a different port on that address can still be useful.
Concurrent limits, fallback selection and cooldowns are local policy.

The [model](../Swarm/DialQueue.lean) asks whether another offered port
starts **after** a transient owner fails or a closing stream releases its
slot. It checks which endpoints start each turn, ignoring order within a
turn. It permits unrelated hosts to start during the wait and allows an
exact target to join its reserved introduction. Lean proves that an offer
on an occupied host survives arbitrary candidate considerations and that
the number of live and reserved slots stays within the starting budget.
The retention proof excludes policy changes and pressure evictions.
An established working peer creates no obligation to retain another port.

## Experiment

The [adapter](../probes/DialQueue.nim) starts the real `connectLoop` on a
small public torrent. A local `run(PeerConn)` records transport starts
after `addPeer` admits them. No sockets open. One batch uses a fixed
monotonic time. The probe delivers peer events under the client mutex
and drains ready work without sleeping. It checks that the worker waits,
the queue and key index agree in size and neither exceeds 200 entries.

- `batch` offers the first port. `trying` starts with its handshake
  pending. `closing` starts after its stream has closed. `drop` delivers
  its disconnect. `next` and `mapped` advertise a second port on that IP
  in IPv4 and IPv4-mapped IPv6 form. `same` repeats the original endpoint.
- `cache` and `pair` round-trip one or both ports in a temporary contact
  file through `writePeerHistory` and `restorePeerHistory`. The contribution
  counts are synthetic. They demonstrate that the engine considered the
  record current, with no claim about present-day reachability.
- `three` and `four` set prior failures. A fifth failed handshake triggers
  IP-wide backoff. An empty established session cools down only its own
  endpoint. Controls also cover forgetting a cached peer, an independent
  tracker confirmation, an IP ban, a manual offer at capacity, and an
  active or expired rendezvous reservation.

## Baseline at 859156f

Of 228 schedules, 128 differed in both replay orders, 64 in each mode.
Every difference was a missing start of the other port after release.

| Input | Expected | Observed |
|---|---|---|
| `seed 3 pair poll drop poll` | `first/other` | `first/-` |
| `download 2 trying next poll drop poll` | `-/other` | `-/-` |
| `download 2 batch mapped free poll drop poll` | `first+free/other` | `first+free/-` |
| `download 1 batch next poll drop poll` | `first/other` | `first/other` |

With spare capacity, `client.nim:6642–6647` removed the second port before
the IP check at lines 2447–2458 rejected it. The failure of the first
port freed the address but left no second offer to schedule. A cached
second port remained in contact history. Only its opportunity to start
in the current queue disappeared. With a single slot the second offer
was never consumed early, so it started after release.

## Fix and replay

The dial loop restores the same heap entry only on a transient IP conflict.
It preserves priority and swarm evidence and skips those hosts for the
remainder of that pass. A retry still passes every admission check. At
capacity, an unoccupied IP can displace a redundant automatic port on a
transient host. A full heap with distinct IPs only needs this check once
until an insertion changes its membership.

`python3 formal/check.py DialQueue --repeat` passed all 228 schedules in
both orders. [Conventional tests](../../tests/bittorrent/test_peer_queue_filtering.nim)
also exercise a full heap of ports on one address, a changed roster,
independent seed dial budgets and alternate swarm evidence.

In a local release build, 1,000 additional distinct offers to a full heap
of 200 distinct IPs took 0.330–0.337 ms of CPU time after the fix and
0.324–0.339 ms at baseline. These are warmed medians over ten batches per
run, interleaving the two builds, with 48 owners and either zero or twelve
handshakes in progress. This measures queue admission only.
