# Upload grants and pending requests

At engine `859156f`, **20 of 434** traces differed in both replay orders. All 20 exposed the same stale request. The 320 demand and rotation cases matched. After the local fix, **all 434 matched** in both orders with unchanged expectations.

## Reproduction

Run `python3 formal/check.py Uploads --trace 'seed fast A+ tick B+ n0 tick B-'` from the repository root.

A and B compete for one fixed round-robin slot. A expresses interest and gets the first regular turn. B then expresses interest. A requests one verified ordinary block just before the second turn goes to B. B loses interest before A's disk work drains. A immediately gets its slot back. No one requested this block a second time.

| Trace ending after `seed fast A+ tick B+` | Expected reply to A | Original engine |
| --- | --- | --- |
| `n0 tick` | `Rn0` | `Rn0` |
| `n0 tick B-` | `Rn0` | `Pn0` |
| `n0 submit tick Bx` | `Rn0` | `Pn0` |
| `f0 tick B-` | `Pf0` | `Pf0` |
| `n0 f0 tick B-` | `Pf0,Rn0` | `Pf0,Pn0` |

`n` and `f` name an ordinary piece and an advertised Allowed Fast piece. The suffix is the byte offset. `!` cancels a request, `x` disconnects a peer and `submit` starts the head read without delivering it. `R` is REJECT REQUEST and `P` is PIECE. The observed schedule `A,A,A,B,A` and A's command sequence `UCU` (UNCHOKE, CHOKE, UNCHOKE) agree with the model in the failing cases.

[BEP 6](https://www.bittorrent.org/beps/bep_0006.html#reject-request) requires rejection of ordinary pending requests on choke, with an exception for Allowed Fast. Twelve differences violate that requirement. The eight legacy cases exercise the [BEP 3 recommendation](https://www.bittorrent.org/beps/bep_0003.html#peer-protocol) to discard work still queued at choke. Legacy refusals produce no explicit reply. The effect occurs during both downloading and seeding and can waste uplink capacity after the remote schedules a replacement.

At `859156f`, `client.nim:2629–2640` changed grant state without retiring pending reads. The scheduler revoked the grant in `private/upload_slots.nim.inc:376`. A withdrawal of interest or disconnect could refill it immediately in `client.nim:5652,1339`. When the read completed, `private/client_disk.nim.inc:30–43` checked only the current grant. A busy disk or a full writer budget can delay an upload across both transitions.

The fix calls [chokeReads](../../src/cps/bittorrent/private/disk.nim.inc#L175) after [queueChoke](../../src/cps/bittorrent/client.nim) successfully enqueues CHOKE. It retires ordinary disk work for that connection and rejects each live FAST request once. An active read retains its place until completion. Allowed Fast reads retain their order. A block committed to the writer before CHOKE remains the writer's responsibility. The [Nim regression](../../tests/bittorrent/test_unchoke.nim#L36) also exercises cancellation before CHOKE and a new request for the same range after UNCHOKE.

## Scope

Lean proves per-block accounting with multiplicity after arbitrary histories, bounded pending work, persistence of refusal across new grants, and one regular turn per continuously eligible peer in a stable rotation. The [slot policy](../../README.md#upload-slots) is local. The model accepts any ranking for ordinary slot counts. `slots` reports interested/granted/waiting at each prefix after provisional offers expire. `rotate` measures distinct recipients and the range of grant counts, allowing arbitrary optimistic recipients. The request-window cases exercise the [64-request local limit](../../docs/development.md#scheduling-and-disk-pressure), including cancellation and an attempt above the advertised window.

The adapter drives `handlePeerEvent`, `refreshUnchokes`, `issueReads` and `drainDisk` on synthetic connections and a temporary file. It holds the client lock to choose when queued disk work can finish. It checks enqueued controls in order and compares replies by block, allowing different reply orders. No PIECE has reached the writer before the contested CHOKE. The replay does not test network timing, already buffered replies, physical delivery, score quality or long-term rate adaptation.
