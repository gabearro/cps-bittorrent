# Exchange

[BEP 11](https://www.bittorrent.org/beps/bep_0011.html#protocol-extension) describes the peer being recommended. The seed bit covers full availability and explicit upload-only mode. The encryption preference bit conveys the remote handshake's `e` value. The local transfer state and local connection preferences should change neither fact.

The model follows one connected endpoint as seen by one PEX recipient. It proves the meaning of the two low bits across transports and directions, that the next permitted update gives the recipient the current view, and that sending blocks another update for a full minute. The client chooses to refresh changed flags at the next opportunity, consistent with `tests/bittorrent/test_pex_utp_flag.nim`. BEP 11 permits batching and transient elision. The model assumes this project's immediate first useful message and does not require that policy of other clients.

## Experiment

Run `python3 formal/check.py Exchange --repeat`. The repaired client matched all **168 cases** in both orders. At baseline `859156f`, 120 matched and 48 differed. The examples below show the baseline observations.

| Input | Expected | Observed |
| --- | --- | --- |
| `down plain tcp4 in e0 all @0` | `4:6881+2` | `4:6881+0` |
| `down plain tcp4 out e1 partial @0` | `4:6881+17` | `4:6881+16` |
| `down prefer tcp4 out e0 partial @0` | `4:6881+16` | `4:6881+17` |
| `down plain tcp4 out e0 partial @0 finish @59 @60 leave @120` | `4:6881+16 none 4:6881+18 4:6881-` | `4:6881+16 none none 4:6881-` |

* In 32 traces a complete remote peer looked like a downloader when we were downloading. `src/cps/bittorrent/client.nim:8724–8734` used the local seed eviction timestamp, set only while seeding at lines 2535–2538. This can incorrectly prioritize more seeds when recipients want downloaders. Full bitfields, FAST HAVE_ALL and the final HAVE all reproduced this.
* In 16 traces our local preference determined another peer's advertised preference. The same function used local transport policy while `src/cps/bittorrent/extensions.nim:130–191` ignored the explicit remote `e` field. Both incorrect assertions and missed assertions were observed.

The fix uses the maintained peer piece count or an explicit upload-only declaration. The remote `e` preference survives unrelated incremental handshakes and can be cleared explicitly. The regression in `tests/bittorrent/test_pex_utp_flag.nim` inspects the resulting IPv6 flag bytes and an unchanged IPv4 endpoint.

## Scope

The adapter drives `decodeExtHandshake`, `handlePeerEvent` and `runPexUpdate`, then decodes frames from the receiving peer's command queue. It uses a two-piece public torrent, fixed addresses, synthetic connection states and a monotonic test clock. `e0` and `e1` are explicit remote indications, `@N` polls at second N, `+N` gives the decimal flags and `-` marks a withdrawal. The controls include inbound TCP listen-port withdrawal, uTP, both address families, partial seed updates and disconnects. No transport negotiation, sockets, payload files or rendezvous messages are involved.
