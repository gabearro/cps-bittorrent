# uTP byte delivery and flow control

The [Lean model](../Swarm/Transport.lean) asks which contiguous prefix a
reader can see, which packets the receiver can acknowledge, and which
window advertisement was emitted last. It uses absolute indices and a
set of received packets. Only the observations use wrapping sequence
numbers. Lean proves prefix monotonicity, uniqueness for distinct slots,
conservation of flight bytes and independence of the latest report from
delivery order.

The [probe](../probes/Transport.nim) exchanges actual encoded datagrams.
For opening races it intercepts the manager's outgoing datagram boundary,
accepts a stream and calls its writer. All endpoints are in memory.
Window traces stamp ordered reports with distinct send times so a
replay of A2 always carries the same timestamp.

At `859156f`, **23 of 1,240 histories differed**. The unchanged traces
match after the fixes in both orders. These are two defects.

| Trace | Expected | Before |
|---|---|---|
| `open WRITE RESYN D1` | Read one byte and credit one byte | Read nothing and credit one byte |
| `window 1 750,750 D1 D2 A2 A1` | No free receive space | 750 bytes free |
| `window 1 750,750 D1 D2 READ A3 A2` | 1,500 bytes free | Zero bytes free |

In 11 histories the first STATE was lost and the accepting side wrote
before the repeated SYN. [dispatchPacket](../../src/cps/bittorrent/utp_stream.nim)
answered the retry using the next send sequence. The initiator treated
earlier DATA as already delivered. [processIncoming](../../src/cps/bittorrent/utp.nim)
now repeats the original stream start without moving the writer's cursor.
An ordinary BitTorrent responder that waits for the caller's handshake
does not write this early. The probe demonstrates the defect in the
transport API and makes no estimate of its frequency in swarms.

In 12 histories a delayed STATE replaced a newer pause or reopening.
The sender now checks the cumulative ACK against the live flight.
At the same ACK it uses modular timestamp order while the sender clock
is fresh. This leaves selective loss evidence and byte accounting
independent of window freshness. Equal timestamps cannot order two
different snapshots. After ten seconds without a current window the
same-ACK timestamp comparison expires to tolerate clock changes.

[BEP 29](https://www.bittorrent.org/beps/bep_0029.html) defines sequence
consumption, acknowledgment and receive credit. The freshness rule is
an engine policy. The [Nim tests](../../tests/bittorrent/test_utp.nim)
also exercise both timestamp and sequence wrap. These bounded traces
exclude long stalls, real packet timings and overall throughput.
