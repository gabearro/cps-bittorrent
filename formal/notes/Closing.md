# Opening a stream while the writer closes

The [model](../Swarm/Closing.lean) treats an orderly close as a promise
to finish sending completed writes. A repeated opening from the same
attempt should have a single accept, even if the application has closed
its writer by the time the retry arrives. A genuinely new attempt can
reuse a connection ID after close.

Lean proves that repeating an admitted attempt adds no admissions, that
an end marker can expose EOF only after all promised bytes, and that
missing any one of them keeps the obligation open. These are local
stream semantics within the existing close budget. The generation of
cases varies the delivery order, receipt of FIN, missing bytes, number
of writes, connection ID and sequence wrap, and whether retries occur
before or after close. The [adapter](../probes/Closing.nim) calls the
real stream writer and close path, intercepts the outbound datagrams,
then drives the dialer and returns its ACKs to the manager.

## What differed

Run `python3 formal/check.py Closing --repeat`. Of 176 histories against
`859156f`, 114 differed in both orders. The [opening fix](Transport.md)
alone removed the 34 differences in which the writer was still active.
The remaining 80 retries went to the accept queue a second time and
displaced the retained flight. Acknowledgments for the previous writer
were then routed to the replacement stream.

In `1 1 after FIN` the responder accepts one SYN, writes byte 1 and
closes. The dialer loses the first STATE, repeats the SYN, and receives
only the final marker. The old manager admitted a second stream and
gave up its obligation to retransmit byte 1. The corrected manager keeps
one admission and the missing byte pending. A real UDP
[loopback regression](../../tests/bittorrent/test_utp_stream.nim) also
waits for the repair, checks its contents and closes the stream. Against
the original engine, the retry created a second active connection. The
corrected engine kept the active count at zero, recovered the word
`final` and delivered EOF. All 176 model histories then matched in both
orders.

The [manager](../../src/cps/bittorrent/utp_stream.nim) now lets a retained
[socket](../../src/cps/bittorrent/utp.nim) answer a retry using its
original send cursor. During close, the opening sequence and timestamp
must both match at the same endpoint and ID. This client preserves its
SYN timestamp on retransmission. An implementation that rewrites it is
indistinguishable from an immediate reconnect on that tuple. A changed
timestamp or sequence remains a fresh attempt. No additional stream,
deadline extension or increase in the close budget is involved.

These cases assume a listener with capacity to retain the final flight,
no prior inbound application payload, no shutdown and an unexpired route.
They exclude abortive close, retention exhaustion and prolonged loss.
