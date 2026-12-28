# Rendezvous

[BEP 55](https://www.bittorrent.org/beps/bep_0055.html) defines RENDEZVOUS,
CONNECT and ERROR. A refusal echoes the requested endpoint. The 1.5-second
slot, 30-second initial retry delay, 90-second minimum after a matched
refusal, and connection accounting are [client policy](../../README.md#port-mapping-and-hole-punching).
The model separates reading a negotiated reply from acting on it. A relay
that closes or withdraws support after answering cannot undo that answer.
Only a matching CONNECT and a successful uTP greeting earn introduction
credit. A new connection at the relay's old address gets no credit.

The Lean proofs cover arbitrary model histories. Refusals and matched
CONNECTs together cannot exceed requests. After committing a refusal, no
sequence shorter than 90 seconds can request that relay and target again.
The model covers one public swarm, one relay, one target, a first retry
and one winning transport. It omits network delivery, other routes and
increasing penalties for repeated failures.

The probe uses a real extension handshake and peer reader on memory streams.
`ask` submits a PEX hint to `processPexPeers` and runs `scheduleHolepunches`.
`dht` injects an outbound dial at `raceIntroduction`. `syn` admits an incoming
uTP stream through `handleIncomingPeer`. Incoming greetings use the real reader.
Outbound transport outcomes are injected. `drain` dispatches buffered events
in order via `handlePeerEvent`. `laterN` advances the scheduler alone by N seconds.
`wire` counts outbound RENDEZVOUS frames at the memory stream. No sockets open.

## Baseline at 859156f

Of 197 traces, 28 differed in both replay orders, all from one lost refusal.
The smallest example, `ask decline eof drain`, recorded zero refusals instead
of one. In `ask decline eof drain reopen later45 ask`, the writer emitted two
requests and renewed the reservation. The expected result was one request with
no outstanding reservation. A BEP 10 withdrawal and re-enable had the same
effect. Dispatching the refusal before EOF or withdrawal preserved the cooldown.

The reader saves the negotiated ID and time in `peer.nim:1466–1484`. While
the client is busy, the reader can reach EOF or decode a withdrawal before
the client handles the refusal. In `client.nim:5375–5380` and `5920–5925`
those events go to `matchFinalConnect`, which discarded ERROR at line 5311.
That skipped the matched refusal handling at lines 4897–4904, leaving only
the original 30-second delay. A fresh advertisement could then cause an
early request and the session statistics understated declines.

## Local fix and replay

`matchFinalHolepunch` now sends a negotiated ERROR through the same
`matchRelayRefusal` check as a live reply. It verifies the relay connection,
swarm, target and receive window before recording one refusal and releasing
the slot. The final-message path cannot dial or forward a request.

`python3 formal/check.py Rendezvous --repeat` passed all 197 traces in
both orders after the change. The four traces with an extra outgoing frame
at 45 seconds now emit just one. A new hint at 95 seconds still permits a
retry. The `bufferedDeclines` regression in
[`test_holepunch_scheduler.nim`](../../tests/bittorrent/test_holepunch_scheduler.nim)
failed on the original code and passes with the fix.
