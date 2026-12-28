# Request capacity on seek

[BEP 10](https://www.bittorrent.org/beps/bep_0010.html) defines the optional `reqq` request queue size and permits repeated extension handshakes. How to prioritize a seek is an engine policy. The client lets outstanding work drain when its request ceiling drops. A seek may displace old work to meet an earlier deadline if a usable source can take replacement work. Strict streaming can preempt additional individual blocks. Ordinary playback retains a share for background work.

The Lean model considers two old pieces occupying both the ordinary and urgent slots. For arbitrary request counts it proves conservation of old requests, no increase above the larger of the old queue and its cap, no new work above the cap, and that every cancellation decision issues some replacement work. An already overfull queue drains without preemption. These are properties of the model. The replay compares specific client observations.

The adapter primes one peer with three or four requests across two two-block pieces via `setStreamingWindow`. It applies a second encoded extension handshake, changes source or disk eligibility and seeks to the third piece via `setPlaybackWindow` or `setStreamingWindow`. It counts actual queued REQUEST and CANCEL messages, pending ownership and the first piece with a deadline. `reader-wait` simulates a parked reader. `slow` uses recorded deliveries to put the estimated queue beyond the two-second streaming horizon. The disk fixture fills counters without starting a worker. There are no sockets, live clocks to compare, racing peers or throughput benchmarks.

## Baseline at 859156f

Forward and reverse replay found **20 differing observations among 93 distinct traces**. In each, the deadline moved correctly but the client cancelled one or two requests and issued none.

- `fill-3 reqq-1 ready seek-playback` should keep three pending. One CANCEL left two. Four traces exposed the reduced ceiling alone across both modes.
- `fill-4 reqq-4 disk-full seek-playback` should keep four pending. Two CANCELs left two. Eight ordinary playback traces had either full disk queues or a draining peer.
- `fill-3 reqq-3 reader-wait seek-streaming` should keep three pending. One CANCEL left two. Eight strict streaming traces had either a parked reader or a long estimated queue.

`client.nim:3981–4017` reclaimed a whole piece before the later dispatch checks. Playback could select a peer with zero capacity. Streaming used a looser test than `private/streaming.nim.inc:169–200`. The client could waste in-flight work during a real seek without bringing the next deadline any closer.

## Local correction

`makePlaybackRoom` checks the current request ceiling and command channel for ordinary playback and uses the streaming scheduler's own source selection for strict seeks. `python3 formal/check.py Pipeline --repeat` found **0 differences across 93 cases** in either order. The Nim regression also restores capacity and verifies that a subsequent seek issues replacement requests.
