# BitTorrent behavior checks

These are executable specifications of what a client should do. Each
[Lean model](Swarm) starts from a protocol rule or an explicit local
policy. For example, a peer referral should remain usable until the old
connection releases its address. That property does not depend on how
the client orders its peer heap.

Lean proves properties of those specifications. The [Nim probes](probes)
then test whether the actual engine behaves that way for a finite set
of histories. A passing run establishes agreement on those observations.
It cannot establish correctness of the whole Nim program.

## Run

Follow the [engine setup](../README.md#install). Install Python 3 and
the Lean version in [lean-toolchain](lean-toolchain), including Lake.
With Elan installed, the corresponding command is
`elan toolchain install leanprover/lean4:v4.35.0`. The models use only
the bundled libraries. From the engine root run

```sh
nimble testContracts -y
python3 formal/check.py Admission Hybrid --repeat
python3 formal/check.py Resume --trace '1:a+b 0=a 1=x cold@1:0=x,1=b'
python3 formal/check.py --repeat --json /tmp/engine-replay.json
```

The Nimble task runs all models in both orders. The Python entry point
also accepts `--mm arc`, `--mm orc` or `--mm atomicArc` (default),
`--limit N` to print up to N examples per model, and `--against PATH`
to compile the same probes against another configured engine checkout.
One way to reproduce the original observations from this tree is

```sh
work=$(mktemp -d)
git archive 859156f5584504f146a60aea51eec77a13f8e551 | tar -xf - -C "$work"
(cd "$work" && nimble install -d -y && nimble setup -y)
python3 formal/check.py --against "$work" --repeat --json "$work/before.json"
```

Use a parent without sibling CPS libraries to exercise the locked
dependencies. The older engine is expected to return status 1. Status 0
means every selected observation agreed. Status 2 indicates setup,
proof, build or execution failure, including inconsistent replay.
The JSON contains case counts and every differing trace with its
expected and observed result. Compare `contract_sha256` for each suite
across runs to check that the model, probe, ordered inputs and expected
outputs were identical. The sample list is ordered by trace text
length. It makes no claim that these are globally minimal examples.

## Results

The baseline is engine `859156f`. Counts refer to distinct inputs within
each suite. Reverse replay is a cross-check and does not double them.
Many rows share a cause. Several suites check product policy alongside
protocol rules. Follow a link for the assumptions, an example, the
correction where applicable and the limits of each fixture.

| Model | What the probe observes | Cases | Baseline differences |
|---|---|---:|---:|
| [Admission](notes/Admission.md) | Metadata dials, occupied addresses and handoffs | 1,440 | 497 |
| [Bandwidth](notes/Bandwidth.md) | Global and local limits changing during a grant | 2,688 | 224 |
| [Blocks](notes/Blocks.md) | Chokes, cancellations, racing requests and HTTP ownership | 222 | 25 |
| [Bootstrap](notes/Bootstrap.md) | Requests across metadata arrival | 204 | 60 |
| [Closing](notes/Closing.md) | Final uTP writes, lost opening replies and connection ID reuse | 176 | 114 |
| [Demand](notes/Demand.md) | Useful blocks, eligible peers and waking from standby | 2,816 | 0 |
| [DialQueue](notes/DialQueue.md) | Fallback ports during a pending dial or disconnect | 228 | 128 |
| [Discovery](notes/Discovery.md) | DHT response eligibility and nearest contacts | 212 | 64 |
| [Exchange](notes/Exchange.md) | Peer exchange flags, updates and pacing | 168 | 48 |
| [Hybrid](notes/Hybrid.md) | Access to v2 sources for missing piece layers | 448 | 144 |
| [Inventory](notes/Inventory.md) | Peer claims across metadata installation | 3,102 | 0 |
| [Magnet](notes/Magnet.md) | Tracker referrals when a magnet resolves as private | 1,970 | 80 |
| [Pipeline](notes/Pipeline.md) | Preserving useful requests during playback seeks | 93 | 20 |
| [Promotion](notes/Promotion.md) | File and fragment changes while restoring skipped files | 196 | 46 |
| [Rendezvous](notes/Rendezvous.md) | Refused introductions, delayed events and retries | 197 | 28 |
| [Resources](notes/Resources.md) | Disk worker admission, ordering and release | 756 | 0 |
| [Resume](notes/Resume.md) | Consistency of verified data across file changes | 627 | 24 |
| [Selection](notes/Selection.md) | File selection changes and queued availability messages | 676 | 41 |
| [Sessions](notes/Sessions.md) | Completion announcements after loss and recovery | 516 | 68 |
| [Trackers](notes/Trackers.md) | Tier precedence, retry timing and scrape freshness | 893 | 47 |
| [Transport](notes/Transport.md) | uTP early data, ACK ordering and receive windows | 1,240 | 23 |
| [Uploads](notes/Uploads.md) | Choking during disk reads, grants and rotation | 434 | 20 |
| [WebSeeds](notes/WebSeeds.md) | Byte ranges, file boundaries and HTTP seed requests | 267 | 4 |
| [WebTorrent](notes/WebTorrent.md) | WebSocket announcements, completion and shutdown | 760 | 72 |
| **Total** | **24 models** | **20,329** | **1,777** |

After the fixes, all 20,329 cases matched in both replay orders. All 24
contract fingerprints matched the baseline. The 1,777 differences are
failing histories, and several histories can exercise the same bug.

Two representative failures illustrate why the checks cover event order.

- A recheck read a correct first piece, the file changed, and a later
  read found a correct second piece. The client reported completion even
  though both pieces were never correct at the same time. The corrected
  scan retries once if the file observations change and fails if the
  retry is still unstable. Filesystem timestamps have finite resolution.
- A relay declined a request, then disconnected before the handler
  processed the refusal. The client retried early. The fix preserves
  evidence from that connection while excluding stale generations.

The companion Swell tests in `tests/formal` cover per-transfer peer
limits, stalled download handoffs, temporary pauses and seeding goals.
The engine can be tested independently of Swell.

## How to add a model

1. State the expected observation and assumptions in `notes/Name.md`.
   Distinguish requirements from optional scheduling choices. Leave
   legitimate ties and unspecified timing unconstrained.
2. In `Swarm/Name.lean`, prove an invariant in namespace `Swarm.Name`.
   Export `def cases : List (String × String)`. Each pair contains a
   unique readable event trace and its expected observation. Use
   nonempty single-line strings without tabs. Include both positive and
   negative controls, and prefixes that identify the first divergence.
3. Implement `probes/Name.nim`. Read one trace per line from stdin and
   write one observation per line to stdout. Drive production entry
   points, extract actual state or messages, and isolate all fixtures.
   Never access the real library, application settings or public swarms.
4. Replay the same cases before and after a correction. Add a focused
   Nim regression so ordinary CI covers the bug without requiring Lean.

[check.py](check.py) builds the requested modules and runs
[Audit.lean](Audit.lean) over their theorems and generators. Only Lean's
standard axioms for propositional extensionality, choice and quotients
are accepted. The driver checks for empty, duplicate or unpaired cases.
Only input traces reach the probes. Each order runs in a fresh process
and temporary working directory. Some probes construct internal states
or use simulated clocks and in-memory transports to control event order.
The ordinary loopback, memory-manager and worker suites exercise
different boundaries, including real I/O and concurrent scheduling.
