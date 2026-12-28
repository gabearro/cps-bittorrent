# Completion after a failed recheck

The pre-fix client differed on **68 of 516** session histories. The corrected
client matched **all 516** histories in both replay orders.

* **52** histories contained a tracker completion with 16,384 bytes still
  missing. This also consumed the route's one completion before repair.
* In **16** histories a local replacement and another scan had restored the
  missing data before the delayed tracker reply. The original client sent
  completion with zero bytes left. This group tests a **local policy choice**.
  After a confirmed loss, a local-only restoration does not earn a new
  completion or revive the withdrawn one.

## Reproduction

Run `python3 formal/check.py Sessions --trace 'nn late get0 get1 loss0 check ack'`.
Two 16 KiB files download while the tracker holds its first response. File 0
disappears and an explicit recheck detects the loss. When the response
arrives the client is downloading again. The old client reported completion
anyway. Its local verified map and remaining bytes were correct.

Each cell below lists tracker events and their `left` byte counts.

| Trace after the initial `nn` priorities | Before | Corrected |
| --- | --- | --- |
| `late get0 get1 loss0 check ack` | s32768,c16384 | s32768 |
| `late get0 get1 loss0 check ack get0` | s32768,c16384 | s32768,c0 |
| `late get0 get1 pick=xn loss0 pick=nn ack` | s32768,c16384 | s32768 |
| `start hold get0 get1 loss0 check stop` | s32768,u32768,c16384,x16384 | s32768,u32768,x16384 |
| `late get0 get1 check ack` | s32768,c0 | s32768,c0 |

`s/u/c/x` denote started, ordinary update, completed and stopped. `late`
holds a started reply, `hold` requests an update and holds its reply, and
`ack` accepts it. The critical window is a delayed response spanning a
completion and a loss check. No frequency in live swarms is implied.

At `859156f`, `src/cps/bittorrent/client.nim:4613` signalled completion.
Neither promotion (4139) nor recheck (4379) withdrew that signal upon
losing verified data. The ordinary announce (6314) and teardown (6722)
could still consume it while using current byte counts. Both loss paths
now call `withdrawTrackerCompletion` in
[tracker_session.nim.inc](../../src/cps/bittorrent/private/tracker_session.nim.inc).
A fresh signal keeps unsent routes eligible after a real repair. Each
route remembers an already delivered event. Initial seeds keep their
original exemption. The [offline tracker regression](../../tests/bittorrent/test_tracker_session_offline.nim)
also exercises a pending WebTorrent update on stop when compiled with
`-d:cpsWebTorrent`.

## Contract and scope

[BEP 3](https://www.bittorrent.org/beps/bep_0003.html#trackers) describes
completion events and remaining bytes. Requiring them to agree at dispatch
is the model's consistency rule. The handling of file loss and subsequent
local-only restoration is inferred from the project's
[verification](../../README.md#file-selection-and-verification) and
[client event](../../README.md#client-events) behavior. For model histories
of arbitrary length, Lean proves that a pending report requires a complete
verified inventory. Every emitted completion has zero bytes left and follows
an incomplete start with no intervening completion or stop. The adapter
checks bounded examples against the engine.

The probe runs real `start`, `stop`, `stopForShutdown`, rechecks, selection
changes and block handling on temporary files. It joins each start future
and creates a fresh client on restart. The caller reapplies priorities
with `configureFiles`, as required by the API. It checks active destination
claims, state, selected priorities, verified pieces, selected bytes needed,
local events and tracker requests. Local events use A for start, 0/1 for
a newly verified piece, C for completion, E for error and S for stop.
An exclamation mark records a failed start future. `block` obstructs the
payload directory with a file, `free` removes it and `clash` starts a
competing client against the same registry. `bad` delivers incorrect data,
`put` supplies valid local data and `loss` removes a file. Priorities
`n/h/x` are normal, high and skipped.

The fixture uses the single-threaded executor, a synthetic unchoked peer,
a disabled listener and discovery, an inert NAT manager and a local
tracker transport. It exercises no external network, GUI persistence,
threaded disk races or tracker failure retries.
