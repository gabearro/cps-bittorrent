# File selection and stale availability

At engine `859156f`, **41 of 676** histories differed in both replay orders.
All 41 had a stale uTP HAVE. The verified inventory, file contents, selected
and overall byte counts, request sets, interest and seeding state matched.
After the fix, **all 676** histories matched in both replay orders.

## Reproduction

Run `python3 formal/check.py Selection --trace 'utp 4,2 nn get0 f0x loss0 f0n'`.
A peer offers every piece of a 16 KiB file and an 8 KiB file. Download piece
0, skip file 0, remove that file while skipped, then select it again before
the progress tick. The engine finds the loss and withdraws piece 0, but its
next batch tells the peer the piece is available again.

| Variation | Verified bits | Original peer view | Expected peer view |
| --- | --- | --- | --- |
| Above sequence | 00 | 10 | 00 |
| TCP instead of uTP | 00 | 00 | 00 |
| Tick immediately after `get0` | 00 | 00 | 00 |
| Full check before `f0n` | 00 | 00 | 00 |
| Append `withdraw0 get1` | 01 | 11 | 01 |

The last row matters because the source now lacks the very piece offered.
It could request bytes the engine cannot serve. This requires file loss
during a short interval. The progress beat is 500 ms and a held client
mutex can delay a flush. The experiment controls event order and makes
no estimate of incidence in live swarms.

At `859156f`, `src/cps/bittorrent/client.nim:4364–4371` delayed uTP HAVEs
for pieces the remote already owned. File promotion at lines 4167–4179
reset lost pieces and sent `lt_donthave` without filtering pending HAVEs.
A progress tick (4374–4377, 7433–7435) or an incoming withdrawal (5951)
could then flush obsolete entries. A full recheck already filtered them
at line 4398.

The fix uses the same checked flush during promotion, after resetting the
lost pieces and before sending withdrawals. The
[scheduler regression](../../tests/bittorrent/test_scheduler.nim#L332)
mixes an already announced piece, a lost shared boundary and a surviving
piece. The original engine queued HAVEs for 0, 1 and 2. The corrected engine
queues 0 and 2 and withdraws the earlier claim for 0.

## Scope

[BEP 3](https://www.bittorrent.org/beps/bep_0003.html#peer-protocol)
defines piece availability and interest. The source supports the
[BEP 54 draft](https://www.bittorrent.org/beps/bep_0054.html#sender-operation)
for withdrawing a piece. The [selection policy](../../README.md#file-selection-and-verification)
defines how priorities, shared boundaries and completion work. Lean proves
that selected verified and missing bytes partition the selected union, that
priority edits cannot increase verified bytes, and that further edits cannot
revive a piece invalidated on promotion.

The model cuts a tape of file labels into four-unit pieces. Each unit is
4096 bytes. `x/n/h/s` mean skip, normal, high and sequential. `f0x` skips
file 0 and `all=sh` replaces both priorities. `bad0` supplies incorrect
piece data. `withdraw0` means the remote loses piece 0. Every trace ends
with an implicit tick. The adapter drives real storage in a temporary
directory, `handlePeerEvent`, both priority setters and `recheckAllPieces`.
It compares nonempty payload files byte for byte and reconstructs the
peer view from outbound commands. One unchoked source has room for all
requests. Ordering among tied pieces and batching before a tick are free.
The fixtures cover v1, no padding, synchronous disk commits and simulated
peer events. They do not open sockets or test actual packet delivery.
