# A global cap can turn on during a local wait

**At `859156f`, 224 of 2,688 traces differed. After the fix, all 2,688 matched in both replay orders.** One cause explains every difference. The old limiter checked an unlimited shared budget before the transfer had secured its own credit. Enabling a cap during that wait left the frame outside the new budget.

Run `python3 formal/check.py Bandwidth --trace 'up budget 0 1024 ask cap0 local'` from the repository root.

| Input | Expected | Original engine |
| --- | --- | --- |
| `up budget 0 1024 ask cap0 local` | `www local=16384 shared=0` | `wwr local=15360 shared=0` |
| `down budget 0 1024 ask cap1024 local` | `wwr local=15360 shared=0` | `wwr local=15360 shared=1024` |
| `up budget 0 1024 cap0 ask local` | `-ww local=16384 shared=0` | Same |
| `up budget 1024 1024 ask cap0 local` | `rrr local=15360 shared=0` | Same |

An earlier reservation leaves the specified local bytes free. `ask` requests the next frame, here 1,024 bytes. `capN` enables a global cap with N bytes remaining after another owner's reservation. `local` and `global` return those earlier reservations. `off` disables the global cap, `rate` changes the active rate without changing burst capacity, `cancel` cancels a wait and `refund` returns the unused frame. Each action reports no request (`-`), waiting (`w`), ready (`r`) or cancelled (`x`). A refund wakes the waiter normally. The probe returns any still waiting frame before reading balances so pending debt does not obscure unspent credit.

In 112 failures the frame woke early. In the other 112, readiness matched but the global debit was missing. This affects uploads and downloads when switching live from unlimited to limited bandwidth while a transfer cap is already pacing a peer. An already granted frame keeps its grant. A locally waiting frame has yet to join shared scheduling. [reserveBandwidth](../../src/cps/bittorrent/ratelimit.nim#L486) now skips the shared check only for an immediate local grant with no parent cap. All local waiters pass through [requestShared](../../src/cps/bittorrent/ratelimit.nim#L473) on promotion. The [regression](../../tests/bittorrent/test_transfer_limits.nim#L21) follows two waiters through cancellation, release and repeated refunds.

The [documented policy](../../README.md#magnets-hybrid-torrents-and-shared-services) concerns byte budgets and transfer weights. The Lean model partitions each budget into unspent credit and the amounts held by two owners. It proves conservation over arbitrary histories, refund idempotence and the condition for admission under both limits. The adapter calls the production limiter with a fixed monotonic clock. No timer expiry, thread race, throughput or network I/O is simulated.

All 384 `share` controls matched before and after the change. Two backlogged transfers issue equal 128-byte packets behind a protected initial charge. Inputs give both weights, the number of packet grants, which transfer queues first and which drops a request (`-1` for neither). Outputs follow the protected grant with each lane's surviving requests in submission order. Lean proves the unique allocation at complete weighted cycles if each lane's last grant has a normalized finish time no later than the other lane's next eligible packet. This allows either tie order. It makes no latency guarantee for idle or intermittently active transfers.
