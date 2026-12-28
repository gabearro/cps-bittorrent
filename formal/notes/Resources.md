# Shared disk capacity

Swell's engine promises FIFO admission across transfers sharing a
`DiskResources` instance. See the [disk budget documentation](../../README.md#disk-resources-and-backpressure),
[`newDiskResources`](../../src/cps/bittorrent/private/disk_resources.nim.inc)
and [the existing FIFO regression](../../tests/bittorrent/test_resource_scheduling.nim).
This is a project scheduling policy.

The model considers outstanding requests in submission order, ignoring
whether a producer has collected a grant. For an arbitrary queue,
`fifo_limit` proves that admitted work forms a prefix within the budget,
with one permitted exception for an oversized head running alone.
`maximal` proves that every affordable prefix is admitted. A zero-byte
budget therefore serializes completed pieces. Hash and write workers use
positive capacities and unit requests.

The probe drives `reservePending`, `dropTicket`, `returnPending`,
`takeDiskSlot` and `withdrawSlots` in the real engine. For pending pieces,
A, B and C are transfers and D is the web seed on A. For worker permits
all four have separate queues. A number after a letter gives the request
size. A minus retires a request by cancellation or release. A question
mark retries outstanding requests and collects ready grants. The answer
gives charged units, waiters and ready owners in alphabetical order.
Each trace ends with a separate check that cleanup releases all charges.

For example, `pending:2 A1 B4 C1` yields `1/2/A`. C cannot pass B even
though C would fit. Appending `-A` yields `4/1/B` while B's grant is
awaiting collection. Appending `-B` next yields `1/0/C`.

The offline replay found zero differences in 756 cases, including 648
pending-piece cases and 54 cases for each worker pool, with identical
observations in reverse replay. The model assumes a single serialized
history and eligible local queues. It does not cover thread interleavings,
actual file I/O, startup scans, bandwidth, or the GUI's peer limits.
