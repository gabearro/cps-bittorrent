# Requests during magnet resolution

An upload grant says who can ask for data. It does not establish that the
local client knows the file layout or owns any particular piece. The
[model](../Swarm/Bootstrap.lean) separates metadata availability from
readable payload and proves that a served block was available at request
time. It also proves a response count for arbitrary sequences of metadata
and Fast requests. The relevant rules are the rejection of a request for
unavailable metadata in [BEP 9](https://www.bittorrent.org/beps/bep_0009.html)
and explicit answers to requests under the
[Fast extension](https://www.bittorrent.org/beps/bep_0006.html).

The [probe](../probes/Bootstrap.nim) connects an interested peer with an
upload grant. It mixes metadata requests and two ordinary four-byte
requests before and after the real metadata installation. The files on
disk contain neither piece, only the first piece or both. It checks the
writer queue, including block contents and rejection coordinates.
`+` denotes data, `-` a rejection, and `.` no reply. This test controls
event order. Its frequency in a public swarm is unknown. The fixture
excludes requests in the middle of a disk operation and assumes an open
command channel.

## Baseline at 859156f

60 of 204 cases differed. For `fast full b0 ready` the requested block
would be readable after installing metadata, but at the time of the
request no storage manager existed. The peer received silence instead of
`-b0`. Metadata requests and the ordinary non-Fast controls behaved as
expected.

## Replay

The request handler now treats a missing layout or unavailable storage
as a declined block, sending a rejection when Fast was negotiated.
`python3 formal/check.py Bootstrap --repeat` passed all 204 cases in both
orders. The `earlyBlocks` test in
[`test_metadata_scheduler.nim`](../../tests/bittorrent/test_metadata_scheduler.nim)
covers requests with and without a grant and checks decline accounting.
