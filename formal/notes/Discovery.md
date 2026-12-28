# Discovery

[BEP 5](https://www.bittorrent.org/beps/bep_0005.html#routing-table) uses recent evidence of reachability. A reply within 15 minutes qualifies, as does a recent incoming query from a contact that has answered us before. A passive sender alone is unconfirmed. [BEP 5 find_node](https://www.bittorrent.org/beps/bep_0005.html#find-node) calls for the target or the eight nearest good nodes. The fixtures avoid exact targets. [BEP 32](https://www.bittorrent.org/beps/bep_0032.html#changes-to-message-semantics) separates families and [BEP 43](https://www.bittorrent.org/beps/bep_0043.html#read-only-state) excludes read-only arrivals from routing updates.

The model follows the project's additional choices to omit the requester and withhold a route after even one timeout. BEP 5 allows retesting questionable contacts. One timeout does not establish that a node is bad. The model allows provisional local discovery and compares only advertised contacts. It proves that every referral has both kinds of evidence, a new query renews a retained confirmed route, each requested family fills up to eight distinct slots, and no omitted eligible ID is closer than any chosen one.

## Experiment

Run `python3 formal/check.py Discovery --repeat`. The repaired responder matched all **212 histories** in both orders. At baseline `859156f`, 148 matched and 64 differed. The examples below show baseline behavior across IPv4, IPv6, `find_node` and `get_peers` with an empty peer store.

| Input | Expected IPv4 IDs | Observed IPv4 IDs |
| --- | --- | --- |
| `ping4:16 find4:1:250` | none | 16 |
| `cache4:16:910 find4:1:250` | none | 16 |
| `reply4:16 reply4:32 reply4:48 reply4:64 reply4:80 reply4:96 reply4:112 reply4:128 reply4:144 reply4:160 timeout4:16 find4:1:48` | 32,64,80,96,112,128,144,160 | 32,64,80,96,112,128,144 |

* In 44 traces, a sender that only queried us or an inactive cached contact appeared in the response. Both can displace an eligible node even with eight good alternatives. Under `src/cps/bittorrent/`, `client.nim:7897–7911` accepted incoming queries as routing entries and `private/dht_service.nim.inc:5–20` could restore responses up to seven days old. The baseline `private/dht_responses.nim.inc:4–19` checked neither prior confirmation nor activity age. A stale cached contact that then sent a fresh query was correctly returned.
* In 20 traces a requester or timed-out entry consumed one of the nine places considered **before** exclusions at the same site. The next valid route never reached the reply. The effect also occurred with two timed-out 20-minute-old cache entries, eight healthy alternatives and a distant requester. This can reduce useful referrals even with a well-populated table.

The fix checks eligibility before bounded XOR selection in `dht.nim` for replies only. Local lookups can still probe provisional routes. The regression in `tests/bittorrent/test_dht.nim` also covers the 900-second boundary and renewal from the wrong and right ports.

## Scope

The adapter feeds ordinary KRPC datagrams to `dhtProcessRecvBatch` with no socket. It registers synthetic transactions for replies, uses `dhtMarkFailed` on a retained contact, round-trips the cache in memory and renders the response through `queryReply`. The ID number is the high byte with a fixed suffix, so XOR ranking is exact. Each ID uses one documentation address per family. `cache` ages are seconds, `find` and `peers` take a target and requester, and `:both` asks for both families. The comparison ignores wire order and empty-key representation. Fixtures fit the buckets and packet budget, avoid boundary timing and make no assumptions about evictions, address changes, persistent files or network timing.
