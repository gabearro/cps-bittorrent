## A BEP 5 bucket deliberately keeps its healthy members. Successful
## responses from other endpoints are useful for BEP 51 but must not
## displace those members, change the routing bounds or enter the cache.
## All operations here run under dhtSpinLock.

proc pruneRecentContacts(service: DhtService, now: float, limit = DhtRecentLimit) =
  let cutoff = now - DhtBucketRefreshSec
  while service.recentOrder.head != nil:
    let first = service.recentOrder.head
    if service.recentByEndpoint.len <= limit and first.value.lastQueried >= cutoff: break
    service.recentOrder.remove(first)
    service.recentByEndpoint.del(peerKey(first.value.ip, first.value.port))

proc rememberContact(service: DhtService, node: DhtNode) =
  # Count only replies matched by endpoint and transaction. A repeated
  # response refreshes a single entry in constant time, even at capacity.
  if node.lastQueried <= 0: return
  let key = peerKey(node.ip, node.port)
  let entry = service.recentByEndpoint.getOrDefault(key)
  if entry != nil:
    if node.lastQueried < entry.value.lastQueried: return
    service.recentOrder.remove(entry)
    entry.value = node
    service.recentOrder.add(entry)
  else:
    let fresh = newDoublyLinkedNode(node)
    service.recentByEndpoint[key] = fresh
    service.recentOrder.add(fresh)
  service.pruneRecentContacts(node.lastQueried)
