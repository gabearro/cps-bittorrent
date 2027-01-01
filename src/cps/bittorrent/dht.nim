## BEP 5: DHT Protocol (Distributed Hash Table).
##
## Implements the Kademlia-based DHT for trackerless peer discovery.
## KRPC, IPv4/IPv6 routing, scrapes, read-only nodes, items and samples.

import std/[tables, times, strutils, hashes, sets, math, bitops]

import utils
import bencode
import sha1

const
  K* = 8              ## Bucket size (max nodes per bucket)
  Alpha* = 3          ## Concurrency parameter for lookups
  NodeIdLen* = 20     ## Length of node IDs in bytes
  DhtPort* = 6881     ## Default DHT port
  TokenLifetime* = 600  ## Token validity in seconds (10 min)
  BucketRefreshInterval* = 900  ## Refresh buckets every 15 min
  MaxTokenAge* = 600
  MaxPeersPerInfoHash = 100  ## Max stored peers per info hash
  DhtPacketLimit* = 1024  ## BEP 32 payload budget for discovery and samples.
  DhtMaxSamples* = 20     ## Leave room for contacts in both address families.
  DhtMaxSampleInterval* = 21600  ## Maximum BEP 51 sampling cooldown, in seconds.
  DhtItemTtl* = 7200.0    ## Two hours from the latest valid publication.
  DhtMaxItems* = 256      ## Bound transient item storage per service.
  DhtMaxItemBytes* = 1000 ## Maximum bencoded value size, excluding KRPC framing.

type
  NodeId* = array[20, byte]

  DhtNode* = object
    id*: NodeId
    ip*: string
    port*: uint16
    lastSeen*: float
    lastQueried*: float
    failCount*: int

  Bucket* = object
    rangeStart*: NodeId
    rangeEnd*: NodeId
    nodes*: seq[DhtNode]
    lastChanged*: float
    lastLookup*: float  ## Last maintenance attempt, independent of successful refreshes.

  RoutingTable* = object
    ownId*: NodeId
    buckets*: seq[Bucket]

  DhtQueryKind* = enum
    dqPing
    dqFindNode
    dqGetPeers
    dqAnnouncePeer
    dqGetItem
    dqPutItem
    dqSampleInfohashes

  DhtItem* = object
    ## Canonical encoded value, with optional Ed25519 publication fields.
    ## An empty encoded string means a missing or suppressed value.
    encoded*, publicKey*, signature*, salt*: string
    sequence*: int64

  DhtItemStore* = object
    entries: Table[NodeId, tuple[item: DhtItem, expires: float]]

  DhtFilters* = object
    ## BEP 33 raw filters. Absent filters are represented by empty strings.
    peers*, seeds*: string

  DhtScrape* = object
    ## Estimates from the union of valid filters, deduplicated by IP.
    peers*, seeds*, responses*: int
    observed*: int  ## Distinct IPs in a one-shot lookup's ordinary peer lists.

  DhtSamples* = object
    ## A single BEP 51 response. An empty sample can be a valid response.
    supported*: bool
    interval*, total*: int
    hashes*: seq[NodeId]

  DhtResponseKind* = enum
    drPing
    drFindNode
    drGetPeers
    drAnnouncePeer
    drError

  CompactNodeInfo* = object
    id*: NodeId
    ip*: string
    port*: uint16

  DhtMessage* = object
    transactionId*: string
    item*: DhtItem
    itemError*: int
    hasSequence*: bool
    case isQuery*: bool
    of true:
      queryType*: string
      readOnly*, seed*, noSeed*, scrape*, want4*, want6*: bool
      hasId*, hasTarget*, hasInfoHash*: bool
      cas*: int64
      queryerId*: NodeId
      targetId*: NodeId   ## For find_node / get_peers
      infoHash*: NodeId   ## For get_peers / announce_peer
      impliedPort*: bool  ## BEP 5: use source port
      announcePort*: uint16
      rawAnnouncePort*: int64   ## Raw port value from bencoded message (for validation)
      token*: string      ## For announce_peer
    of false:
      responderId*: NodeId
      nodes*: seq[CompactNodeInfo]
      values*: seq[tuple[ip: string, port: uint16]]  ## Peers for get_peers
      respToken*: string  ## Token for future announce_peer
      filters*: DhtFilters
      samples*: DhtSamples
      errorCode*: int
      errorMsg*: string

# Node ID operations

proc xorDistance*(a, b: NodeId): NodeId =
  ## Return the XOR distance between two DHT node IDs.
  for i in 0 ..< NodeIdLen:
    result[i] = a[i] xor b[i]

proc `<`*(a, b: NodeId): bool =
  ## Compare two values using their protocol ordering.
  for i in 0 ..< NodeIdLen:
    if a[i] < b[i]: return true
    if a[i] > b[i]: return false
  return false

## Compare two values for equality.
proc `==`*(a, b: NodeId): bool =
  for i in 0 ..< NodeIdLen:
    if a[i] != b[i]: return false
  return true

## Compare two values using their inclusive protocol ordering.
proc `<=`*(a, b: NodeId): bool =
  for i in 0 ..< NodeIdLen:
    if a[i] < b[i]: return true
    if a[i] > b[i]: return false
  return true  # Equal

proc hash*(id: NodeId): Hash =
  ## Hash a DHT node ID for use in keyed containers.
  var h: Hash = 0
  for b in id:
    h = h !& hash(b)
  result = !$h

proc bucketIndex*(ownId: NodeId, nodeId: NodeId): int =
  ## Calculate the bucket index for a node based on XOR distance.
  ## Returns the index of the highest differing bit (0-159).
  let dist = xorDistance(ownId, nodeId)
  for i in 0 ..< NodeIdLen:
    if dist[i] != 0:
      # Find highest set bit in this byte
      var b = dist[i]
      var bit = 7
      while bit >= 0 and (b and (1'u8 shl bit)) == 0:
        dec bit
      return i * 8 + (7 - bit)
  return 159  # Same ID, put in last bucket

proc generateNodeId*(): NodeId =
  ## Generate a random node ID.
  for i in 0 ..< NodeIdLen:
    result[i] = byte(btRandU32() and 0xFF)


proc nodeIdToStr*(id: NodeId): string =
  ## Convert a NodeId to a 20-byte binary string (for KRPC encoding).
  result = newStringOfCap(NodeIdLen)
  for b in id:
    result.add(char(b))

proc strToNodeId*(s: string): NodeId =
  ## Convert a 20-byte binary string to a NodeId.
  assert s.len == NodeIdLen
  copyMem(addr result[0], unsafeAddr s[0], NodeIdLen)

# BEP 42: DHT Security Extension

proc bep42MaskedIp(ipBytes: array[4, byte], r: byte): array[4, byte] =
  ## BEP 42 IPv4 mask:
  ## - Keep low 2 bits of first octet and inject low 3 random bits in the high bits.
  ## - Keep low 4 bits of second octet.
  ## - Keep low 6 bits of third octet.
  ## - Keep full fourth octet.
  result[0] = (ipBytes[0] and 0x03) or ((r and 0x07) shl 5)
  result[1] = ipBytes[1] and 0x0F
  result[2] = ipBytes[2] and 0x3F
  result[3] = ipBytes[3]

proc bep42MaskedIpv6(ipBytes: array[8, uint16], r: byte): array[8, byte] =
  ## BEP 42 IPv6 mask: uses first 8 bytes of the IPv6 address.
  ## Mask: [0x01, 0x03, 0x07, 0x0f, 0x1f, 0x3f, 0x7f, 0xff]
  ## The random bits r (3 bits) are injected into the high bits of the first byte.
  const mask = [0x01'u8, 0x03, 0x07, 0x0f, 0x1f, 0x3f, 0x7f, 0xff]
  # Extract first 8 bytes from the 8 uint16 groups
  var ipBytes8: array[8, byte]
  for i in 0 ..< 4:
    ipBytes8[i * 2] = byte((ipBytes[i] shr 8) and 0xFF)
    ipBytes8[i * 2 + 1] = byte(ipBytes[i] and 0xFF)
  for i in 0 ..< 8:
    result[i] = ipBytes8[i] and mask[i]
  result[0] = result[0] or ((r and 0x07) shl 5)

proc generateSecureNodeId*(ip: string): NodeId =
  ## Generate a BEP 42-compliant node ID from an IP address.
  ## The first 21 bits must match CRC32C of the masked IP.
  ## Supports both IPv4 and IPv6 addresses.
  let randByte = byte(btRandU32() and 0xFF)
  let r = randByte and 0x07
  var crc: uint32
  if isIpv6(ip):
    let words = parseIpv6Words(ip)
    let masked = bep42MaskedIpv6(words, r)
    crc = crc32c(masked)
  else:
    let ipBytes = parseIpv4(ip)
    let masked = bep42MaskedIp(ipBytes, r)
    crc = crc32c(masked)

  # Set first 21 bits of node ID from CRC32C
  result[0] = byte((crc shr 24) and 0xFF)
  result[1] = byte((crc shr 16) and 0xFF)
  result[2] = byte(((crc shr 8) and 0xF8) or (byte(btRandU32()) and 0x07))

  # Rest is random
  for i in 3 ..< 19:
    result[i] = byte(btRandU32() and 0xFF)
  result[19] = randByte

proc isValidSecureNodeId*(nodeId: NodeId, ip: string): bool =
  ## Verify a node ID complies with BEP 42 (first 21 bits match IP-derived CRC32C).
  ## Supports both IPv4 and IPv6 addresses.
  let r = nodeId[19] and 0x07
  var crc: uint32
  if isIpv6(ip):
    let words = parseIpv6Words(ip)
    let masked = bep42MaskedIpv6(words, r)
    crc = crc32c(masked)
  else:
    let ipBytes = parseIpv4(ip)
    let masked = bep42MaskedIp(ipBytes, r)
    crc = crc32c(masked)

  # Check first 21 bits
  if nodeId[0] != byte((crc shr 24) and 0xFF): return false
  if nodeId[1] != byte((crc shr 16) and 0xFF): return false
  if (nodeId[2] and 0xF8) != byte((crc shr 8) and 0xF8): return false
  return true

proc nodeIdToHex*(id: NodeId): string =
  ## Encode a DHT node ID as hexadecimal text.
  bytesToHex(id)

proc hexToNodeId*(s: string): NodeId =
  ## Decode a hexadecimal DHT node ID.
  assert s.len == 40
  let bytes = hexToBytes(s)
  copyMem(addr result[0], unsafeAddr bytes[0], 20)

# Routing table operations

proc newRoutingTable*(ownId: NodeId): RoutingTable =
  ## Create a new routing table.
  var minId: NodeId
  var maxId: NodeId
  for i in 0 ..< NodeIdLen:
    maxId[i] = 0xFF
  result = RoutingTable(
    ownId: ownId,
    buckets: @[Bucket(
      rangeStart: minId,
      rangeEnd: maxId,
      lastChanged: epochTime()
    )]
  )

proc findBucket(rt: RoutingTable, id: NodeId): int =
  ## Find the bucket that should contain this node ID.
  for i in 0 ..< rt.buckets.len:
    if id <= rt.buckets[i].rangeEnd:
      return i
  return rt.buckets.len - 1

proc refreshTarget*(bucket: Bucket): NodeId =
  ## BEP 5 buckets are binary prefixes. Keep the shared prefix, then
  ## choose the remaining bits uniformly over this bucket's range.
  result = generateNodeId()
  for i in 0 ..< NodeIdLen:
    let variable = bucket.rangeStart[i] xor bucket.rangeEnd[i]
    result[i] = bucket.rangeStart[i] or (result[i] and variable)

proc midpoint*(a, b: NodeId): NodeId =
  ## Calculate the midpoint of two node IDs (for splitting).
  ## NodeIds are big-endian byte arrays, so addition carry propagates
  ## from low index (MSB) to high index (LSB) — wait, from high index
  ## (LSB) to low index (MSB). Division carry propagates from low
  ## index (MSB) to high index (LSB). These are opposite directions,
  ## so we must do them as two separate passes.

  # Pass 1: Add a + b into a wider buffer (carry propagates LSB to MSB)
  var sum: array[NodeIdLen, uint16]
  var carry: uint16 = 0
  for i in countdown(NodeIdLen - 1, 0):
    let s = uint16(a[i]) + uint16(b[i]) + carry
    sum[i] = s and 0xFF
    carry = s shr 8

  # Pass 2: Divide by 2 / shift right by 1 (carry propagates MSB to LSB)
  var bit: uint16 = carry  # carry from addition is the MSB of the sum
  for i in 0 ..< NodeIdLen:
    let val = (bit shl 8) or sum[i]
    result[i] = byte(val shr 1)
    bit = val and 1

const
  MaxBuckets = 160  ## Max number of buckets (20 bytes * 8 bits)

proc addNodeImpl(rt: var RoutingTable, node: DhtNode, depth: int): bool =
  ## Internal recursive implementation of addNode.
  if node.id == rt.ownId:
    return false
  if depth > 10:
    return false  # Prevent infinite recursion from degenerate splits

  let idx = rt.findBucket(node.id)
  var bucket = addr rt.buckets[idx]

  # Check if node already exists
  for existing in bucket.nodes.mitems:
    if existing.id == node.id:
      # Incoming queries alone do not prove that the claimed address is
      # reachable. Keep the last confirmed endpoint until it answers again.
      if existing.lastQueried > 0 and node.lastQueried == 0:
        if existing.ip != node.ip or existing.port != node.port: return false
      elif node.lastQueried > 0:
        existing.lastQueried = node.lastQueried
      existing.lastSeen = node.lastSeen
      existing.ip = node.ip
      existing.port = node.port
      existing.failCount = 0
      bucket.lastChanged = epochTime()
      return true

  # Add to bucket if not full
  if bucket.nodes.len < K:
    bucket.nodes.add(node)
    bucket.lastChanged = epochTime()
    return true

  # Bucket is full - try to split if our own ID is in this bucket
  # and we haven't exceeded the max bucket count
  let ownBucket = rt.findBucket(rt.ownId)
  if idx == ownBucket and rt.buckets.len < MaxBuckets:
    # Split the bucket
    let mid = midpoint(bucket.rangeStart, bucket.rangeEnd)
    var newBucket = Bucket(
      rangeStart: mid,
      rangeEnd: bucket.rangeEnd,
      lastChanged: epochTime()
    )
    # Increment mid by 1 to avoid overlap
    var midPlusOne = mid
    var carry = true
    for i in countdown(NodeIdLen - 1, 0):
      if carry:
        if midPlusOne[i] < 0xFF:
          midPlusOne[i] += 1
          carry = false
        else:
          midPlusOne[i] = 0
    newBucket.rangeStart = midPlusOne
    bucket.rangeEnd = mid

    # Redistribute nodes
    var keep: seq[DhtNode]
    for n in bucket.nodes:
      if n.id <= mid:
        keep.add(n)
      else:
        newBucket.nodes.add(n)
    bucket.nodes = keep
    rt.buckets.insert(newBucket, idx + 1)

    # Try adding again (with depth guard)
    return rt.addNodeImpl(node, depth + 1)

  # Incoming queries alone are not proof of reachability. If inbound
  # traffic filled this bucket before bootstrap, make room for a proven
  # responder without evicting any of the established routes.
  if node.lastQueried > 0:
    var oldest = -1
    for i, current in bucket.nodes:
      if current.lastQueried == 0 and
          (oldest < 0 or current.lastSeen < bucket.nodes[oldest].lastSeen):
        oldest = i
    if oldest >= 0:
      bucket.nodes[oldest] = node
      bucket.lastChanged = epochTime()
      return true

  # Bucket full and can't split - try to evict bad nodes
  var evicted = false
  for i in 0 ..< bucket.nodes.len:
    if bucket.nodes[i].failCount >= 2:
      bucket.nodes.delete(i)
      bucket.nodes.add(node)
      bucket.lastChanged = epochTime()
      evicted = true
      break
  return evicted

proc addNode*(rt: var RoutingTable, node: DhtNode): bool =
  ## Add or update a node in the routing table. Returns true if added.
  rt.addNodeImpl(node, 0)

proc selectClosest(rt: RoutingTable, target: NodeId, count: int,
                   forReply: static bool, requester: NodeId = default(NodeId),
                   now = 0.0): seq[DhtNode] =
  ## O(n·K) instead of O(n log n) full sort — K is typically 8.
  if count <= 0: return
  # Keep indices while ranking. Only the final selections need owned
  # copies of the address strings once the routing table lock is released.
  type Candidate = tuple[distance: NodeId, bucket, node: int]
  var ranked = newSeqOfCap[Candidate](min(count, rt.buckets.len * K))
  for b in 0 ..< rt.buckets.len:
    for i in 0 ..< rt.buckets[b].nodes.len:
      let node {.cursor.} = rt.buckets[b].nodes[i]
      when forReply:
        # BEP 5 requires a prior response. A subsequent query from the
        # same endpoint can renew that evidence for another 15 minutes.
        # Filter before ranking so skipped entries cannot consume slots.
        if node.id == requester or node.port == 0 or node.failCount > 0 or
            node.lastQueried <= 0 or
            now - max(node.lastSeen, node.lastQueried) >= BucketRefreshInterval.float:
          continue
      let dist = xorDistance(node.id, target)
      if ranked.len == count:
        if not (dist < ranked[^1].distance): continue
        ranked.setLen(count - 1)
      var pos = ranked.len
      while pos > 0 and dist < ranked[pos - 1].distance:
        dec pos
      ranked.insert((dist, b, i), pos)
  result = newSeqOfCap[DhtNode](ranked.len)
  for candidate in ranked:
    result.add(rt.buckets[candidate.bucket].nodes[candidate.node])

proc findClosest*(rt: RoutingTable, target: NodeId, count: int = K): seq[DhtNode] =
  ## Nearest local lookup candidates, including routes that need confirmation.
  rt.selectClosest(target, count, false)

proc findReferrals*(rt: RoutingTable, target, requester: NodeId,
                    now = epochTime()): seq[DhtNode] =
  ## Up to K nearest good contacts to advertise in a DHT reply.
  rt.selectClosest(target, K, true, requester, now)

proc markFailed*(rt: var RoutingTable, id: NodeId) =
  ## Mark a node as having failed a query.
  let idx = rt.findBucket(id)
  for node in rt.buckets[idx].nodes.mitems:
    if node.id == id:
      node.failCount += 1
      break

proc markFailed*(rt: var RoutingTable, expected: DhtNode): bool =
  ## Ignore late timeouts after a successful refresh or endpoint change.
  ## Retire unresponsive entries so a completely stale table can bootstrap.
  let idx = rt.findBucket(expected.id)
  for i, current in rt.buckets[idx].nodes:
    if current.id == expected.id and current.ip == expected.ip and
        current.port == expected.port and current.lastQueried <= expected.lastQueried:
      if current.failCount >= 1:
        rt.buckets[idx].nodes.delete(i)
      else:
        inc rt.buckets[idx].nodes[i].failCount
      return true

proc removeNode*(rt: var RoutingTable, id: NodeId) =
  ## Remove a node from the routing table.
  let idx = rt.findBucket(id)
  var i = 0
  while i < rt.buckets[idx].nodes.len:
    if rt.buckets[idx].nodes[i].id == id:
      rt.buckets[idx].nodes.delete(i)
      break
    inc i

proc totalNodes*(rt: RoutingTable): int =
  ## Return the total number of nodes in the routing table.
  for bucket in rt.buckets:
    result += bucket.nodes.len

proc staleBuckets*(rt: RoutingTable, maxAgeSec: float): seq[int] =
  ## Return indices of buckets not refreshed within maxAgeSec seconds.
  let cutoff = epochTime() - maxAgeSec
  for i in 0 ..< rt.buckets.len:
    if rt.buckets[i].lastChanged < cutoff and rt.buckets[i].nodes.len > 0:
      result.add(i)

proc leastRecentlySeenNode*(rt: RoutingTable, bucketIdx: int): DhtNode =
  ## Return the least recently seen node in a bucket (for ping-based refresh).
  assert bucketIdx >= 0 and bucketIdx < rt.buckets.len
  assert rt.buckets[bucketIdx].nodes.len > 0
  result = rt.buckets[bucketIdx].nodes[0]
  for i in 1 ..< rt.buckets[bucketIdx].nodes.len:
    if rt.buckets[bucketIdx].nodes[i].lastSeen < result.lastSeen:
      result = rt.buckets[bucketIdx].nodes[i]

# DHT message encoding/decoding (KRPC protocol)

proc encodeCompactNode*(node: CompactNodeInfo): string =
  ## Encode a node as 26 bytes: 20 byte id + 4 byte IP + 2 byte port (IPv4).
  result = newStringOfCap(26)
  result.add(nodeIdToStr(node.id))
  let ipBytes = parseIpv4(node.ip)
  for b in ipBytes:
    result.add(char(b))
  writeUint16BE(result, node.port)

proc encodeCompactNode6*(node: CompactNodeInfo): string =
  ## Encode a node as 38 bytes: 20 byte id + 16 byte IPv6 + 2 byte port (BEP 32).
  result = newStringOfCap(38)
  result.add(nodeIdToStr(node.id))
  let words = parseIpv6Words(node.ip)
  for w in words:
    writeUint16BE(result, w)
  writeUint16BE(result, node.port)

proc decodeCompactNodes*(data: string): seq[CompactNodeInfo] =
  ## Decode compact node info (26 bytes per node, IPv4).
  if data.len mod 26 != 0:
    return @[]
  let count = data.len div 26
  result = newSeqOfCap[CompactNodeInfo](count)
  for i in 0 ..< count:
    let offset = i * 26
    var node: CompactNodeInfo
    copyMem(addr node.id[0], unsafeAddr data[offset], NodeIdLen)
    var ipBytes: array[4, byte]
    copyMem(addr ipBytes[0], unsafeAddr data[offset + NodeIdLen], 4)
    node.ip = ipv4ToString(ipBytes)
    node.port = readUint16BE(data, offset + 24)
    result.add(node)

proc decodeCompactNodes6*(data: string): seq[CompactNodeInfo] =
  ## Decode compact node info (38 bytes per node, IPv6, BEP 32).
  if data.len mod 38 != 0:
    return @[]
  let count = data.len div 38
  result = newSeqOfCap[CompactNodeInfo](count)
  for i in 0 ..< count:
    let offset = i * 38
    var node: CompactNodeInfo
    copyMem(addr node.id[0], unsafeAddr data[offset], NodeIdLen)
    var words: array[8, uint16]
    for w in 0 ..< 8:
      words[w] = readUint16BE(data, offset + NodeIdLen + w * 2)
    # Build expanded IPv6 directly without seq allocation
    var expanded = newStringOfCap(39)
    for w in 0 ..< 8:
      if w > 0: expanded.add(':')
      expanded.add(words[w].int.toHex(4).toLowerAscii())
    node.ip = canonicalizeIpv6(expanded)
    node.port = readUint16BE(data, offset + 36)
    result.add(node)

include "./private/dht_items.nim.inc"

proc encodeDhtQuery*(transId: string, queryType: string,
                     args: Table[string, BencodeValue], readOnly = false): string =
  ## Encode a KRPC query message.
  var d = initTable[string, BencodeValue]()
  d["t"] = bStr(transId)
  d["y"] = bStr("q")
  d["q"] = bStr(queryType)
  d["a"] = bDict(args)
  if readOnly: d["ro"] = bInt(1)
  return encode(bDict(d))

proc encodeDhtResponse*(transId: string,
                        resp: Table[string, BencodeValue]): string =
  ## Encode a KRPC response message.
  var d = initTable[string, BencodeValue]()
  d["t"] = bStr(transId)
  d["y"] = bStr("r")
  d["r"] = bDict(resp)
  return encode(bDict(d))

proc encodeDhtError*(transId: string, code: int, msg: string): string =
  ## Encode a KRPC error message.
  var d = initTable[string, BencodeValue]()
  d["t"] = bStr(transId)
  d["y"] = bStr("e")
  d["e"] = bList(bInt(code.int64), bStr(msg))
  return encode(bDict(d))

# Query builders

proc encodePingQuery*(transId: string, ownId: NodeId, readOnly = false): string =
  ## Encode ping query into its wire representation.
  var args = initTable[string, BencodeValue]()
  args["id"] = bStr(nodeIdToStr(ownId))
  return encodeDhtQuery(transId, "ping", args, readOnly)

proc encodeFindNodeQuery*(transId: string, ownId: NodeId, target: NodeId,
                          readOnly = false, dualStack = false): string =
  ## Encode find node query into its wire representation.
  var args = initTable[string, BencodeValue]()
  args["id"] = bStr(nodeIdToStr(ownId))
  args["target"] = bStr(nodeIdToStr(target))
  if dualStack: args["want"] = bList(bStr("n4"), bStr("n6"))
  return encodeDhtQuery(transId, "find_node", args, readOnly)

proc encodeGetPeersQuery*(transId: string, ownId: NodeId, infoHash: NodeId,
                          scrape = false, noSeed = false, readOnly = false,
                          dualStack = false): string =
  ## Encode get peers query into its wire representation.
  var args = initTable[string, BencodeValue]()
  args["id"] = bStr(nodeIdToStr(ownId))
  args["info_hash"] = bStr(nodeIdToStr(infoHash))
  if scrape: args["scrape"] = bInt(1)
  if noSeed: args["noseed"] = bInt(1)
  if dualStack: args["want"] = bList(bStr("n4"), bStr("n6"))
  return encodeDhtQuery(transId, "get_peers", args, readOnly)

proc encodeAnnouncePeerQuery*(transId: string, ownId: NodeId,
                               infoHash: NodeId, port: uint16,
                               token: string, impliedPort: bool = false,
                               seed = false, readOnly = false): string =
  ## Encode announce peer query into its wire representation.
  var args = initTable[string, BencodeValue]()
  args["id"] = bStr(nodeIdToStr(ownId))
  args["info_hash"] = bStr(nodeIdToStr(infoHash))
  args["port"] = bInt(port.int64)
  args["token"] = bStr(token)
  if impliedPort:
    args["implied_port"] = bInt(1)
  if seed: args["seed"] = bInt(1)
  return encodeDhtQuery(transId, "announce_peer", args, readOnly)

proc encodeGetItemQuery*(transId: string, ownId, target: NodeId,
                         afterSeq = -1'i64, readOnly = false): string =
  ## Request the item at target, optionally suppressing older mutable values.
  var args = {"id": bStr(nodeIdToStr(ownId)), "target": bStr(nodeIdToStr(target))}.toTable
  if afterSeq >= 0: args["seq"] = bInt(afterSeq)
  encodeDhtQuery(transId, "get", args, readOnly)

proc encodePutItemQuery*(transId: string, ownId: NodeId, item: DhtItem,
                         token: string, cas = -1'i64, readOnly = false): string =
  ## Encode a signed or immutable publication using a get response token.
  var args = {"id": bStr(nodeIdToStr(ownId)), "token": bStr(token)}.toTable
  args.writeItem(item, true)
  if cas >= 0: args["cas"] = bInt(cas)
  encodeDhtQuery(transId, "put", args, readOnly)

proc encodeSampleQuery*(transId: string, ownId, target: NodeId,
                        readOnly = false, dualStack = false): string =
  ## Request a BEP 51 sample from one storage node.
  var args = {"id": bStr(nodeIdToStr(ownId)), "target": bStr(nodeIdToStr(target))}.toTable
  if dualStack: args["want"] = bList(bStr("n4"), bStr("n6"))
  encodeDhtQuery(transId, "sample_infohashes", args, readOnly)

# Response builders

proc addCompactNodeList(resp: var Table[string, BencodeValue],
                        nodes: seq[CompactNodeInfo]) =
  ## Encode and add compact nodes split by IP version (BEP 32).
  var nodesStr = ""
  var nodes6Str = ""
  for n in nodes:
    if isIpv6(n.ip):
      nodes6Str.add(encodeCompactNode6(n))
    else:
      nodesStr.add(encodeCompactNode(n))
  if nodesStr.len > 0:
    resp["nodes"] = bStr(nodesStr)
  if nodes6Str.len > 0:
    resp["nodes6"] = bStr(nodes6Str)

proc encodeCompactPeerValue(ip: string, port: uint16): string =
  ## Encode a single peer as compact binary (6 bytes IPv4 or 18 bytes IPv6).
  if isIpv6(ip):
    result = newStringOfCap(18)
    let words = parseIpv6Words(ip)
    for w in words:
      writeUint16BE(result, w)
  else:
    result = newStringOfCap(6)
    let ipBytes = parseIpv4(ip)
    for b in ipBytes:
      result.add(char(b))
  writeUint16BE(result, port)

proc encodePingResponse*(transId: string, ownId: NodeId): string =
  ## Encode ping response into its wire representation.
  var resp = initTable[string, BencodeValue]()
  resp["id"] = bStr(nodeIdToStr(ownId))
  return encodeDhtResponse(transId, resp)

proc encodeFindNodeResponse*(transId: string, ownId: NodeId,
                              nodes: seq[CompactNodeInfo]): string =
  ## Encode find node response into its wire representation.
  var resp = initTable[string, BencodeValue]()
  resp["id"] = bStr(nodeIdToStr(ownId))
  resp.addCompactNodeList(nodes)
  return encodeDhtResponse(transId, resp)

proc encodeGetPeersResponse*(transId: string, ownId: NodeId,
                              token: string,
                              peers: seq[tuple[ip: string, port: uint16]] = @[],
                              nodes: seq[CompactNodeInfo] = @[],
                              filters = DhtFilters()): string =
  ## Encode get peers response into its wire representation.
  var resp = initTable[string, BencodeValue]()
  resp["id"] = bStr(nodeIdToStr(ownId))
  if token.len > 0: resp["token"] = bStr(token)
  if filters.peers.len == 256 and filters.seeds.len == 256:
    resp["BFpe"] = bStr(filters.peers)
    resp["BFsd"] = bStr(filters.seeds)

  if peers.len > 0:
    var values: seq[BencodeValue]
    for p in peers:
      let encoded = encodeCompactPeerValue(p.ip, p.port)
      values.add(bStr(encoded))
    if values.len > 0:
      resp["values"] = BencodeValue(kind: bkList, listVal: values)
  resp.addCompactNodeList(nodes)

  return encodeDhtResponse(transId, resp)

proc encodeGetItemResponse*(transId: string, ownId: NodeId, token: string,
                            item: DhtItem, nodes: seq[CompactNodeInfo] = @[],
                            afterSeq = -1'i64): string =
  ## Include token and both routing keys even on a miss or suppressed value.
  var fields = {"id": bStr(nodeIdToStr(ownId)), "token": bStr(token),
                "nodes": bStr(""), "nodes6": bStr("")}.toTable
  fields.writeItem(item, false, afterSeq)
  fields.addCompactNodeList(nodes)
  result = encodeDhtResponse(transId, fields)
  if result.len > DhtPacketLimit and nodes.len > 0:
    fields["nodes"] = bStr("")
    fields["nodes6"] = bStr("")
    result = encodeDhtResponse(transId, fields)

proc encodeSampleResponse*(transId: string, ownId: NodeId, sample: DhtSamples,
                           nodes: seq[CompactNodeInfo] = @[]): string =
  ## Fit a compact random sample and nearby contacts within BEP 32's budget.
  var fields = {"id": bStr(nodeIdToStr(ownId)), "num": bInt(sample.total),
                "interval": bInt(sample.interval), "samples": bStr("")}.toTable
  fields.addCompactNodeList(nodes)
  let room = max(0, DhtPacketLimit - encodeDhtResponse(transId, fields).len - 3)
  var packed = ""
  for i in 0 ..< min(sample.hashes.len, min(DhtMaxSamples, room div 20)):
    packed.add(nodeIdToStr(sample.hashes[i]))
  fields["samples"] = bStr(packed)
  encodeDhtResponse(transId, fields)

# Message parser

proc appendDecoded[T](dest: var seq[T], decoded: sink seq[T]) =
  # Adopt the first batch outright. Later batches transfer each owned IP.
  if dest.len == 0:
    dest = move(decoded)
  else:
    for item in decoded.mitems: dest.add(move(item))

proc decodeDhtMessage*(data: string): DhtMessage =
  ## Decode a KRPC message from bencoded data.
  let root = decode(data)
  if root.kind != bkDict:
    raise newException(ValueError, "DHT message not a dict")

  let tNode = root.getOrDefault("t")
  if tNode != nil and tNode.kind == bkStr:
    result.transactionId = tNode.strVal

  let yNode = root.getOrDefault("y")
  if yNode == nil or yNode.kind != bkStr:
    raise newException(ValueError, "missing message type")

  case yNode.strVal
  of "q":
    # Query
    result = DhtMessage(isQuery: true, transactionId: result.transactionId,
                        readOnly: root.optInt("ro") == 1, cas: -1)
    let qNode = root.getOrDefault("q")
    if qNode != nil and qNode.kind == bkStr:
      result.queryType = qNode.strVal
    let aNode = root.getOrDefault("a")
    if aNode != nil and aNode.kind == bkDict:
      result.scrape = aNode.optInt("scrape") == 1
      result.noSeed = aNode.optInt("noseed") == 1
      result.seed = aNode.optInt("seed") == 1
      for family in aNode.optStrList("want"):
        if family == "n4": result.want4 = true
        if family == "n6": result.want6 = true
      if result.queryType in ["put", "get"]: result.decodeItem(aNode, data)
      let idNode = aNode.getOrDefault("id")
      if idNode != nil and idNode.kind == bkStr and idNode.strVal.len == NodeIdLen:
        result.hasId = true
        result.queryerId = strToNodeId(idNode.strVal)
      let targetNode = aNode.getOrDefault("target")
      if targetNode != nil and targetNode.kind == bkStr and targetNode.strVal.len == NodeIdLen:
        result.hasTarget = true
        result.targetId = strToNodeId(targetNode.strVal)
      let ihNode = aNode.getOrDefault("info_hash")
      if ihNode != nil and ihNode.kind == bkStr and ihNode.strVal.len == NodeIdLen:
        result.hasInfoHash = true
        result.infoHash = strToNodeId(ihNode.strVal)
      let portNode = aNode.getOrDefault("port")
      if portNode != nil and portNode.kind == bkInt:
        result.rawAnnouncePort = portNode.intVal
        if portNode.intVal >= 1 and portNode.intVal <= 65535:
          result.announcePort = portNode.intVal.uint16
        else:
          result.announcePort = 0  # Invalid port — don't silently wrap
      let tokenNode = aNode.getOrDefault("token")
      if tokenNode != nil and tokenNode.kind == bkStr:
        result.token = tokenNode.strVal
      let ipNode = aNode.getOrDefault("implied_port")
      if ipNode != nil and ipNode.kind == bkInt:
        result.impliedPort = ipNode.intVal != 0

  of "r":
    # Response
    result = DhtMessage(isQuery: false, transactionId: result.transactionId)
    let rNode = root.getOrDefault("r")
    if rNode != nil and rNode.kind == bkDict:
      if "v" in rNode or "seq" in rNode: result.decodeItem(rNode, data)
      let bfpe = rNode.optStr("BFpe")
      let bfsd = rNode.optStr("BFsd")
      if bfpe.len == 256 and bfsd.len == 256:
        result.filters = DhtFilters(peers: bfpe, seeds: bfsd)
      let sampleNode = rNode.getOrDefault("samples")
      if sampleNode != nil and sampleNode.kind == bkStr and
          "interval" in rNode and rNode["interval"].kind == bkInt and
          "num" in rNode and rNode["num"].kind == bkInt:
        let packed {.cursor.} = sampleNode.strVal
        let interval = rNode["interval"].intVal
        let total = rNode["num"].intVal
        let count = packed.len div NodeIdLen
        if packed.len mod NodeIdLen == 0 and packed.len <= DhtPacketLimit and
            interval in 0..DhtMaxSampleInterval and total >= count and total <= high(int):
          result.samples = DhtSamples(supported: true, interval: interval.int, total: total.int,
                                      hashes: newSeq[NodeId](count))
          if count > 0:
            # Each wire entry is exactly one fixed-size byte array.
            static: doAssert sizeof(NodeId) == NodeIdLen
            copyMem(addr result.samples.hashes[0], unsafeAddr packed[0], packed.len)
      let idNode = rNode.getOrDefault("id")
      if idNode != nil and idNode.kind == bkStr and idNode.strVal.len == NodeIdLen:
        result.responderId = strToNodeId(idNode.strVal)
      let nodesNode = rNode.getOrDefault("nodes")
      if nodesNode != nil and nodesNode.kind == bkStr:
        result.nodes = decodeCompactNodes(nodesNode.strVal)
      # BEP 32: IPv6 compact nodes
      let nodes6Node = rNode.getOrDefault("nodes6")
      if nodes6Node != nil and nodes6Node.kind == bkStr:
        result.nodes.appendDecoded(decodeCompactNodes6(nodes6Node.strVal))
      let valuesNode = rNode.getOrDefault("values")
      if valuesNode != nil and valuesNode.kind == bkList:
        # BEP 32: each list element is one compact endpoint. A longer
        # blob is ambiguous (e.g. 36 bytes could be six IPv4 or two IPv6
        # peers). Never invent IPv4 endpoints by splitting such a value.
        for v in valuesNode.listVal:
          if v.kind == bkStr:
            if v.strVal.len == 18:
              # 18 bytes: single IPv6 compact peer (16 IP + 2 port)
              result.values.appendDecoded(decodeCompactPeers6(v.strVal))
            elif v.strVal.len == 6:
              # 6 bytes: single IPv4 compact peer (4 IP + 2 port)
              result.values.appendDecoded(decodeCompactPeers(v.strVal))
      # Nonstandard values6 compatibility: the separate key explicitly
      # identifies IPv6, so each list element may pack multiple peers.
      let values6Node = rNode.getOrDefault("values6")
      if values6Node != nil and values6Node.kind == bkList:
        for v in values6Node.listVal:
          if v.kind == bkStr:
            result.values.appendDecoded(decodeCompactPeers6(v.strVal))
      let tokenNode = rNode.getOrDefault("token")
      if tokenNode != nil and tokenNode.kind == bkStr:
        result.respToken = tokenNode.strVal

  of "e":
    # Error
    result = DhtMessage(isQuery: false, transactionId: result.transactionId)
    let eNode = root.getOrDefault("e")
    if eNode != nil and eNode.kind == bkList and eNode.listVal.len >= 2:
      if eNode.listVal[0].kind == bkInt:
        result.errorCode = eNode.listVal[0].intVal.int
      if eNode.listVal[1].kind == bkStr:
        result.errorMsg = eNode.listVal[1].strVal

  else:
    raise newException(ValueError, "unknown message type: " & yNode.strVal)

# Token generation for announce validation
proc generateToken*(ip: string, secret: string): string =
  ## Generate a token for a peer to use in announce_peer.
  let data = ip & secret
  let hash = sha1(data)
  result = newStringOfCap(4)
  for i in 0 ..< 4:
    result.add(char(hash[i]))

proc validateToken*(token: string, ip: string, secret: string, prevSecret: string): bool =
  ## Validate a token from announce_peer (check against current and previous secret).
  if token == generateToken(ip, secret):
    return true
  if prevSecret.len > 0 and token == generateToken(ip, prevSecret):
    return true
  return false

# Peer storage for DHT
const MaxStoredInfoHashes* = 1024  ## Max distinct swarms in a DHT peer store.
const DhtPeerTtl* = 1800.0       ## Lifetime of an advertised endpoint in seconds.

type
  DhtPeerStore* = object
    peers*: Table[NodeId, seq[tuple[ip: string, port: uint16, addedAt: float]]]
    seeds: HashSet[tuple[infoHash: NodeId, ip: string]]

proc addPeer*(store: var DhtPeerStore, infoHash: NodeId,
              ip: string, port: uint16, seed = false, now = epochTime()) =
  ## Store one address per swarm. Port and seed status follow the latest announce.
  if port == 0: return
  let endpoint = unmapIpv4(ip)
  let host = if isIpv6(endpoint): canonicalizeIpv6(endpoint) else: endpoint
  if infoHash notin store.peers:
    if store.peers.len >= MaxStoredInfoHashes: return
    store.peers[infoHash] = @[]
  if seed: store.seeds.incl((infoHash, host))
  else: store.seeds.excl((infoHash, host))
  for existing in store.peers[infoHash].mitems:
    if existing.ip == host:
      existing.port = port
      existing.addedAt = now
      return
  if store.peers[infoHash].len >= MaxPeersPerInfoHash:
    var oldest = 0
    for i, peer in store.peers[infoHash]:
      if peer.addedAt < store.peers[infoHash][oldest].addedAt: oldest = i
    store.seeds.excl((infoHash, store.peers[infoHash][oldest].ip))
    store.peers[infoHash].del(oldest)
  store.peers[infoHash].add((host, port, now))

proc getPeers*(store: DhtPeerStore, infoHash: NodeId, noSeed = false,
               now = epochTime()): seq[tuple[ip: string, port: uint16]] =
  ## Return unexpired endpoints, optionally excluding announced seeds.
  if infoHash in store.peers:
    for p in store.peers[infoHash]:
      if now - p.addedAt < DhtPeerTtl and (not noSeed or (infoHash, p.ip) notin store.seeds):
        result.add((p.ip, p.port))

proc expirePeers*(store: var DhtPeerStore, ttlSec: float) =
  ## Remove peers older than ttlSec seconds.
  let cutoff = epochTime() - ttlSec
  var emptyHashes: seq[NodeId]
  for hash, peers in store.peers.mpairs:
    # Preserve announce order and reuse the endpoint buffers on maintenance.
    var kept = 0
    for i in 0 ..< peers.len:
      if peers[i].addedAt >= cutoff:
        if i != kept: peers[kept] = move(peers[i])
        inc kept
      else:
        store.seeds.excl((hash, peers[i].ip))
    if kept == 0: emptyHashes.add(hash)
    else: peers.setLen(kept)
  for h in emptyHashes:
    store.peers.del(h)

proc addScrapeIp*(bloom: var string, ip: string) =
  ## Insert the packed IP address into a BEP 33 filter, excluding the port.
  if bloom.len == 0: bloom = newString(256)
  if bloom.len != 256: raise newException(ValueError, "invalid BEP 33 filter size")
  let packed = encodeCompactPeerValue(unmapIpv4(ip), 0)
  let digest = sha1(unsafeAddr packed[0], packed.len - 2)
  for i in [0, 2]:
    let bit = (digest[i].int or (digest[i+1].int shl 8)) and 2047
    let index = bit shr 3
    bloom[index] = char(ord(bloom[index]) or (1 shl (bit and 7)))

proc estimateScrape*(bloom: string): float =
  ## Estimate a filter's population. A saturated filter returns the 6000-IP ceiling.
  if bloom.len != 256: return 0
  var zeros = 2048
  for b in bloom: zeros -= countSetBits(b.uint8)
  if zeros == 0: return 6000
  if zeros == 2048: return 0
  ln(zeros.float / 2048.0) / (2 * ln(1.0 - 1.0 / 2048.0))

proc mergeFilters*(into: var DhtFilters, other: DhtFilters): bool =
  ## Merge valid paired filters without counting duplicate IPs multiple times.
  if other.seeds.len != 256 or other.peers.len != 256: return false
  if into.seeds.len != 256 or into.peers.len != 256:
    into = other
  else:
    for i in 0 ..< 256:
      into.seeds[i] = char(ord(into.seeds[i]) or ord(other.seeds[i]))
      into.peers[i] = char(ord(into.peers[i]) or ord(other.peers[i]))
  true

proc scrapeFilters*(store: DhtPeerStore, infoHash: NodeId, now = epochTime()): DhtFilters =
  ## Build separate peer and seed filters, omitting both for a missing swarm.
  if infoHash notin store.peers: return
  for peer in store.peers[infoHash]:
    if now - peer.addedAt >= DhtPeerTtl: continue
    if result.seeds.len == 0:
      result.seeds = newString(256)
      result.peers = newString(256)
    if (infoHash, peer.ip) in store.seeds: result.seeds.addScrapeIp(peer.ip)
    else: result.peers.addScrapeIp(peer.ip)

proc sampleInfohashes*(store: DhtPeerStore, now = epochTime()): DhtSamples =
  ## Draw an unbiased, bounded sample of live peer-store keys on demand.
  ## No cached subset is used, so interval is zero.
  result.supported = true
  # Read-only borrow. mpairs yields each endpoint list by reference, whereas
  # ordinary pairs copies every stored address even if the first one is live.
  var entries {.cursor.} = store.peers
  for target, peers in entries.mpairs:
    var live = false
    for peer in peers:
      if now - peer.addedAt < DhtPeerTtl:
        live = true
        break
    if not live: continue
    inc result.total
    if result.hashes.len < DhtMaxSamples: result.hashes.add(target)
    else:
      let choice = btRand(result.total)
      if choice < result.hashes.len: result.hashes[choice] = target
