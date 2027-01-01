## KRPC responder. Only the socket's single drain task calls these helpers.
## Network I/O is outside the routing and storage lock.

proc requestedContacts(service: DhtService, request: DhtMessage, target: NodeId,
                       ipv6: bool, both = false): seq[CompactNodeInfo] =
  let explicit = request.want4 or request.want6
  let now = epochTime()
  var v4, v6: seq[DhtNode]
  withSpinLock(service.dhtSpinLock):
    if both or request.want4 or (not explicit and not ipv6):
      v4 = service.dhtRoutingTable.findReferrals(target, request.queryerId, now)
    if both or request.want6 or (not explicit and ipv6):
      v6 = service.dhtRoutingTable6.findReferrals(target, request.queryerId, now)
  result = newSeqOfCap[CompactNodeInfo](v4.len + v6.len)
  var families = [move(v4), move(v6)]
  for contacts in families.mitems:
    for node in contacts.mitems:
      result.add(CompactNodeInfo(id: node.id, ip: move(node.ip), port: node.port))

proc peerReply(service: DhtService, msg: DhtMessage, ip: string): string =
  let ipv6 = isIpv6(ip)
  let own = service.dhtIdentity()
  var token: string
  var peers: seq[CompactPeer]
  var filters: DhtFilters
  withSpinLock(service.dhtSpinLock):
    if msg.infoHash in service.dhtPeerStore.peers or
        service.dhtPeerStore.peers.len < MaxStoredInfoHashes:
      token = generateToken(ip, service.dhtSecret)
    let extended = not service.features.disableScrape
    peers = service.dhtPeerStore.getPeers(msg.infoHash, extended and msg.noSeed)
    if extended and msg.scrape: filters = service.dhtPeerStore.scrapeFilters(msg.infoHash)
  # BEP 32's want flags govern nodes, not the family of compact peers.
  var kept = 0
  for i in 0 ..< peers.len:
    if isIpv6(peers[i].ip) == ipv6:
      if kept != i: peers[kept] = move(peers[i])
      inc kept
  peers.setLen(kept)
  let width = if ipv6: 21 else: 8
  var nodes: seq[CompactNodeInfo]
  if peers.len == 0 or msg.want4 or msg.want6:
    nodes = service.requestedContacts(msg, msg.infoHash, ipv6)
    if filters.seeds.len > 0 and nodes.len > 0:
      # Reserve both compact node key prefixes and at least one requested
      # peer. Keep results from both families when the full set won't fit.
      let base = encodeGetPeersResponse(msg.transactionId, own, token, filters = filters)
      var room = DhtPacketLimit - base.len - 24
      if peers.len > 0: room -= width + 10
      var fitted: seq[CompactNodeInfo]
      for node in nodes.mitems:
        let cost = if isIpv6(node.ip): 38 else: 26
        if cost <= room:
          fitted.add(move(node))
          room -= cost
      nodes = move fitted
  result = encodeGetPeersResponse(msg.transactionId, own, token,
                                  nodes = nodes, filters = filters)
  if peers.len > 0:
    let room = max(0, DhtPacketLimit - result.len - 10)
    peers.setLen(min(peers.len, min(50, room div width)))
    if peers.len > 0:
      result = encodeGetPeersResponse(msg.transactionId, own, token, peers, nodes, filters)

proc itemProblem(tid: string, code: int): string =
  let text = case code
    of 202: "item store full"
    of 205: "value too large"
    of 206: "invalid signature"
    of 207: "salt too large"
    of 301: "CAS mismatch"
    of 302: "sequence not newer"
    else: "invalid DHT item"
  encodeDhtError(tid, code, text)

proc queryReply(service: DhtService, msg: DhtMessage, ip: string, port: uint16): string =
  let tid = msg.transactionId
  if (service.features.disableItems and msg.queryType in ["get", "put"]) or
      (service.features.disableSampleReplies and msg.queryType == "sample_infohashes"):
    return encodeDhtError(tid, 204, "method unknown")
  let own = service.dhtIdentity()
  if not msg.hasId or (msg.queryType in ["get_peers", "announce_peer"] and not msg.hasInfoHash) or
      (msg.queryType in ["find_node", "get", "sample_infohashes"] and not msg.hasTarget):
    return encodeDhtError(tid, 203, "missing or invalid identifier")
  if msg.itemError != 0: return itemProblem(tid, msg.itemError)
  case msg.queryType
  of "ping":
    return encodePingResponse(tid, own)
  of "find_node":
    let nodes = service.requestedContacts(msg, msg.targetId, isIpv6(ip))
    return encodeFindNodeResponse(tid, own, nodes)
  of "get_peers":
    return service.peerReply(msg, ip)
  of "sample_infohashes":
    var sample: DhtSamples
    withSpinLock(service.dhtSpinLock):
      sample = service.dhtPeerStore.sampleInfohashes()
    let nodes = service.requestedContacts(msg, msg.targetId, isIpv6(ip))
    return encodeSampleResponse(tid, own, sample, nodes)
  of "get":
    var item: DhtItem
    var token: string
    withSpinLock(service.dhtSpinLock):
      item = service.dhtItems.lookupItem(msg.targetId)
      token = generateToken(ip, service.dhtSecret)
    let nodes = service.requestedContacts(msg, msg.targetId, isIpv6(ip), both = true)
    let afterSeq = if msg.hasSequence: msg.item.sequence else: -1'i64
    return encodeGetItemResponse(tid, own, token, item, nodes, afterSeq)
  of "announce_peer", "put":
    var allowed: bool
    withSpinLock(service.dhtSpinLock):
      allowed = validateToken(msg.token, ip, service.dhtSecret, service.dhtPrevSecret)
    if not allowed: return encodeDhtError(tid, 203, "bad token")
    if msg.queryType == "put":
      var code: int
      withSpinLock(service.dhtSpinLock):
        code = service.dhtItems.storeItem(msg.item, msg.cas)
      if code != 0: return itemProblem(tid, code)
    else:
      let endpoint = if msg.impliedPort: port else: msg.announcePort
      if endpoint == 0: return encodeDhtError(tid, 203, "invalid port")
      withSpinLock(service.dhtSpinLock):
        service.dhtPeerStore.addPeer(msg.infoHash, ip, endpoint,
                                     msg.seed and not service.features.disableScrape)
    return encodePingResponse(tid, own)
  else:
    return encodeDhtError(tid, 204, "method unknown")
