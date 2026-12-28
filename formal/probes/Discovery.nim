## Synthetic DHT transactions. No socket is created and no cache file is opened.
include cps/bittorrent/client
from std/net import parseIpAddress, toSockAddr

proc fixtureId(n: int): NodeId =
  result[0] = byte(n)
  result[^1] = 1

proc fixtureNode(v6: bool, n: int): DhtNode =
  let ip = if v6: "2001:db8::" & $n else: "192.0.2." & $n
  DhtNode(id: fixtureId(n), ip: ip, port: 6881)

proc deliver(service: DhtService, node: DhtNode, data: string) =
  var packet = RawDatagram(data: data)
  parseIpAddress(node.ip).toSockAddr(Port(node.port), packet.srcAddr, packet.addrLen)
  service.dhtProcessRecvBatch([packet])

proc summarize(reply: DhtMessage): string =
  # Compare contact sets by family. Wire order is immaterial. Keep duplicates.
  var ids: array[bool, seq[int]]
  for contact in reply.nodes:
    ids[isIpv6(contact.ip)].add(int(contact.id[0]))
  for family in [false, true]:
    ids[family].sort()
  "v4[" & ids[false].join(",") & "] v6[" & ids[true].join(",") & "]"

proc observe(trace: string): string =
  let service = newDhtService()
  defer: service.dhtCleanup()
  service.dhtNodeId = fixtureId(255)
  service.dhtRoutingTable = newRoutingTable(service.dhtNodeId)
  service.dhtRoutingTable6 = newRoutingTable(service.dhtNodeId)
  let now = epochTime()
  var snapshot = DhtSnapshot(id: service.dhtNodeId)
  for token in trace.splitWhitespace():
    let fields = token.split(':')
    let v6 = fields[0][^1] == '6'
    let kind = fields[0][0 .. ^2]
    let n = parseInt(fields[1])
    var node = fixtureNode(v6, n)
    if kind != "cache" and snapshot.contacts.len > 0:
      service.installRoutes(decodeDhtSnapshot(encodeDhtSnapshot(snapshot, now), now))
      snapshot.contacts.setLen(0)
    case kind
    of "cache":
      node.lastSeen = now - parseInt(fields[2]).float
      snapshot.contacts.add(node)
    of "reply":
      let pending = newCpsFuture[DhtMessage]()
      service.dhtRegisterPending(dhtPendingKey("aa", node.ip, node.port.int), pending)
      service.deliver(node, encodePingResponse("aa", node.id))
      doAssert pending.finished and not pending.hasError
    of "ping", "ro":
      service.deliver(node, encodePingQuery("bb", node.id, readOnly = kind == "ro"))
    of "timeout":
      let near = if v6: service.dhtRoutingTable6.findClosest(node.id, 1)
                 else: service.dhtRoutingTable.findClosest(node.id, 1)
      doAssert near.len == 1 and near[0].id == node.id
      service.dhtMarkFailed(near[0])
    of "find", "peers":
      let sender = fixtureNode(v6, parseInt(fields[2]))
      let both = fields.len > 3 and fields[3] == "both"
      let request = if kind == "find":
                      encodeFindNodeQuery("cc", sender.id, node.id, dualStack = both)
                    else:
                      encodeGetPeersQuery("cc", sender.id, node.id, dualStack = both)
      # The receive path records the requester before choosing contacts.
      # With no socket the reply is discarded. Render it again for inspection.
      service.deliver(sender, request)
      let response = service.queryReply(decodeDhtMessage(request), sender.ip, sender.port)
      return summarize(decodeDhtMessage(response))
    else: raise newException(ValueError, "unknown DHT event " & token)
  raise newException(ValueError, "missing DHT request")

for line in stdin.lines:
  echo observe(line)
