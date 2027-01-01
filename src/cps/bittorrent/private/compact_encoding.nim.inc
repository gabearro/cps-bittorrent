## Shared internal encoders for borrowed IPv4 and IPv6 peer lists.

proc packCompactPeers(peers: openArray[CompactPeer]): string =
  result = newStringOfCap(peers.len * 6)
  for peer in peers:
    let octets = parseIpv4(peer.ip)
    if octets != default(array[4, byte]):
      for b in octets: result.add(char(b))
    else:
      # Preserve legacy handling of zero, noncanonical and invalid input.
      let parts = peer.ip.split('.')
      if parts.len != 4: continue
      for p in parts: result.add(char(parseInt(p).byte))
    result.add(char((peer.port shr 8).byte))
    result.add(char((peer.port and 0xFF).byte))

proc packCompactPeers6(peers: openArray[CompactPeer]): string =
  result = newStringOfCap(peers.len * 18)
  for peer in peers:
    let words = parseIpv6Words(peer.ip)
    for w in words:
      result.add(char((w shr 8) and 0xFF))
      result.add(char(w and 0xFF))
    result.add(char((peer.port shr 8).byte))
    result.add(char((peer.port and 0xFF).byte))
