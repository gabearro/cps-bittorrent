## Exercise the same sender decoding as the DHT and LSD receive loops.
## Construct sockaddrs in memory with the standard library, without DNS or sockets.
include cps/bittorrent/client
from std/net import parseIpAddress, toSockAddr

proc checkEndpoint(address, expected: string, port: uint16) =
  var storage: Sockaddr_storage
  var length: SockLen
  parseIpAddress(address).toSockAddr(Port(port), storage, length)
  let decoded = extractIpPort(storage, length)
  doAssert decoded.ip == expected, address & " decoded as " & decoded.ip
  doAssert decoded.port == port, address & " port decoded as " & $decoded.port

checkEndpoint("192.0.2.100", "192.0.2.100", 6881)
checkEndpoint("2001:0DB8:0:0:0:0:0:1", "2001:db8::1", 6882)
checkEndpoint("::1", "::1", 8080)
# A dual-stack socket can deliver the same IPv4 endpoint as a mapped address.
checkEndpoint("::ffff:c000:0264", "192.0.2.100", 6881)
checkEndpoint("2001:db8::ffff:c000:264", "2001:db8::ffff:c000:264", 0xfedc)
echo "PASS: IPv4, compressed IPv6, loopback and mapped senders preserve host-order ports"
