## BEP 40 reference cases and stable connection ordering.
import cps/bittorrent/[peer_priority, utils]

block referenceVectors:
  doAssert crc32c([]) == 0'u32
  doAssert crc32c([0x31'u8, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39]) == 0xe3069283'u32
  # https://www.bittorrent.org/beps/bep_0040.html
  for (ip, rank) in [("98.76.54.32", 0xec2d7224'u32), ("123.213.32.234", 0x99568189'u32)]:
    doAssert peerPriority("123.213.32.10", ip) == rank
    doAssert peerPriority(ip, "123.213.32.10") == rank
  echo "PASS: CRC32C and both BEP 40 IPv4 examples in both directions"

block subnetMasks:
  # /16 peers retain the third byte and alternating bits in the last byte.
  doAssert peerPriority("10.2.3.255", "10.2.1.170") ==
    crc32c([10'u8, 2, 1, 0, 10, 2, 3, 0x55])
  # /48 peers retain the seventh byte. A longer shared prefix extends the mask.
  doAssert peerPriority("2001:db8:1:ffef::ffff", "2001:db8:1:30aa::aaaa") ==
    crc32c([0x20'u8, 1, 0x0d, 0xb8, 0, 1, 0x30, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0x20, 1, 0x0d, 0xb8, 0, 1, 0xff, 0x45, 0, 0, 0, 0, 0, 0, 0x55, 0x55])
  let a = "2001:db8:1:100:100::aaaa"
  let b = "2001:0db8:1:100:200::ffff"
  doAssert peerPriority(a, b) == peerPriority(b, a)
  doAssert peerPriority(a, b) == crc32c([
    0x20'u8, 1, 0x0d, 0xb8, 0, 1, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0,
    0x20, 1, 0x0d, 0xb8, 0, 1, 1, 0, 2, 0, 0, 0, 0, 0, 0x55, 0x55])
  echo "PASS: adjacent IPv4 and IPv6 subnets keep the first differing byte"

block sharedIp:
  let rank = crc32c([0x10'u8, 0x20, 0x30, 0x40])
  doAssert peerPriority("::ffff:192.0.2.9", "192.0.2.9", 0x3040, 0x1020) == rank
  doAssert peerPriority("2001:db8::1", "2001:db8:0::1", 0x1020, 0x3040) == rank
  doAssert peerPriority("192.0.2.9", "2001:db8::1") == UnknownPeerPriority
  echo "PASS: same-address ranks use sorted network-order ports"

block mixedSort:
  var peers: seq[CompactPeer] = @[("10.0.0.1", 6881'u16), ("2001:db8::1", 6882'u16),
                                 ("192.168.1.1", 6883'u16), ("10.0.0.1", 6884'u16)]
  sortByPriority(peers, "192.168.1.1", 1234)
  var previous: uint32
  var ties: seq[uint16]
  for peer in peers:
    let p = peerPriority("192.168.1.1", peer.ip, 1234, peer.port)
    doAssert p >= previous
    previous = p
    if peer.ip == "10.0.0.1": ties.add(peer.port)
  doAssert ties == @[6881'u16, 6884'u16]
  echo "PASS: mixed-family sort is stable for equal ranks"
