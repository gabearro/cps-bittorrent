## BEP 40: Canonical Peer Priority.
##
## Rank peers within a torrent by the CRC32C of two masked addresses in
## network order. Peers sharing an address use their listen ports instead.

import std/algorithm
from std/net import parseIpAddress, IpAddressFamily
import utils

const UnknownPeerPriority* = 0x80000000'u32
  ## Preserve discovery order among unranked peers without putting every
  ## endpoint of the unknown address family ahead of all ranked peers.

proc canonicalPriority[N: static int](a, b: array[N, byte],
                                      ourPort, peerPort: uint16): uint32 =
  var common = 0
  while common < N and a[common] == b[common]: inc common
  if common == N:
    let first = min(ourPort, peerPort)
    let last = max(ourPort, peerPort)
    return crc32c([byte(first shr 8), byte(first and 255),
                   byte(last shr 8), byte(last and 255)])

  # Keep /16 for IPv4 or /48 for IPv6, extending through the first
  # different byte when the endpoints are closer. The sort is identical
  # before and after masking because that byte is preserved in full.
  const minimum = when N == 4: 2 else: 6
  let keep = max(minimum, common + 1)
  let aFirst = a[common] < b[common]
  var pair: array[N * 2, byte]
  for i in 0 ..< N:
    let mask = if i < keep: 0xff'u8 else: 0x55'u8
    pair[i] = (if aFirst: a[i] else: b[i]) and mask
    pair[N+i] = (if aFirst: b[i] else: a[i]) and mask
  crc32c(pair)

proc peerPriority*(ourIp, peerIp: string, ourPort, peerPort: uint16): uint32 =
  ## Compute the symmetric BEP 40 rank. Mixed families have no shared
  ## address pair and receive the neutral rank.
  let a = parseIpAddress(unmapIpv4(ourIp))
  let b = parseIpAddress(unmapIpv4(peerIp))
  if a.family != b.family: return UnknownPeerPriority
  if a.family == IpAddressFamily.IPv4:
    canonicalPriority(a.address_v4, b.address_v4, ourPort, peerPort)
  else:
    canonicalPriority(a.address_v6, b.address_v6, ourPort, peerPort)

proc peerPriority*(ourIp, peerIp: string): uint32 =
  ## Compute the rank when the listen ports are unknown.
  peerPriority(ourIp, peerIp, 0, 0)

proc sortByPriority*(peers: var seq[CompactPeer], ourIp: string, ourPort = 0'u16) =
  ## Sort peers by ascending canonical rank. Equal ranks keep input order.
  var keyed = newSeqOfCap[(uint32, int)](peers.len)
  for i, peer in peers:
    keyed.add((peerPriority(ourIp, peer.ip, ourPort, peer.port), i))
  keyed.sort(proc(a, b: (uint32, int)): int = cmp(a[0], b[0]))
  var sorted = newSeq[CompactPeer](peers.len)
  for i in 0 ..< keyed.len:
    sorted[i] = peers[keyed[i][1]]
  peers = sorted
