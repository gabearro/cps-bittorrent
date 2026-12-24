## Shared utilities for the BitTorrent client library.
##
## Contains: PRNG, CRC32C, IP parsing, compact peer format,
## hex encoding/decoding helpers.

import std/[bitops, strutils]
from std/net import parseIpAddress, IpAddressFamily
import cps/private/xorshift
export xorshift

# Thread-local PRNG — lazy-initialized per thread to avoid
# data races when CPS tasks run on MT scheduler workers.
var defaultRng {.threadvar.}: XorShift32
var defaultRngReady {.threadvar.}: bool

proc ensureRng() {.inline.} =
  if not defaultRngReady:
    # Epoch milliseconds no longer fit in uint32. A direct float
    # conversion saturates on ARM64, repeating the same first uTP ID
    # on every restart. The runtime converts to int64 before masking.
    defaultRng = initXorShift32(seedFromTime())
    defaultRngReady = true

proc btRand*(bound: int): int =
  ## Thread-safe random in [0, bound) using the thread-local PRNG.
  ensureRng()
  defaultRng.rand(bound)

proc btRandU32*(): uint32 =
  ## Thread-safe random uint32 using the thread-local PRNG.
  ensureRng()
  defaultRng.next()

# ============================================================
# CRC32C (Castagnoli polynomial 0x1EDC6F41)
# ============================================================

const Crc32cTable*: array[256, uint32] = block:
  var t: array[256, uint32]
  for i in 0 .. 255:
    var crc = uint32(i)
    for _ in 0 .. 7:
      if (crc and 1) != 0:
        crc = (crc shr 1) xor 0x82F63B78'u32
      else:
        crc = crc shr 1
    t[i] = crc
  t

proc crc32c*(data: openArray[byte]): uint32 =
  ## Compute a CRC-32C checksum.
  result = 0xFFFFFFFF'u32
  for b in data:
    result = (result shr 8) xor Crc32cTable[(result xor uint32(b)) and 0xFF]
  result = result xor 0xFFFFFFFF'u32

# ============================================================
# IPv4 parsing
# ============================================================

proc parseIpv4*(ip: string): array[4, byte] =
  ## Parse dotted-decimal IPv4. Invalid addresses return four zero bytes.
  var octets: array[4, byte]
  var idx, digits, octet: int
  for c in ip:
    if c == '.':
      if digits == 0 or idx == 3: return
      octets[idx] = byte(octet)
      inc idx
      digits = 0
      octet = 0
    elif c in {'0'..'9'}:
      if digits > 0 and octet == 0: return
      octet = octet * 10 + (ord(c) - ord('0'))
      if octet > 255: return
      inc digits
    else:
      return
  if idx == 3 and digits > 0:
    octets[3] = byte(octet)
    return octets

proc ipv4ToString*(b: array[4, byte]): string =
  ## Format an IPv4 address as dotted-decimal text.
  $b[0] & "." & $b[1] & "." & $b[2] & "." & $b[3]

proc unmapIpv4*(ip: string): string =
  ## Dual-stack sockets can report IPv4 peers as ::ffff:a.b.c.d. Compact
  ## peer lists can represent the same address as ::ffff:aabb:ccdd.
  if ip.len < 7 or ip[0] notin {':', '0'} or ':' notin ip:
    return ip
  try:
    let address = parseIpAddress(ip)
    if address.family == IpAddressFamily.IPv6:
      let bytes = address.address_v6
      for i in 0 ..< 10:
        if bytes[i] != 0: return ip
      if bytes[10] == 255 and bytes[11] == 255:
        return ipv4ToString([bytes[12], bytes[13], bytes[14], bytes[15]])
  except ValueError:
    discard
  ip

# ============================================================
# IPv6 parsing and canonicalization (RFC 5952)
# ============================================================

proc parseIpv6Words*(ip: string): array[8, uint16] =
  ## Parse eight network-order groups, including embedded IPv4 and brackets.
  let raw = if ip.len >= 2 and ip[0] == '[' and ip[^1] == ']': ip[1 .. ^2] else: ip
  let address = parseIpAddress(raw)
  if address.family != IpAddressFamily.IPv6:
    raise newException(ValueError, "expected an IPv6 address")
  for i in 0 ..< 8:
    result[i] = (uint16(address.address_v6[2*i]) shl 8) or address.address_v6[2*i+1]

proc canonicalizeIpv6*(ip: string): string =
  ## Canonicalize an IPv6 address to RFC 5952 compressed form.
  ## Handles expanded, partially compressed, and already compressed forms.
  ## Returns the input unchanged if it does not look like IPv6.
  if ':' notin ip:
    return ip
  let groups = parseIpv6Words(ip)

  # Find longest run of consecutive zero groups (RFC 5952 section 4.2.3)
  var bestStart = -1
  var bestLen = 0
  var curStart = -1
  var curLen = 0
  for i in 0 ..< 8:
    if groups[i] == 0:
      if curStart < 0:
        curStart = i
        curLen = 1
      else:
        curLen += 1
    else:
      if curLen > bestLen and curLen >= 2:
        bestStart = curStart
        bestLen = curLen
      curStart = -1
      curLen = 0
  if curLen > bestLen and curLen >= 2:
    bestStart = curStart
    bestLen = curLen

  # Build compressed output
  result = ""
  var i = 0
  var needSep = false
  while i < 8:
    if i == bestStart:
      result.add("::")
      i += bestLen
      needSep = false
    else:
      if needSep:
        result.add(':')
      let hexStr = groups[i].toHex.strip(leading = true, trailing = false, chars = {'0'})
      if hexStr.len == 0:
        result.add('0')
      else:
        result.add(hexStr)
      needSep = true
      i += 1
  # Lowercase for consistency
  result = result.toLowerAscii()

# ============================================================
# IPv6 detection
# ============================================================

proc isIpv6*(ip: string): bool {.inline.} =
  ## Quick check: IPv6 addresses contain colons.
  ':' in ip

# ============================================================
# Compact peer format (6 bytes per IPv4 peer: 4 IP + 2 port BE)
# ============================================================

type CompactPeer* = tuple[ip: string, port: uint16]

proc decodeCompactPeers*(data: string): seq[CompactPeer] =
  ## Decode compact peer format (6 bytes per peer: 4 IP + 2 port).
  if data.len mod 6 != 0:
    return @[]
  let count = data.len div 6
  result = newSeqOfCap[CompactPeer](count)
  for i in 0 ..< count:
    let offset = i * 6
    let ip = $data[offset].byte & "." & $data[offset+1].byte & "." &
             $data[offset+2].byte & "." & $data[offset+3].byte
    let port = (uint16(data[offset+4].byte) shl 8) or uint16(data[offset+5].byte)
    result.add((ip, port))

proc encodeCompactPeers*(peers: seq[CompactPeer]): string =
  ## Encode peers in compact format (6 bytes per IPv4 peer).
  result = newStringOfCap(peers.len * 6)
  for peer in peers:
    let parts = peer.ip.split('.')
    if parts.len != 4:
      continue
    for p in parts:
      result.add(char(parseInt(p).byte))
    result.add(char((peer.port shr 8).byte))
    result.add(char((peer.port and 0xFF).byte))

proc decodeCompactPeers6*(data: string): seq[CompactPeer] =
  ## Decode compact IPv6 peer format (18 bytes per peer: 16 IP + 2 port).
  if data.len mod 18 != 0:
    return @[]
  let count = data.len div 18
  result = newSeqOfCap[CompactPeer](count)
  for i in 0 ..< count:
    let offset = i * 18
    var words: array[8, uint16]
    for w in 0 ..< 8:
      words[w] = (uint16(data[offset + w*2].byte) shl 8) or uint16(data[offset + w*2 + 1].byte)
    # Build expanded IPv6 string then canonicalize
    var parts: seq[string]
    for w in words:
      parts.add(w.int.toHex(4).toLowerAscii())
    let ip = canonicalizeIpv6(parts.join(":"))
    let port = (uint16(data[offset+16].byte) shl 8) or uint16(data[offset+17].byte)
    result.add((ip, port))

proc encodeCompactPeers6*(peers: seq[CompactPeer]): string =
  ## Encode peers in compact IPv6 format (18 bytes per peer).
  result = newStringOfCap(peers.len * 18)
  for peer in peers:
    let words = parseIpv6Words(peer.ip)
    for w in words:
      result.add(char((w shr 8) and 0xFF))
      result.add(char(w and 0xFF))
    result.add(char((peer.port shr 8).byte))
    result.add(char((peer.port and 0xFF).byte))

# ============================================================
# Hex encoding/decoding
# ============================================================

proc hexDigitToInt*(c: char): int {.inline.} =
  ## Decode one hexadecimal digit.
  case c
  of '0'..'9': ord(c) - ord('0')
  of 'a'..'f': ord(c) - ord('a') + 10
  of 'A'..'F': ord(c) - ord('A') + 10
  else: 0

proc hexToBytes*(hex: string): seq[byte] =
  ## Decode a hex string to bytes.
  result = newSeq[byte](hex.len div 2)
  for i in 0 ..< result.len:
    result[i] = byte(hexDigitToInt(hex[i * 2]) shl 4 or hexDigitToInt(hex[i * 2 + 1]))

proc bytesToHex*(data: openArray[byte]): string =
  ## Encode bytes as lowercase hex string.
  const hexChars = "0123456789abcdef"
  result = newStringOfCap(data.len * 2)
  for b in data:
    result.add(hexChars[b.int shr 4])
    result.add(hexChars[b.int and 0x0F])

proc percentDecode*(s: string): string =
  ## Simple percent-decoding for URL parameters.
  var i = 0
  while i < s.len:
    if s[i] == '%' and i + 2 < s.len:
      result.add(char(hexDigitToInt(s[i+1]) shl 4 or hexDigitToInt(s[i+2])))
      i += 3
    elif s[i] == '+':
      result.add(' ')
      i += 1
    else:
      result.add(s[i])
      i += 1

# ============================================================
# Wire format helpers
# ============================================================

proc writeUint32BE*(s: var string, v: uint32) =
  ## Write a big-endian uint32 into the destination buffer.
  s.add(char((v shr 24) and 0xFF))
  s.add(char((v shr 16) and 0xFF))
  s.add(char((v shr 8) and 0xFF))
  s.add(char(v and 0xFF))

proc readUint32BE*(data: string, offset: int): uint32 =
  ## Read a big-endian uint32 from the source buffer.
  result = (uint32(data[offset].byte) shl 24) or
           (uint32(data[offset+1].byte) shl 16) or
           (uint32(data[offset+2].byte) shl 8) or
           uint32(data[offset+3].byte)

proc readUint16BE*(data: string, offset: int): uint16 =
  ## Read a big-endian uint16 from the source buffer.
  (uint16(data[offset].byte) shl 8) or uint16(data[offset+1].byte)

proc writeUint16BE*(s: var string, v: uint16) =
  ## Write a big-endian uint16 into the destination buffer.
  s.add(char((v shr 8) and 0xFF))
  s.add(char(v and 0xFF))

proc writeUint64BE*(s: var string, v: uint64) =
  ## Write a big-endian uint64 into the destination buffer.
  s.add(char((v shr 56) and 0xFF))
  s.add(char((v shr 48) and 0xFF))
  s.add(char((v shr 40) and 0xFF))
  s.add(char((v shr 32) and 0xFF))
  s.add(char((v shr 24) and 0xFF))
  s.add(char((v shr 16) and 0xFF))
  s.add(char((v shr 8) and 0xFF))
  s.add(char(v and 0xFF))

proc readUint64BE*(data: string, offset: int): uint64 =
  ## Read a big-endian uint64 from the source buffer.
  for i in 0 ..< 8:
    result = (result shl 8) or uint64(data[offset+i].byte)

proc writeInt32BE*(s: var string, v: int32) =
  ## Write a big-endian int32 into the destination buffer.
  writeUint32BE(s, cast[uint32](v))

proc readInt32BE*(data: string, offset: int): int32 =
  ## Read a big-endian int32 from the source buffer.
  cast[int32](readUint32BE(data, offset))

# ============================================================
# Bitfield popcount
# ============================================================

proc countBitsSet*(bitfield: openArray[byte], totalBits: int): int =
  ## Count the number of set bits in a bitfield, up to totalBits.
  ## Uses hardware popcount via std/bitops when available.
  let fullBytes = totalBits div 8
  for i in 0 ..< fullBytes:
    result += countSetBits(bitfield[i])
  let remainingBits = totalBits mod 8
  if remainingBits > 0 and fullBytes < bitfield.len:
    let mask = byte(0xFF shl (8 - remainingBits))
    result += countSetBits(bitfield[fullBytes] and mask)

# ============================================================
# Safe parseInt wrappers
# ============================================================

proc safeParseInt*(s: string, default: int = 0): int =
  ## Parse an integer string, returning default on failure.
  try:
    result = parseInt(s)
  except ValueError:
    result = default

proc safeParseUint16*(s: string, default: uint16 = 0): uint16 =
  ## Parse a uint16 from string, returning default on failure.
  try:
    result = parseInt(s).uint16
  except ValueError:
    result = default
