## Disposable history of verified public-swarm contacts. The cache binds
## records to the full torrent identity. Only compact addresses, swarm
## routes, successful contribution counts and original timestamps survive.

import std/[os, posix, strutils, times, sets]
import ./[utils, metainfo]

const
  MaxPeerHistory* = 64
  PeerHistoryLifetime* = 6 * 60 * 60
  PeerMagic = "CPS-Peers\x01"
  MaxPeerFile = PeerMagic.len + 104 + MaxPeerHistory * (2 + 8 + 18) + 4

type
  PeerHint* = object
    address*: CompactPeer
    alternate*: bool
    confirmed*: uint8
    seen*: int64

  PeerSnapshot* = object
    found*, pruned*: bool
    peers*: seq[PeerHint]

proc peerCacheKey*(info: TorrentInfo): string =
  ## A private torrent never has a cache path. Bind v2 contacts to the
  ## full hash as well as the negotiated discovery key.
  if info.isPrivate or info.infoHash == default(array[20, byte]): return ""
  info.infoHashHex & bytesToHex(info.infoHashV2)

proc current*(hint: PeerHint, now: int64): bool =
  ## Accept a confirmed endpoint only during the six hours after its
  ## original observation. A clock rollback cannot extend that interval.
  hint.confirmed > 0 and hint.address.port != 0 and hint.seen > 0 and
    hint.seen <= now and hint.seen > now - PeerHistoryLifetime

proc peerCachePath*(directory, key: string): string =
  ## Derive a cache path from a complete public torrent identity.
  if directory.len > 0 and key.len == 104 and key.allCharsInSet(HexDigits):
    return directory / (key & ".peers")

proc encodePeerHistory*(key: string, peers: openArray[PeerHint],
                        now = getTime().toUnix): string =
  ## Serialize the highest-ranked current contacts in caller order.
  if key.len != 104 or not key.allCharsInSet(HexDigits): return
  result = PeerMagic & key
  var seen: HashSet[CompactPeer]
  for hint in peers:
    if seen.len == MaxPeerHistory: break
    if not hint.current(now) or hint.address in seen: continue
    let v6 = ':' in hint.address.ip
    if not v6 and parseIpv4(hint.address.ip) == default(array[4, byte]): continue
    var raw: string
    try:
      raw = if v6: encodeCompactPeers6(@[hint.address]) else: encodeCompactPeers(@[hint.address])
    except ValueError:
      continue
    seen.incl(hint.address)
    result.add(char(ord(v6) + ord(hint.alternate) * 2))
    result.add(char(hint.confirmed))
    result.writeUint64BE(hint.seen.uint64)
    result.add(raw)
  let checksum = crc32c(result.toOpenArrayByte(0, result.high))
  result.writeUint32BE(checksum)

proc decodePeerHistory*(key, raw: string, now = getTime().toUnix): PeerSnapshot =
  ## Reject corrupt or mismatched snapshots as a unit and omit expired contacts.
  if key.len != 104 or raw.len < PeerMagic.len + key.len + 4 or
     raw.len > MaxPeerFile or not raw.startsWith(PeerMagic & key): return
  let last = raw.len - 4
  if raw.readUint32BE(last) != crc32c(raw.toOpenArrayByte(0, last - 1)): return
  var cursor = PeerMagic.len + key.len
  var snapshot = PeerSnapshot(found: true)
  var seen: HashSet[CompactPeer]
  var records = 0
  while cursor < last:
    inc records
    let flags = ord(raw[cursor])
    let size = if (flags and 1) == 1: 18 else: 6
    if records > MaxPeerHistory or flags > 3 or last - cursor < 10 + size: return
    let confirmed = raw[cursor + 1].uint8
    let stamp = raw.readUint64BE(cursor + 2)
    if stamp > high(int64).uint64: return
    let bytes = raw[cursor + 10 ..< cursor + 10 + size]
    cursor += 10 + size
    let address = if size == 18: decodeCompactPeers6(bytes)[0] else: decodeCompactPeers(bytes)[0]
    let hint = PeerHint(address: address, alternate: (flags and 2) != 0,
                        seen: stamp.int64, confirmed: confirmed)
    if hint.current(now) and address notin seen:
      seen.incl(address)
      snapshot.peers.add(hint)
    else:
      snapshot.pruned = true
  result = move(snapshot)

var noFollow {.importc: "O_NOFOLLOW", header: "<fcntl.h>".}: cint
proc replaceCache(source, destination: cstring): cint {.importc: "rename", header: "<stdio.h>".}

proc readPeerHistory*(directory, key: string): PeerSnapshot {.gcsafe.} =
  ## Load a bounded ordinary file. Missing or invalid data is a cache miss.
  let path = peerCachePath(directory, key)
  if path.len == 0 or symlinkExists(directory): return
  let fd = posix.open(path.cstring, O_RDONLY or O_CLOEXEC or O_NONBLOCK or noFollow)
  if fd < 0: return
  defer: discard posix.close(fd)
  var info: Stat
  if fstat(fd, info) != 0 or not S_ISREG(info.st_mode) or info.st_nlink != 1 or
      info.st_size <= 0 or info.st_size > MaxPeerFile: return
  var raw = newString(int(info.st_size))
  var cursor = 0
  while cursor < raw.len:
    let n = posix.read(fd, addr raw[cursor], raw.len - cursor)
    if n < 0 and osLastError().int == EINTR: continue
    if n <= 0: return
    cursor += n
  decodePeerHistory(key, raw)

proc writePeerHistory*(directory, key: string, peers: seq[PeerHint]) {.gcsafe.} =
  ## Atomically replace the private snapshot or remove an exhausted history.
  let path = peerCachePath(directory, key)
  if path.len == 0 or symlinkExists(directory) or symlinkExists(path): return
  let raw = encodePeerHistory(key, peers)
  if raw.len == PeerMagic.len + key.len + 4:
    if readPeerHistory(directory, key).found: removeFile(path)
    return
  createDir(directory)
  var tmp = directory / ".peers-XXXXXX"
  var fd = mkstemp(cast[cstring](addr tmp[0]))
  if fd < 0: raiseOSError(osLastError(), path)
  var published = false
  defer:
    if fd >= 0: discard posix.close(fd)
    if not published: discard unlink(tmp.cstring)
  var cursor = 0
  while cursor < raw.len:
    let n = posix.write(fd, unsafeAddr raw[cursor], raw.len - cursor)
    if n < 0 and osLastError().int == EINTR: continue
    if n <= 0: raiseOSError(osLastError(), path)
    cursor += n
  let status = posix.close(fd)
  fd = -1
  if status < 0 or replaceCache(tmp.cstring, path.cstring) != 0:
    raiseOSError(osLastError(), path)
  published = true
