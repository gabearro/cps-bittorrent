## Small, versioned cache of DHT identity and recently responsive endpoints.
## No torrent hashes, tokens, peer lists or local file paths are serialized.

import std/[os, posix, strutils, times, sets]
import ./[dht, utils]

const
  Magic = "CPS-DHT\x01"
  MaxSavedNodes* = 128                ## Maximum saved endpoints across both IP families.
  MaxRouteAge* = 7.0 * 24 * 60 * 60   ## Lifetime of a confirmed endpoint in seconds.
  MaxCacheSize = Magic.len + NodeIdLen + MaxSavedNodes * (1 + 8 + 38) + 4

type DhtSnapshot* = object
  ## Persistent identity and recently confirmed routing contacts.
  id*: NodeId
  contacts*: seq[DhtNode]

proc cacheable(node: DhtNode, now: float): bool =
  node.port != 0 and node.failCount == 0 and node.lastSeen > 0 and
    node.lastSeen >= now - MaxRouteAge and node.lastSeen <= now + 60

proc encodeDhtSnapshot*(snapshot: DhtSnapshot, now = epochTime()): string =
  ## Each record is a length, last-seen timestamp and compact BEP 5/32 node.
  result = Magic & nodeIdToStr(snapshot.id)
  var seen: HashSet[string]
  for node in snapshot.contacts:
    if seen.len >= MaxSavedNodes: break
    if not node.cacheable(now) or node.id == snapshot.id: continue
    let key = node.ip & ":" & $node.port
    if key in seen: continue
    let cn = CompactNodeInfo(id: node.id, ip: node.ip, port: node.port)
    let address = if node.ip.isIpv6: encodeCompactNode6(cn) else: encodeCompactNode(cn)
    seen.incl(key)
    result.add(char(address.len))
    result.writeUint64BE(uint64(node.lastSeen))
    result.add(address)
  let checksum = crc32c(result.toOpenArrayByte(0, result.high))
  result.writeUint32BE(checksum)

proc decodeDhtSnapshot*(data: string, now = epochTime()): DhtSnapshot =
  ## Discard a malformed file as a unit. A stale record never gains a new
  ## timestamp merely because a client has restarted.
  if data.len < Magic.len + NodeIdLen + 4 or data.len > MaxCacheSize or
      not data.startsWith(Magic): return
  let stop = data.len - 4
  if data.readUint32BE(stop) != crc32c(data.toOpenArrayByte(0, stop - 1)): return
  var snapshot = DhtSnapshot(id: strToNodeId(data[Magic.len ..< Magic.len + NodeIdLen]))
  var pos = Magic.len + NodeIdLen
  var records = 0
  while pos < stop:
    let size = ord(data[pos])
    inc records
    if records > MaxSavedNodes or size notin [26, 38] or pos + 9 + size > stop: return
    let lastSeen = float(data.readUint64BE(pos + 1))
    pos += 9
    let raw = data[pos ..< pos + size]
    let cn = if size == 26: decodeCompactNodes(raw)[0] else: decodeCompactNodes6(raw)[0]
    let node = DhtNode(id: cn.id, ip: cn.ip, port: cn.port, lastSeen: lastSeen)
    if node.cacheable(now) and node.id != snapshot.id: snapshot.contacts.add(node)
    pos += size
  result = move snapshot

var noFollow {.importc: "O_NOFOLLOW", header: "<fcntl.h>".}: cint

proc readDhtSnapshot*(path: string): DhtSnapshot {.gcsafe.} =
  ## A missing or unreadable cache simply triggers normal bootstrapping.
  if path.len == 0: return
  let fd = posix.open(path.cstring, O_RDONLY or O_CLOEXEC or O_NONBLOCK or noFollow)
  if fd < 0: return
  defer: discard posix.close(fd)
  var info: Stat
  if fstat(fd, info) != 0 or not S_ISREG(info.st_mode) or
      info.st_size <= 0 or info.st_size > MaxCacheSize: return
  var data = newString(int(info.st_size))
  var pos = 0
  while pos < data.len:
    let n = posix.read(fd, addr data[pos], data.len - pos)
    if n < 0 and osLastError().int == EINTR: continue
    if n <= 0: return
    pos += n
  decodeDhtSnapshot(data)

proc publish(source, destination: cstring): cint {.importc: "rename", header: "<stdio.h>".}

proc writeDhtSnapshot*(path: string, snapshot: DhtSnapshot) {.gcsafe.} =
  ## Flush and close a private temporary file before replacing the old cache.
  let data = encodeDhtSnapshot(snapshot)
  let parent = path.parentDir
  if parent.len > 0: createDir(parent)
  var temp = parent / ".dht-XXXXXX"
  var fd = mkstemp(cast[cstring](addr temp[0]))
  if fd < 0: raiseOSError(osLastError(), path)
  var published = false
  defer:
    if fd >= 0: discard posix.close(fd)
    if not published: discard unlink(temp.cstring)
  var pos = 0
  while pos < data.len:
    let n = posix.write(fd, unsafeAddr data[pos], data.len - pos)
    if n < 0 and osLastError().int == EINTR: continue
    if n <= 0: raiseOSError(osLastError(), path)
    pos += n
  while fsync(fd) < 0:
    let err = osLastError()
    if err.int != EINTR: raiseOSError(err, path)
  let status = posix.close(fd)
  fd = -1
  if status < 0 or publish(temp.cstring, path.cstring) < 0:
    raiseOSError(osLastError(), path)
  published = true
