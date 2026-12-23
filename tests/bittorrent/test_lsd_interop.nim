## Exercise BEP 14 against a scripted peer independent of the client codec.
## Only the discovery sockets run. Use a private ephemeral UDP port, explicit
## loopback interface and zero multicast TTL. No listeners dial the peers.
include cps/bittorrent/client
from std/posix import getsockopt

const
  LocalIp = "127.0.0.1"
  GroupIp = "239.192.152.143"
  GroupHost = GroupIp & ":6771"
  HashA = repeat("ab", 20)
  HashB = repeat("cd", 20)
  HashPrivate = repeat("ef", 20)

var
  WireLoop {.importc: "IP_MULTICAST_LOOP", header: "<netinet/in.h>".}: cint
  WireTtl {.importc: "IP_MULTICAST_TTL", header: "<netinet/in.h>".}: cint
  WireInterface {.importc: "IP_MULTICAST_IF", header: "<netinet/in.h>".}: cint
  WireJoin {.importc: "IP_ADD_MEMBERSHIP", header: "<netinet/in.h>".}: cint

type WireGroup {.importc: "struct ip_mreq", header: "<netinet/in.h>".} = object
  imr_multiaddr, imr_interface: InAddr

proc wireAddress(ip: string): InAddr =
  doAssert inet_pton(AF_INET.cint, ip.cstring, addr result) == 1

proc checkScope(sock: UdpSocket) =
  # Never send if the engine accidentally falls back to the default route.
  var outgoing: InAddr
  var ttl: uint8
  var size = sizeof(outgoing).SockLen
  doAssert getsockopt(sock.fd, toInt(IPPROTO_IP), WireInterface, addr outgoing, addr size) == 0
  doAssert outgoing == wireAddress(LocalIp)
  size = sizeof(ttl).SockLen
  doAssert getsockopt(sock.fd, toInt(IPPROTO_IP), WireTtl, addr ttl, addr size) == 0
  doAssert ttl == 0

proc rawSocket(receiver: bool): UdpSocket =
  result = newUdpSocket()
  try:
    template configure(option, value: untyped) =
      if setsockopt(result.fd, toInt(IPPROTO_IP), option, addr value,
                    sizeof(value).SockLen) != 0:
        raiseOSError(osLastError())
    var group = WireGroup(imr_multiaddr: wireAddress(GroupIp), imr_interface: wireAddress(LocalIp))
    var ttl = 0'u8
    var enabled = 1'u8
    configure(WireInterface, group.imr_interface)
    configure(WireTtl, ttl)
    configure(WireLoop, enabled)
    if receiver:
      # Datagrams target the group address, not the unicast address.
      result.bindAddr(GroupIp, 0, reusePort = true)
      configure(WireJoin, group)
    else:
      result.bindAddr(LocalIp, 0)
    result.checkScope()
  except:
    result.close()
    raise

proc announcement(port: int, hashes: openArray[string], cookie: string): string =
  # libtorrent src/lsd.cpp uses lowercase hex, a lowercase cookie field and
  # two empty lines after the headers. BEP 14 also permits repeated hashes.
  result = "BT-SEARCH * HTTP/1.1\r\nHost: " & GroupHost & "\r\nPort: " & $port & "\r\n"
  for hash in hashes:
    result.add("Infohash: " & hash & "\r\n")
  result.add("cookie: " & cookie & "\r\n\r\n\r\n")

proc checkPacket(packet: Datagram, port: int, hash: string): string =
  doAssert packet.address == LocalIp
  let lines = packet.data.split("\r\n")
  doAssert lines[0] == "BT-SEARCH * HTTP/1.1"
  var host, listener: string
  var hashes: seq[string]
  for i in 1 ..< lines.len:
    if lines[i].len == 0: break
    let header = lines[i].split(':', maxsplit = 1)
    doAssert header.len == 2
    let value = header[1].strip()
    case header[0].toLowerAscii()
    of "host": host = value
    of "port": listener = value
    of "infohash": hashes.add(value.toLowerAscii())
    of "cookie": result = value
    else: discard
  doAssert host == GroupHost and listener == $port
  doAssert hashes == @[hash] and result.len > 0

proc participant(id: byte, port: uint16, hidden = false): TorrentClient =
  var info = TorrentInfo(name: "synthetic", totalLength: 1, pieceLength: BlockSize,
    pieces: newString(20), files: @[FileEntry(path: "synthetic", length: 1)], isPrivate: hidden)
  for value in info.infoHash.mitems: value = id
  result = newTorrentClient(TorrentMetainfo(info: info),
    ClientConfig(enableLsd: true, listenPort: port, maxPeers: 10))
  result.state = csDownloading

proc samePort() =
  # Stock macOS has no second loopback alias. Inject a second source in
  # memory on an unbound client. No socket is created for this case.
  let tc = participant(0xab, 5010)
  var frame = RawDatagram(data: announcement(5010, [HashA], "fab"))
  frame.addrLen = fillSockaddrIp("192.0.2.2", 6771, AF_INET, frame.srcAddr)
  tc.processLsdBatch([frame])
  doAssert tc.isPeerQueued("192.0.2.2", 5010)
  tc.stop()
  tc.releaseNetwork()
  echo "PASS: the same listening port at another IP is not a self-connection"

proc sharedListener(port: int, clients: seq[TorrentClient]): LsdDispatcher =
  proc lookup(hash: array[20, byte]): TorrentClient =
    for tc in clients:
      if tc.metainfo.info.infoHash == hash: return tc
  newLsdDispatcher(lookup, port, LocalIp)

proc waitForPeer(tc: TorrentClient, port: uint16): CpsVoidFuture {.cps.} =
  var attempts = 0
  while attempts < 200:
    await lock(tc.mtx)
    let found = tc.isPeerQueued(LocalIp, port)
    unlock(tc.mtx)
    if found: return
    await cpsSleep(5)
    inc attempts
  raise newException(AsyncIoError, "missing loopback LSD peer " & $port &
    " at listener " & $tc.config.listenPort)

proc exercise(rx, tx: UdpSocket): CpsVoidFuture {.cps.} =
  let wirePort = rx.localPort()
  let a = participant(0xab, 5011)
  let b = participant(0xcd, 5012)
  let hidden = participant(0xef, 5013, true)
  let seed = participant(0xab, 5014)
  seed.state = csSeeding
  let router = sharedListener(wirePort, @[a, b, hidden])
  router.socket.checkScope()
  a.config.sharedLsdSock = router.socket
  b.config.sharedLsdSock = router.socket
  hidden.config.sharedLsdSock = router.socket
  doAssert a.setupLsdSocket() and b.setupLsdSocket()
  doAssert not hidden.setupLsdSocket()
  doAssert seed.setupLsdSocket(wirePort, LocalIp), seed.lsdLastError
  seed.lsdSock.checkScope()
  let drainA = a.lsdRecvDrainLoop()
  let drainB = b.lsdRecvDrainLoop()
  let drainSeed = seed.lsdRecvDrainLoop()

  hidden.announceLsd(wirePort)
  doAssert hidden.lsdAnnounceCount == 0
  a.announceLsd(wirePort)
  let fromA = await rx.recvFrom(1500)
  let cookieA = checkPacket(fromA, 5011, HashA)
  await seed.waitForPeer(5011)
  seed.announceLsd(wirePort)
  let fromSeed = await rx.recvFrom(1500)
  discard checkPacket(fromSeed, 5014, HashA)
  await a.waitForPeer(5014)
  doAssert not a.isPeerQueued(LocalIp, 5011) and not seed.isPeerQueued(LocalIp, 5014)
  echo "PASS: independent listener reads two clients' announcements on one multicast port"

  # Change the advertised port so the source-address self check alone cannot
  # explain ignoring this frame. The other participant must still accept it.
  doAssert tx.trySendToAddr(announcement(5020, [HashA], cookieA), GroupIp, wirePort)
  await seed.waitForPeer(5020)
  let multi = announcement(5021, [HashB, HashPrivate, HashA, HashB], "ab1234")
  doAssert tx.trySendToAddr(multi, GroupIp, wirePort)
  await a.waitForPeer(5021)
  await b.waitForPeer(5021)
  await seed.waitForPeer(5021)
  doAssert not a.isPeerQueued(LocalIp, 5020)
  doAssert a.lsdPeersDiscovered == 2 and b.lsdPeersDiscovered == 1
  doAssert seed.lsdPeersDiscovered == 3 and hidden.lsdPeersDiscovered == 0
  doAssert hidden.lsdInbox.count.load() == 0
  echo "PASS: independent multi-hash packet reaches both receivers, excluding own cookies and private torrents"

  a.stop()
  b.stop()
  hidden.stop()
  seed.stop()
  await drainA
  await drainB
  await drainSeed
  a.releaseNetwork()
  b.releaseNetwork()
  hidden.releaseNetwork()
  seed.releaseNetwork()
  router.close()
  await router.worker
  if not fromA.data.endsWith("\r\n\r\n\r\n") or not fromSeed.data.endsWith("\r\n\r\n\r\n"):
    raise newException(ValueError, "BEP 14 announcements need two blank lines after the headers")
  echo "PASS: announcements use the full BEP 14 terminator"

proc runWire(): CpsVoidFuture {.cps.} =
  await cpsYield()
  samePort()
  var rx: UdpSocket
  var tx: UdpSocket
  var available = false
  try:
    # Only skip if the independent sockets cannot establish a local path.
    # Once the probe succeeds, engine startup or delivery failure is fatal.
    try:
      rx = rawSocket(true)
      tx = rawSocket(false)
      doAssert tx.trySendToAddr("test", GroupIp, rx.localPort())
      let probe = await withTimeout(rx.recvFrom(16), 1000)
      doAssert probe.data == "test" and probe.address == LocalIp
      available = true
    except CatchableError as err:
      echo "SKIP: IPv4 loopback multicast unavailable: ", err.msg
    if available: await exercise(rx, tx)
  finally:
    if tx != nil: tx.close()
    if rx != nil: rx.close()

when defined(testDiscoveryMt):
  let loop = initMtRuntime(numWorkers = 2, numBlockingThreads = 2)
try:
  let running = withTimeout(runWire(), 8000)
  runCps(running)
  running.read()
finally:
  when defined(testDiscoveryMt): shutdownMtRuntime(loop)
