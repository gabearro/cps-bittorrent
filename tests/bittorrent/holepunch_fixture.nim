## Shared loopback peers for the BEP 55 tests. Include after the client module.
from cps/bittorrent/utp import DefaultWindowSize
from std/importutils import privateAccess
from std/atomics import store, moRelaxed

proc nextPexRound(tc: TorrentClient) =
  # Synchronous tests drive one logical minute at a time without sleeps.
  var now = getMonoTime()
  for view in tc.sentPex.values:
    now = max(now, view.nextSend)
  tc.runPexUpdate(now)

proc localClient(meta: TorrentMetainfo, holepunch = true, utp = true, pex = true): TorrentClient =
  var config = defaultConfig()
  config.enableHolepunch = holepunch
  config.enableUtp = utp
  config.enablePex = pex
  config.enableDht = false
  config.enableLsd = false
  config.encryptionMode = emPreferPlaintext
  config.listenPort = 0
  result = newTorrentClient(meta, config)
  result.state = csDownloading

proc loopbackSocket(): UdpSocket =
  result = newUdpSocket()
  result.bindAddr("127.0.0.1", 0)

proc loopbackManager(receiveLimit = DefaultWindowSize): UtpManager =
  privateAccess(UtpManager)
  result = newUtpManager(0, receiveLimit = receiveLimit)
  # These fixtures explicitly elect either side of a crossed SYN.
  result.nextConnId.store(1000, moRelaxed)
  # Limit even the private side of the fixture to the loopback interface.
  result.udpSock.close()
  result.udpSock = loopbackSocket()
  result.port = result.udpSock.localPort()

type ControlPath = object
  local, upstream: AsyncStream
  outbound, inbound: CpsVoidFuture

proc forwardControl(source, destination: AsyncStream): CpsVoidFuture {.cps.} =
  try:
    while not source.closed and not destination.closed:
      let chunk = await source.read(16384)
      if chunk.len == 0: break
      await destination.write(chunk)
  except CatchableError:
    if not source.closed and not destination.closed: raise

proc bridgeControl(receiver: TorrentClient, incoming: CpsFuture[TcpStream],
                   inbox: TcpListener, address: string): CpsFuture[ControlPath] {.cps.} =
  let local = await incoming
  let accepted = inbox.accept()
  let upstream = await tcpConnect(address, inbox.localPort())
  let remote = await accepted
  let endpoint = remote.peerEndpoint()
  receiver.handleIncomingPeer(remote.AsyncStream, endpoint.ip, endpoint.port)
  let outbound = forwardControl(local.AsyncStream, upstream.AsyncStream)
  let inbound = forwardControl(upstream.AsyncStream, local.AsyncStream)
  return ControlPath(local: local.AsyncStream, upstream: upstream.AsyncStream,
                     outbound: outbound, inbound: inbound)

proc openControl(client, relay: TorrentClient, entry, inbox: TcpListener):
    CpsFuture[ControlPath] {.cps.} =
  # Use an IPv6-to-IPv4 loopback forwarder so the relay and the target
  # have different IPs without relaxing the per-IP connection limit.
  let incoming = entry.accept()
  let started = await client.addPeer("::1", entry.localPort().uint16)
  doAssert started
  return await bridgeControl(relay, incoming, inbox, "127.0.0.1")

proc understandsRelay(client: TorrentClient, ip: string, port: uint16): bool =
  let peer = client.findConnectedPeerByEndpoint(ip, port)
  peer != nil and peer.transport == ptTcp and peer.handledExtHandshake and
    peer.extensions.supportsExtension(UtHolepunchName) and
    peer.extensions.supportsExtension(UtPexName)

proc endpointManager(entry, inbox: TcpListener, receiveLimit = DefaultWindowSize): UtpManager =
  # TCP and UDP can independently select the same ephemeral number.
  # Keep the simulated listening ports distinct from the relay's ports.
  for attempt in 0 ..< 8:
    result = loopbackManager(receiveLimit)
    if result.port notin [entry.localPort(), inbox.localPort()]: return
    result.close()
  raise newException(system.IOError, "No distinct UDP endpoint for the relay fixture")
