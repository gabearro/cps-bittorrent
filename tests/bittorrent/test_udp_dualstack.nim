## Exercise both address families on the same DHT and uTP sockets.
## All queries and transfers stay on the loopback interface.
include cps/bittorrent/client

proc checkDualStack(sock: UdpSocket) =
  doAssert sock.domain == AF_INET6
  doAssert sock.fd.getSockOptInt(toInt(IPPROTO_IPV6), IPV6_V6ONLY) == 0
  # An ephemeral DHT or uTP port must remain reserved for its owner.
  doAssert sock.fd.getSockOptInt(SOL_SOCKET, SO_REUSEADDR) == 0

proc ping(tc: TorrentClient, family: Domain, host: string): CpsVoidFuture {.cps.} =
  let sender = newUdpSocket(family)
  try:
    sender.bindAddr(host, 0)
    let id = generateNodeId()
    let port = tc.dhtSock.localPort()
    doAssert sender.trySendToAddr(encodePingQuery("v4v6", id), host, port)
    let datagram = await sender.recvFrom(1024)
    doAssert datagram.port == port.int
    let response = decodeDhtMessage(datagram.data)
    doAssert not response.isQuery and response.transactionId == "v4v6"
    doAssert response.responderId == tc.dhtNodeId
  finally:
    sender.close()

proc transfer(server: UtpManager, family: Domain, host: string): CpsVoidFuture {.cps.} =
  let dialer = newUtpManager(0, family)
  try:
    dialer.start()
    let accepting = server.utpAccept()
    let outgoing = await dialer.utpConnect(host, server.port)
    let incoming = await accepting
    doAssert incoming.remoteIp == host and incoming.remotePort == dialer.port
    await outgoing.write("request")
    let data = await incoming.read(16)
    doAssert data == "request"
    await incoming.write("reply")
    let reply = await outgoing.read(16)
    doAssert reply == "reply"
    outgoing.close()
    incoming.close()
  finally:
    dialer.close()

proc checkBusyPort() =
  # Reserve a port without SO_REUSEADDR. No other test opens sockets during
  # this check, so a failed bind must leave the next descriptor available.
  let reserved = newUdpSocket()
  try:
    var sa: Sockaddr_storage
    let size = fillSockaddrIp("0.0.0.0", 0, AF_INET, sa)
    doAssert nativesockets.bindAddr(reserved.fd, cast[ptr SockAddr](addr sa), size) == 0
    let before = newUdpSocket()
    let expected = before.fd
    before.close()
    for i in 0 ..< 4:
      var busy = false
      try:
        let unexpected = newUtpManager(reserved.localPort())
        unexpected.close()
      except AsyncIoError as err:
        busy = "bind" in err.msg
      doAssert busy
    let after = newUdpSocket()
    doAssert after.fd == expected
    after.close()
  finally:
    reserved.close()
  echo "PASS: failed uTP binds release the socket descriptor"

proc runDualStack(): CpsVoidFuture {.cps.} =
  checkBusyPort()
  let tc = newMagnetClient(default(NodeId), @[])
  tc.state = csDownloading
  doAssert tc.setupDhtSocket()
  tc.dhtSock.checkDualStack()
  let worker = tc.dhtRecvDrainLoop()
  await tc.ping(AF_INET, "127.0.0.1")
  await tc.ping(AF_INET6, "::1")
  tc.stop()
  await worker
  tc.dhtCleanup()
  doAssert tc.dhtSock.closed
  echo "PASS: one DHT socket responds to IPv4 and IPv6 loopback pings"

  let server = newUtpManager(0, AF_INET6)
  try:
    server.udpSock.checkDualStack()
    server.start()
    await server.transfer(AF_INET, "127.0.0.1")
    await server.transfer(AF_INET6, "::1")
  finally:
    server.close()
  doAssert server.udpSock.closed
  echo "PASS: one uTP socket exchanges payloads with IPv4 and IPv6 peers"

let running = withTimeout(runDualStack(), 8000)
runCps(running)
running.read()
