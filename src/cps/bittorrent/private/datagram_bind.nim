## UDP sockets with a kernel-assigned port must have a single owner.
import std/[nativesockets, os]
import cps/io/[udp, streams]

proc bindLocalDatagram*(sock: UdpSocket, host: string, port = 0) =
  ## Bind a fresh socket to a local address. Reserve an exclusive port when
  ## the kernel assigns it and retain normal listener reuse for fixed ports.
  if port != 0:
    # Keep the runtime's reuse policy for explicitly configured listeners.
    sock.bindAddr(host, port)
    return

  # The runtime enables SO_REUSEADDR before binding. Linux can then give
  # two live sockets the same endpoint, misrouting replies and uTP resets.
  # Bind a fresh socket directly, with reuse off from the very first packet.
  var local: Sockaddr_storage
  var size: SockLen
  try:
    size = fillSockaddrIp(host, 0, sock.domain, local)
  except AsyncIoError:
    # Legacy DHT callers can also supply a local hostname or scoped address.
    let ai = getAddrInfo(host, Port(0), sock.domain, SOCK_DGRAM, IPPROTO_UDP)
    if ai == nil:
      raise newException(AsyncIoError, "Could not resolve bind address: " & host)
    defer: freeAddrInfo(ai)
    if bindAddr(sock.fd, ai.ai_addr, ai.ai_addrlen.SockLen) != 0:
      raise newException(AsyncIoError, "UDP bind failed: " & osErrorMsg(osLastError()))
    return
  if bindAddr(sock.fd, cast[ptr SockAddr](addr local), size) != 0:
    raise newException(AsyncIoError, "UDP bind failed: " & osErrorMsg(osLastError()))
