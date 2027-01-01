## Per-client transport policy. A selected route never falls back to an
## unbound socket, local destination lookup through a proxy, or direct UDP.
import std/[nativesockets, os, strutils, base64]
import std/net except TimeoutError
from std/posix import getnameinfo, NI_NUMERICHOST, setsockopt, getsockname
import cps/[runtime, transform, eventloop]
import cps/io/[tcp, udp, streams, dns, timeouts]
import private/datagram_bind

type
  ProxyKind* = enum pkDirect, pkHttpConnect, pkSocks5
  NetworkBinding* = object
    interfaceName*, address*: string
  NetworkRoute* = object
    bindInterface*, bindAddress*: string
    proxyKind*: ProxyKind
    proxyHost*: string
    proxyPort*: int
    proxyUsername*, proxyPassword*: string
    prepared: NetworkBinding
  RouteError* = object of AsyncIoError

proc isBound*(route: NetworkRoute): bool {.inline.} =
  ## True when a source address or interface has been requested.
  route.bindInterface.len > 0 or route.bindAddress.len > 0

proc isProxied*(route: NetworkRoute): bool {.inline.} =
  ## True when outbound TCP must use a proxy tunnel.
  route.proxyKind != pkDirect

proc constrained*(route: NetworkRoute): bool {.inline.} =
  ## True when binding or proxy settings restrict the transports in use.
  route.isBound or route.isProxied

when defined(posix):
  type IfAddr {.importc: "struct ifaddrs", header: "<ifaddrs.h>", bycopy.} = object
    ifa_next: ptr IfAddr
    ifa_name: cstring
    ifa_flags: cuint
    ifa_addr: ptr SockAddr
  proc getifaddrs(list: ptr ptr IfAddr): cint {.importc, header: "<ifaddrs.h>".}
  proc freeifaddrs(list: ptr IfAddr) {.importc, header: "<ifaddrs.h>".}
  proc if_nametoindex(name: cstring): cuint {.importc, header: "<net/if.h>".}
  var interfaceUp {.importc: "IFF_UP", header: "<net/if.h>".}: cuint
  when defined(macosx):
    var bindV4 {.importc: "IP_BOUND_IF", header: "<netinet/in.h>".}: cint
    var bindV6 {.importc: "IPV6_BOUND_IF", header: "<netinet/in.h>".}: cint
  elif defined(linux):
    var bindDevice {.importc: "SO_BINDTODEVICE", header: "<sys/socket.h>".}: cint

proc availableBindings*(): seq[NetworkBinding] =
  ## Omit wildcard and link-local v6 addresses requiring a scope ID.
  when defined(posix):
    var first: ptr IfAddr
    if getifaddrs(addr first) != 0:
      raise newException(RouteError, "Cannot list network interfaces")
    defer: freeifaddrs(first)
    var entry = first
    while entry != nil:
      let item = entry
      entry = item.ifa_next
      if item.ifa_addr == nil or (item.ifa_flags and interfaceUp) == 0: continue
      let family = item.ifa_addr.sa_family.cint
      if family != AF_INET.cint and family != AF_INET6.cint: continue
      let length = if family == AF_INET.cint: sizeof(Sockaddr_in) else: sizeof(Sockaddr_in6)
      var name: array[100, char]
      if getnameinfo(item.ifa_addr, length.SockLen, cast[cstring](addr name[0]),
                     name.len.SockLen, nil, 0, NI_NUMERICHOST) != 0: continue
      let ip = $cast[cstring](addr name[0])
      if ip in ["", "0.0.0.0", "::"] or '%' in ip: continue
      result.add(NetworkBinding(interfaceName: $item.ifa_name, address: ip))

proc binding(route: NetworkRoute): NetworkBinding =
  if not route.isBound: return
  var requested = route.bindAddress
  if requested.len > 0:
    try: requested = $parseIpAddress(requested)
    except ValueError: raise newException(RouteError, "Select a local IPv4 or IPv6 address")
  for item in availableBindings():
    if route.bindInterface.len > 0 and item.interfaceName != route.bindInterface: continue
    if requested.len > 0 and requested != item.address: continue
    # Prefer IPv4 for an interface-only selection. Every transport uses
    # that same address, including the separately allocated DHT socket.
    if result.address.len == 0: result = item
    if ':' notin item.address: return item
  if result.address.len == 0:
    raise newException(RouteError, "The selected network interface or address is unavailable")

proc listenerAddress*(route: NetworkRoute): string =
  ## Resolve the selected local address, preferring IPv4 for an interface
  ## alone. Return an empty string on an unbound route.
  route.binding().address

proc family*(binding: NetworkBinding): Domain =
  ## Return the socket family for a concrete local binding.
  if ':' in binding.address: AF_INET6 else: AF_INET

proc pin(fd: SocketHandle, selected: NetworkBinding) =
  if selected.interfaceName.len == 0: return
  when defined(macosx) or defined(linux):
    var index = if_nametoindex(selected.interfaceName.cstring)
    if index == 0: raise newException(RouteError, "Selected interface disappeared")
    when defined(macosx):
      let level = if selected.family == AF_INET6: IPPROTO_IPV6 else: IPPROTO_IP
      let key = if selected.family == AF_INET6: bindV6 else: bindV4
      let rc = setsockopt(fd, toInt(level).cint, key, addr index, sizeof(index).SockLen)
    else:
      let rc = setsockopt(fd, SOL_SOCKET.cint, bindDevice, selected.interfaceName.cstring,
                          (selected.interfaceName.len + 1).SockLen)
    if rc != 0:
      raise newException(RouteError, "Cannot bind to " & selected.interfaceName & ": " &
                         osErrorMsg(osLastError()))
  else:
    raise newException(RouteError, "Interface binding is unavailable on this system")

proc validHost(host: string): bool =
  if host.len == 0 or host.len > 255: return false
  if dns.isIpAddress(host):
    try: discard parseIpAddress(host)
    except ValueError: return false
  else:
    for c in host:
      if c notin {'a'..'z','A'..'Z','0'..'9','-','.','_'}: return false
  true

proc validateOptions(route: NetworkRoute) =
  if route.isProxied and (route.proxyPort notin 1..65535 or not validHost(route.proxyHost)):
    raise newException(RouteError, "Enter a proxy host and a port from 1 to 65535")
  if route.isProxied:
    let user = route.proxyUsername
    let password = route.proxyPassword
    if (user.len == 0) != (password.len == 0):
      raise newException(RouteError, "Proxy authentication requires both username and password")
    if route.proxyKind == pkSocks5 and (user.len > 255 or password.len > 255):
      raise newException(RouteError, "SOCKS5 credentials exceed 255 bytes")
    if route.proxyKind == pkHttpConnect:
      if ':' in user or user.find({'\0'..'\31','\127'}) >= 0 or
          password.find({'\0'..'\31','\127'}) >= 0:
        raise newException(RouteError, "Invalid HTTP proxy credentials")
  when not declared(resolveScoped):
    if route.isBound:
      raise newException(RouteError, "This runtime does not support bound DNS requests")

proc validateRoute*(route: NetworkRoute) =
  ## Check proxy options and local binding availability without dialing.
  ## Raise RouteError if the requested configuration is unavailable.
  route.validateOptions()
  discard route.binding()

proc prepareRoute*(route: NetworkRoute): NetworkRoute =
  ## Snapshot the interface/address pair so a later network change cannot
  ## silently switch an active torrent to a different source address.
  route.validateOptions()
  result = route
  if route.isBound:
    if route.prepared.address.len > 0 and route.bindInterface == route.prepared.interfaceName and
        route.bindAddress == route.prepared.address: return
    let selected = route.binding()
    result.bindInterface = selected.interfaceName
    result.bindAddress = selected.address
    result.prepared = selected

proc selectedBinding(route: NetworkRoute): NetworkBinding =
  route.prepareRoute().prepared

proc checkListener*(route: NetworkRoute, listener: TcpListener) =
  ## Validate a supplied shared listener against the selected local address.
  ## Proxy routes reject all shared listeners.
  if listener == nil or not route.constrained: return
  var address: Sockaddr_storage
  var length = sizeof(address).SockLen
  if route.isProxied or listener.closed or
      getsockname(listener.fd, cast[ptr SockAddr](addr address), addr length) != 0 or
      extractEndpoint(cast[ptr SockAddr](addr address), length)[0] != route.selectedBinding().address:
    raise newException(RouteError, "Shared TCP listener does not use the selected route")

proc openRouteListener*(route: NetworkRoute, port: int): TcpListener =
  ## Open a caller-owned TCP listener. A bound route uses its selected
  ## address and interface. Proxy routes reject incoming connections.
  if route.isProxied: raise newException(RouteError, "Incoming TCP is disabled by the proxy")
  if not route.isBound:
    try: return tcpListen("::", port, domain = AF_INET6, dualStack = true)
    except CatchableError: return tcpListen("0.0.0.0", port)
  let selected = route.binding()
  result = tcpListen(selected.address, port, domain = selected.family)
  try:
    result.fd.pin(selected)
  except CatchableError:
    result.close()
    raise

proc bindSelected(selected: NetworkBinding, sock: UdpSocket, family: Domain, port: int) =
  if selected.family != family: raise newException(RouteError, "Unbound address family")
  sock.fd.pin(selected)
  sock.bindLocalDatagram(selected.address, port)

proc bindDatagram*(route: NetworkRoute, sock: UdpSocket, family: Domain, port = 0) =
  ## Bind the caller's UDP socket to the selected source or a wildcard.
  ## Port zero reserves an exclusive ephemeral endpoint on a fresh socket.
  ## Reject proxy routes and incompatible bound address families.
  if route.isProxied:
    raise newException(RouteError, "UDP is disabled by the proxy")
  if route.isBound:
    route.selectedBinding().bindSelected(sock, family, port)
  else:
    sock.bindLocalDatagram(if family == AF_INET6: "::" else: "0.0.0.0", port)

proc resolveRouted*(route: NetworkRoute, host: string, family: Domain): CpsFuture[seq[string]] =
  ## Resolve through the selected source. Proxy routes permit local DNS
  ## only for the proxy host. An incompatible bound family yields no results.
  if route.isProxied and host != route.proxyHost:
    return failedFuture[seq[string]](newException(RouteError, "Only the proxy resolves destinations"))
  if dns.isIpAddress(host) and (':' in host) != (family == AF_INET6):
    return completedFuture(newSeq[string]())
  if not route.isBound: return dns.resolve(host, Port(0), family)
  let selected = route.selectedBinding()
  if selected.family != family: return completedFuture(newSeq[string]())
  when declared(resolveScoped):
    return resolveScoped(host, family, proc(domain: Domain): UdpSocket =
      if domain != family: raise newException(DnsError, "Resolver is on an unbound address family")
      result = newUdpSocket(domain)
      try:
        selected.bindSelected(result, domain, 0)
      except CatchableError:
        result.close()
        raise
    )
  else:
    return failedFuture[seq[string]](newException(RouteError, "Bound DNS needs an updated runtime"))

proc connectFrom(selected: NetworkBinding, ip: string, port: int): CpsFuture[TcpStream] =
  let domain = selected.family
  let configure = proc(fd: SocketHandle) =
    fd.pin(selected)
    var local: Sockaddr_storage
    let size = fillSockaddrIp(selected.address, 0, domain, local)
    if bindAddr(fd, cast[ptr SockAddr](addr local), size) != 0:
      raise newException(RouteError, "Local address unavailable: " & osErrorMsg(osLastError()))
  tcpConnectIp(ip, port, domain, configureSocket = configure, deferRelease = true)

proc readBytes(stream: TcpStream, count: int): CpsFuture[string] {.cps.} =
  var data = newStringOfCap(count)
  while data.len < count:
    let chunk = await stream.read(count - data.len)
    if chunk.len == 0: raise newException(RouteError, "Proxy closed during negotiation")
    data.add(chunk)
  return data

proc httpTunnel(stream: TcpStream, route: NetworkRoute, host: string, port: int):
                CpsVoidFuture {.cps.} =
  # RFC 9110 §9.3.6. Read only through the header terminator. The first
  # BitTorrent handshake can be coalesced with the proxy's 2xx response.
  let authority = (if ':' in host: "[" & host & "]" else: host) & ":" & $port
  var request = "CONNECT " & authority & " HTTP/1.1\r\nHost: " & authority & "\r\n"
  if route.proxyUsername.len > 0:
    request.add("Proxy-Authorization: Basic " &
      base64.encode(route.proxyUsername & ":" & route.proxyPassword) & "\r\n")
  await stream.write(request & "\r\n")
  var header = ""
  while header.len < 16384:
    let next = await stream.read(1)
    if next.len == 0: raise newException(RouteError, "Proxy closed before CONNECT response")
    header.add(next)
    if header.endsWith("\r\n\r\n"):
      let first = header[0 ..< header.find("\r\n")].splitWhitespace()
      if first.len < 2 or first[0] notin ["HTTP/1.0", "HTTP/1.1"] or
          first[1].len != 3 or first[1].find(AllChars - Digits) >= 0:
        raise newException(RouteError, "Invalid HTTP proxy response")
      if first[1][0] != '2':
        raise newException(RouteError, "HTTP CONNECT rejected (" & first[1] & ")")
      return
  raise newException(RouteError, "HTTP CONNECT headers too large")

proc socksTarget(host: string, port: int): string =
  result = "\x05\x01\x00"
  if dns.isIpAddress(host):
    let ip = parseIpAddress(host)
    if ip.family == IpAddressFamily.IPv6:
      result.add('\x04')
      for b in ip.address_v6: result.add(char(b))
    else:
      result.add('\x01')
      for b in ip.address_v4: result.add(char(b))
  else:
    # RFC 1928's domain form delegates origin DNS to the proxy.
    result.add('\x03')
    result.add(char(host.len))
    result.add(host)
  result.add(char(port shr 8))
  result.add(char(port and 255))

proc socksTunnel(stream: TcpStream, route: NetworkRoute, host: string, port: int):
                 CpsVoidFuture {.cps.} =
  let auth = route.proxyUsername.len > 0
  let methodId = if auth: '\x02' else: '\x00'
  await stream.write("\x05\x01" & methodId)
  let greeting = await stream.readBytes(2)
  if greeting != "\x05" & methodId:
    raise newException(RouteError, "SOCKS5 authentication method rejected")
  if auth:
    # RFC 1929, lengths count the encoded bytes.
    await stream.write("\x01" & char(route.proxyUsername.len) & route.proxyUsername &
                       char(route.proxyPassword.len) & route.proxyPassword)
    let reply = await stream.readBytes(2)
    if reply != "\x01\x00": raise newException(RouteError, "SOCKS5 authentication rejected")
  await stream.write(socksTarget(host, port))
  let reply = await stream.readBytes(4)
  if reply[0] != '\x05' or reply[2] != '\x00':
    raise newException(RouteError, "Invalid SOCKS5 reply")
  if reply[1] != '\x00':
    raise newException(RouteError, "SOCKS5 CONNECT rejected (" & $ord(reply[1]) & ")")
  var size = 0
  case reply[3]
  of '\x01': size = 4
  of '\x04': size = 16
  of '\x03':
    let length = await stream.readBytes(1)
    size = ord(length[0])
  else: discard
  if size == 0: raise newException(RouteError, "Invalid SOCKS5 bound address")
  discard await stream.readBytes(size + 2)

proc cancelWith[T](opened: CpsFuture[TcpStream], operation: CpsFuture[T]) =
  opened.addCallback(proc() =
    if opened.isCancelled: operation.cancel())

proc closeOnCancel(opened: CpsFuture[TcpStream], stream: TcpStream) =
  opened.addCallback(proc() =
    if opened.isCancelled: stream.close())

proc dialByName(target: string, port: int, opened: CpsFuture[TcpStream]):
    CpsFuture[TcpStream] {.cps.} =
  # Only an unbound immediate hop can use both address families. Try the
  # A records first, starting AAAA promptly on failure or a stalled dial.
  let v4 = tcpConnect(target, port, AF_INET, deferRelease = true)
  opened.cancelWith(v4)
  await waitAllOrTimeout([v4], 250)
  if opened.finished or (v4.finished and (not v4.hasError or v4.getError() of CancellationError)):
    return await v4
  let v6 = tcpConnect(target, port, AF_INET6, deferRelease = true)
  opened.cancelWith(v6)
  let first = race(v4, v6)
  await waitAll([first])
  if first.hasError:
    await waitAll([v4, v6])
    if not v4.hasError: return v4.read()
    if not v6.hasError: return v6.read()
    raise newException(RouteError, "IPv4 " & v4.getError().msg & ", IPv6 " & v6.getError().msg)
  # Two sockets can connect before the first callback is dispatched.
  # Join the other attempt and close any stream whose handoff already won.
  let winner = first.read()
  let other = if v4.finished and not v4.hasError and v4.read() == winner: v6 else: v4
  other.cancel()
  await waitAll([other])
  if not other.hasError: other.read().close()
  return winner

proc openRoute(route: NetworkRoute, host: string, port: int,
               opened: CpsFuture[TcpStream]): CpsVoidFuture {.cps.} =
  var socket: TcpStream
  try:
    # Resolve only the immediate hop. The CONNECT target and TLS peer
    # hostname are independent of the address of the proxy.
    let target = if route.isProxied: route.proxyHost else: host
    let service = if route.isProxied: route.proxyPort else: port
    if not route.isBound and not dns.isIpAddress(target):
      socket = await dialByName(target, service, opened)
    elif not route.isBound:
      let dial = tcpConnect(target, service, deferRelease = true)
      opened.cancelWith(dial)
      socket = await dial
    else:
      let selected = route.selectedBinding()
      let lookup = route.resolveRouted(target, selected.family)
      opened.cancelWith(lookup)
      let ips = await lookup
      var failure = "No address on the selected interface"
      for ip in ips:
        if opened.finished: return
        if (':' in ip) != (selected.family == AF_INET6): continue
        let dial = withTimeout(selected.connectFrom(ip, service), 5000)
        opened.cancelWith(dial)
        try:
          socket = await dial
          break
        except CatchableError as err:
          failure = err.msg
      if socket == nil: raise newException(RouteError, failure)
    opened.closeOnCancel(socket)
    if opened.isCancelled:
      socket.close()
      return
    case route.proxyKind
    of pkHttpConnect: await withTimeout(socket.httpTunnel(route, host, port), 8000)
    of pkSocks5: await withTimeout(socket.socksTunnel(route, host, port), 8000)
    of pkDirect: discard
    when declared(tryClaimHandoff):
      if opened.tryClaimHandoff(): opened.completeHandoff(socket)
      else: socket.close()
    else:
      opened.complete(socket)
  except CatchableError as err:
    if socket != nil: socket.close()
    if not opened.finished: opened.fail(newException(RouteError, err.msg))

proc routedTcpConnect*(route: NetworkRoute, host: string, port: int): CpsFuture[TcpStream] =
  ## Open a TCP stream using the selected source and optional proxy tunnel.
  ## The caller owns a successful stream. Cancellation closes a pending dial.
  if not route.constrained and dns.isIpAddress(host): return tcpConnect(host, port, deferRelease = true)
  if route.constrained and (not validHost(host) or port notin 1..65535):
    return failedFuture[TcpStream](newException(RouteError, "Invalid TCP endpoint"))
  var selected: NetworkRoute
  try: selected = route.prepareRoute()
  except CatchableError as err: return failedFuture[TcpStream](err)
  result = newCpsFuture[TcpStream]()
  result.pinFutureRuntime()
  result.ensureShared()
  discard openRoute(selected, host, port, result)
