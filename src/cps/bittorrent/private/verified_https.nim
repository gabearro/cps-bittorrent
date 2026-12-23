## Require a trusted chain and a matching origin hostname for every HTTPS
## request. Older cps-tls clients can still be used with HTTP and UDP.
import cps/io/tcp
import cps/tls/client as tls

const SupportsVerifiedHttps* = compiles(tls.newTlsStream(default(TcpStream),
  "localhost", @["http/1.1"], verifyPeer = true))

proc requireVerifiedHttps*() {.inline.} =
  ## Fail before DNS lookup or proxy negotiation on older dependencies.
  when not SupportsVerifiedHttps:
    raise newException(system.IOError,
      "HTTPS requires server certificate verification. Upgrade cps-tls to 2.0.2 or newer.")

proc verifiedHttpsStream*(socket: TcpStream, origin: string): TlsStream =
  ## Verify the origin even if the TCP endpoint is a proxy.
  when SupportsVerifiedHttps:
    result = tls.newTlsStream(socket, origin, @["http/1.1"], verifyPeer = true)
  else:
    requireVerifiedHttps()
