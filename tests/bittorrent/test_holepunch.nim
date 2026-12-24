## Tests for BEP 55: Holepunch Extension.

import cps/bittorrent/holepunch
from std/times import epochTime

block test_rendezvous_ipv4_roundtrip:
  let msg = rendezvousMsg("192.168.1.100", 6881)
  assert msg.msgType == HpRendezvous
  assert msg.addrType == AddrIPv4
  assert msg.port == 6881
  assert msg.errCode == 0

  let encoded = encodeHolepunchMsg(msg)
  assert encoded.len == 12  # 1+1+4+2+4
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.msgType == HpRendezvous
  assert decoded.addrType == AddrIPv4
  assert decoded.ip == "192.168.1.100"
  assert decoded.port == 6881
  assert decoded.errCode == 0
  echo "PASS: rendezvous IPv4 roundtrip"

block test_connect_ipv4_roundtrip:
  let msg = connectMsg("10.0.0.1", 51413)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.msgType == HpConnect
  assert decoded.ip == "10.0.0.1"
  assert decoded.port == 51413
  assert decoded.errCode == 0
  echo "PASS: connect IPv4 roundtrip"

block test_error_msg_roundtrip:
  let msg = errorMsg("172.16.0.50", 8080, HpErrNotConnected)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.msgType == HpError
  assert decoded.ip == "172.16.0.50"
  assert decoded.port == 8080
  assert decoded.errCode == HpErrNotConnected
  echo "PASS: error message roundtrip"

block test_all_error_codes:
  for code in [HpErrNoSuchPeer, HpErrNotConnected, HpErrNoSupport, HpErrNoSelf]:
    let msg = errorMsg("1.2.3.4", 1234, code)
    let encoded = encodeHolepunchMsg(msg)
    let decoded = decodeHolepunchMsg(encoded)
    assert decoded.errCode == code
  echo "PASS: all error codes"

block test_error_names:
  assert errorName(HpErrNoSuchPeer) == "NoSuchPeer"
  assert errorName(HpErrNotConnected) == "NotConnected"
  assert errorName(HpErrNoSupport) == "NoSupport"
  assert errorName(HpErrNoSelf) == "NoSelf"
  assert errorName(99) == "Unknown(99)"
  echo "PASS: error names"

block test_ipv6_roundtrip:
  let msg = rendezvousMsg("2001:0db8:0000:0000:0000:0000:0000:0001", 6882)
  assert msg.addrType == AddrIPv6

  let encoded = encodeHolepunchMsg(msg)
  assert encoded.len == 24  # 1+1+16+2+4
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.msgType == HpRendezvous
  assert decoded.addrType == AddrIPv6
  assert decoded.port == 6882
  assert decoded.errCode == 0
  # IPv6 addresses are canonicalized to RFC 5952 compressed form
  assert decoded.ip == "2001:db8::1"
  echo "PASS: IPv6 roundtrip"

block test_too_short_message:
  var caught = false
  try:
    discard decodeHolepunchMsg("x")
  except ValueError:
    caught = true
  assert caught
  echo "PASS: too short message"

block test_too_short_ipv4:
  var caught = false
  try:
    # msg_type + addr_type + partial address
    discard decodeHolepunchMsg("\x00\x00\x01\x02")
  except ValueError:
    caught = true
  assert caught
  echo "PASS: too short IPv4 message"

block test_port_encoding:
  # Test high port number
  let msg = connectMsg("255.255.255.255", 65535)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.ip == "255.255.255.255"
  assert decoded.port == 65535
  echo "PASS: port encoding (max port)"

block test_zero_address:
  let msg = connectMsg("0.0.0.0", 0)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.ip == "0.0.0.0"
  assert decoded.port == 0
  echo "PASS: zero address"

block test_constants:
  assert UtHolepunchName == "ut_holepunch"
  assert HpRendezvous == 0x00
  assert HpConnect == 0x01
  assert HpError == 0x02
  echo "PASS: constants"

block deferredConnect:
  var hp = initHolepunchState()
  let relay: RelayRef = ("[::1]:65001", 3'u32)
  let other: RelayRef = ("[::1]:65002", 4'u32)
  var swarm: array[20, byte]
  swarm[0] = 4
  let key = "[::1]:1234"
  const start = 1000.0
  hp.rememberConnect(key, relay, swarm, start, start)
  hp.rememberConnect(key, other, swarm, start + 1, start + 1)
  doAssert not hp.isExpected(key, start + 1) and not hp.isInFlight(key)
  doAssert not hp.isBackedOff(key, start + 1) and hp.attempts == 0
  doAssert not hp.claimDeferredConnect("[::1]:1235", start + 1)
  doAssert hp.claimDeferredConnect(key, start + 1.99)
  doAssert hp.introducer(key) == relay and hp.introducedOn(key, swarm)
  doAssert not hp.introducedOn(key, default(array[20, byte]))
  doAssert hp.attempts == 1 and hp.successes == 0
  hp.removeTarget(key)
  doAssert not hp.claimDeferredConnect(key, start + 1.99)
  hp.rememberConnect(key, relay, swarm, start, start)
  hp.rememberConnect(key, other, swarm, start + 1, start + 1)
  doAssert not hp.claimDeferredConnect(key, start + 2)
  hp.rememberConnect(key, relay, swarm, start, start)
  hp.dropDeferredConnect(key)
  doAssert not hp.claimDeferredConnect(key, start + 0.1)
  hp.rememberConnect(key, relay, swarm, start, start)
  hp.clearPending()
  doAssert not hp.claimDeferredConnect(key, start + 0.1)
  doAssert hp.attempts == 1 and hp.successes == 0
  echo "PASS: exact short-lived CONNECT attribution and shutdown cleanup"

block delayedListener:
  var hp = initHolepunchState()
  let relay: RelayRef = ("[::1]:65001", 3'u32)
  let key = "[::1]:1234"
  let swarm = default(array[20, byte])
  const received = 1000.0
  for delta in [-5.0, -0.5, 0.0, 0.5, 1.99, 2.0, 4.0, 11.0]:
    # Both the CONNECT consumer and the MSE listener may be delayed.
    hp.rememberConnect(key, relay, swarm, received, received + 5, received - 3)
    let claimed = hp.claimDeferredConnect(key, received + 10, received + delta)
    doAssert claimed == (delta >= -3.0 and delta < IncomingConnectGraceSec)
    doAssert not hp.claimDeferredConnect(key, received + 10, received + 1)
    hp.removeTarget(key)
  hp.rememberConnect(key, relay, swarm, received, received)
  hp.cleanupExpired(received + DefaultExpectedSec)
  doAssert not hp.claimDeferredConnect(key, received + DefaultExpectedSec, received + 1)
  hp.recordAttempt(key, relay.key, received, relay.generation, swarm, unconfirmed = true)
  doAssert not hp.expectedIncoming(key, received - 1, received + 5)
  doAssert hp.expectedIncoming(key, received + 1, received + 5)
  hp.markInFlight(key, received + 2, relay, swarm)
  doAssert not hp.expectedIncoming(key, received - 1, received + 5)
  doAssert hp.expectedIncoming(key, received + 1, received + 5)
  echo "PASS: late handoff uses the original SYN time and rejects prior socket generations"

block endpointOwnership:
  var hp = initHolepunchState()
  let key = "[::1]:65001"
  let now = epochTime()
  let swarm = default(array[20, byte])
  hp.recordAttempt(key, "relay", now - 7, 42, swarm, true)
  hp.retireTransport(key, 17, now - 2, closedAt = now - 4)
  doAssert hp.reusedEndpoint(key, now - 5)
  doAssert not hp.reusedEndpoint(key, now - 3)
  hp.handoffDial(key, swarm, 17, true)
  doAssert not hp.reusedEndpoint(key, now - 5)
  hp.recordAttempt(key, "other", now - 1, 43, swarm, true)
  doAssert hp.reusedEndpoint(key, now - 5) and not hp.claimDhtDial(key, swarm)
  for i in 0 ..< 128: hp.retireTransport("unrelated" & $i, 1, now)
  doAssert not hp.reusedEndpoint("fresh", now - 1)
  doAssert hp.reusedEndpoint(key, now - 5)
  hp.clearPending()
  doAssert not hp.reusedEndpoint(key, now - 5)
  echo "PASS: endpoint reuse is independent of the inspector log and scoped to the losing dial"

block deferredLimit:
  var hp = initHolepunchState()
  let relay: RelayRef = ("[::1]:6111", 1'u32)
  let swarm = default(array[20, byte])
  for i in 0 .. 16:
    let received = 1000.0 + 0.01 * i.float
    hp.rememberConnect("target" & $i, relay, swarm, received, received)
  doAssert not hp.claimDeferredConnect("target0", 1000.5)
  for i in 1 .. 16:
    doAssert hp.claimDeferredConnect("target" & $i, 1000.5)
  doAssert hp.attempts == 16 and hp.successes == 0
  echo "PASS: bounded deferred CONNECTs evict the oldest invitation"

echo "All holepunch tests passed!"
