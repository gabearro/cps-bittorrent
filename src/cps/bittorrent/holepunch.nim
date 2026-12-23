## BEP 55: Holepunch Extension.
##
## Enables NAT traversal via a relay peer. The initiating peer sends a
## rendezvous message to a relay, which forwards connect messages to both
## sides, prompting simultaneous uTP connection attempts.

import std/[strutils, tables, sets, times, math]
from std/net import parseIpAddress, IpAddressFamily
import utils

const
  UtHolepunchName* = "ut_holepunch"

  # Message types
  HpRendezvous* = 0x00'u8
  HpConnect* = 0x01'u8
  HpError* = 0x02'u8

  # Address types
  AddrIPv4* = 0x00'u8
  AddrIPv6* = 0x01'u8

  # Error codes
  HpErrNoSuchPeer* = 0x01'u32
  HpErrNotConnected* = 0x02'u32
  HpErrNoSupport* = 0x03'u32
  HpErrNoSelf* = 0x04'u32

type
  HolepunchMsg* = object
    msgType*: uint8
    addrType*: uint8
    ip*: string            ## Dotted-quad IPv4 or colon-hex IPv6
    port*: uint16
    errCode*: uint32

proc encodeHolepunchMsg*(msg: HolepunchMsg): string =
  ## Encode a holepunch message to binary format.
  ## Type and address family take one byte each, followed by the IPv4
  ## or IPv6 address, a two-byte port and a four-byte error code (zero on success).
  let address = parseIpAddress(msg.ip)
  let family = if address.family == IpAddressFamily.IPv4: AddrIPv4 else: AddrIPv6
  if msg.addrType != family:
    raise newException(ValueError, "holepunch address family mismatch")
  result = newStringOfCap(if family == AddrIPv4: 12 else: 24)
  result.add(char(msg.msgType))
  result.add(char(msg.addrType))
  if family == AddrIPv4:
    for b in address.address_v4: result.add(char(b))
  else:
    for b in address.address_v6: result.add(char(b))

  # Port (2 bytes big-endian)
  result.add(char((msg.port shr 8) and 0xFF))
  result.add(char(msg.port and 0xFF))

  # Error code (4 bytes big-endian)
  result.add(char((msg.errCode shr 24) and 0xFF))
  result.add(char((msg.errCode shr 16) and 0xFF))
  result.add(char((msg.errCode shr 8) and 0xFF))
  result.add(char(msg.errCode and 0xFF))

proc decodeHolepunchMsg*(data: string): HolepunchMsg =
  ## Decode a holepunch message from binary format.
  if data.len < 2:
    raise newException(ValueError, "holepunch message too short")

  result.msgType = data[0].byte
  result.addrType = data[1].byte
  if result.msgType > HpError:
    raise newException(ValueError, "unknown holepunch message type")

  if result.addrType != AddrIPv4 and result.addrType != AddrIPv6:
    raise newException(ValueError, "unknown holepunch addr_type: " & $result.addrType)

  # BEP 55 includes a zero error code on success. Libtorrent omits it.
  # Accept that compact form only for CONNECT and RENDEZVOUS messages.
  let endpointLen = if result.addrType == AddrIPv4: 8 else: 20
  if data.len != endpointLen + 4 and
      (data.len != endpointLen or result.msgType == HpError):
    raise newException(ValueError, "incorrect holepunch message length")
  var offset = 2
  if result.addrType == AddrIPv4:
    result.ip = $data[offset].byte & "." &
                $data[offset+1].byte & "." &
                $data[offset+2].byte & "." &
                $data[offset+3].byte
    offset += 4
  else:
    var parts: seq[string]
    for i in 0 ..< 8:
      let hi = data[offset + i*2].byte
      let lo = data[offset + i*2 + 1].byte
      let val = (uint16(hi) shl 8) or uint16(lo)
      parts.add(val.int.toHex(4).toLowerAscii())
    result.ip = canonicalizeIpv6(parts.join(":"))
    offset += 16

  # Port
  result.port = (uint16(data[offset].byte) shl 8) or uint16(data[offset+1].byte)
  offset += 2

  # Error code
  if data.len == offset: return
  result.errCode = (uint32(data[offset].byte) shl 24) or
                   (uint32(data[offset+1].byte) shl 16) or
                   (uint32(data[offset+2].byte) shl 8) or
                   uint32(data[offset+3].byte)
  if result.msgType != HpError and result.errCode != 0:
    raise newException(ValueError, "unexpected holepunch error code")

proc rendezvousMsg*(ip: string, port: uint16): HolepunchMsg =
  ## Create a rendezvous message to request holepunching via relay.
  HolepunchMsg(
    msgType: HpRendezvous,
    addrType: if ip.contains(':'): AddrIPv6 else: AddrIPv4,
    ip: ip,
    port: port,
    errCode: 0
  )

proc connectMsg*(ip: string, port: uint16): HolepunchMsg =
  ## Create a connect message to initiate uTP connection.
  HolepunchMsg(
    msgType: HpConnect,
    addrType: if ip.contains(':'): AddrIPv6 else: AddrIPv4,
    ip: ip,
    port: port,
    errCode: 0
  )

proc errorMsg*(ip: string, port: uint16, errCode: uint32): HolepunchMsg =
  ## Create an error message for failed rendezvous.
  HolepunchMsg(
    msgType: HpError,
    addrType: if ip.contains(':'): AddrIPv6 else: AddrIPv4,
    ip: ip,
    port: port,
    errCode: errCode
  )

proc errorName*(code: uint32): string =
  ## Human-readable name for an error code.
  case code
  of HpErrNoSuchPeer: "NoSuchPeer"
  of HpErrNotConnected: "NotConnected"
  of HpErrNoSupport: "NoSupport"
  of HpErrNoSelf: "NoSelf"
  else: "Unknown(" & $code & ")"

# ---------------------------------------------------------------------------
# HolepunchState: consolidated holepunch bookkeeping
# ---------------------------------------------------------------------------

const
  DefaultRetrySec* = 30.0        ## Initial backoff after a rendezvous attempt
  DefaultErrorBackoffSec* = 90.0 ## Backoff after receiving an error from relay
  BackoffMultiplier* = 1.5       ## Exponential growth per consecutive failure
  MaxBackoffSec* = 600.0         ## Ceiling for exponential backoff (10 min)
  DefaultExpectedSec* = 30.0     ## Window for expecting an incoming holepunch
  RelayResponseSec* = 5.0        ## Wait one scheduler cycle before trying another relay
  MaxCandidatesPerCycle* = 3     ## Max rendezvous candidates per loop cycle
  MaxRelaysPerTarget* = 6        ## Cap relay set size per target
  # A valid CONNECT may beat its incoming SYN while an outbound dial is
  # impossible. Keep just the evidence, without occupying a connection slot.
  IncomingConnectGraceSec* = 2.0
  MaxDeferredConnects = 16
  MaxRelayTargets = 2000         # Same bound as the PEX hint cache.

type
  RelayRef* = tuple[key: string, generation: uint32]
    ## An endpoint can reconnect while the introduced peer is handshaking.
    ## Only the original control connection may take credit.
  SwarmHash = array[20, byte]
  Introduction = tuple[via: RelayRef, swarm: SwarmHash]
  ExpectedPeer = tuple[expires: float, via: RelayRef, awaitingReply: bool, swarm: SwarmHash,
                       unconfirmed: bool]

  RelayRoute = object
    key: string
    retryAfter: float
    retries: int
    rejected: bool

  TargetRelays = object
    index: int
    routes: seq[RelayRoute]      # At most six. Last attempted goes to the back.

  HolepunchState* = object
    relayByTarget: Table[string, TargetRelays]
    targetKeys: seq[string]                       ## Round-robin scan across scheduler ticks
    cursor: int
    targetsByRelay: Table[string, HashSet[string]]  ## relay key -> target keys (inverse index)
    inFlight: Table[string, Introduction]           ## direct attempts awaiting a handshake
    expected: Table[string, ExpectedPeer]
    deferred: seq[tuple[key: string, received: float, route: Introduction]]
    backoff: Table[string, float]                   ## key -> retry-after epoch
    retryCount: Table[string, int]                  ## key -> consecutive failure count
    attempts*: int       ## Rendezvous requests sent and new invitations accepted.
    successes*: int      ## Coordinated uTP connections that completed the peer handshake.
    lastError*: string

## Remove all hole-punch state for the target endpoint.
proc removeTarget*(hp: var HolepunchState, targetKey: string)  # forward decl

proc initHolepunchState*(): HolepunchState =
  ## Initialize holepunch state.
  HolepunchState(
    relayByTarget: initTable[string, TargetRelays](),
    targetsByRelay: initTable[string, HashSet[string]](),
    inFlight: initTable[string, Introduction](),
    expected: initTable[string, ExpectedPeer](),
    backoff: initTable[string, float](),
    retryCount: initTable[string, int]()
  )

proc isBackedOff*(hp: HolepunchState, key: string): bool =
  ## Return whether hole punching is temporarily backed off.
  if key in hp.backoff:
    return hp.backoff[key] > epochTime()

proc clearPending*(hp: var HolepunchState) =
  ## Release routing and retry state on shutdown, preserving statistics.
  hp.relayByTarget.clear()
  hp.targetKeys.setLen(0)
  hp.cursor = 0
  hp.targetsByRelay.clear()
  hp.inFlight.clear()
  hp.expected.clear()
  hp.deferred.setLen(0)
  hp.backoff.clear()
  hp.retryCount.clear()

proc isBackedOff*(hp: HolepunchState, key: string, nowTs: float): bool =
  ## Return whether hole punching is temporarily backed off.
  if key in hp.backoff:
    return hp.backoff[key] > nowTs

proc isInFlight*(hp: HolepunchState, key: string): bool =
  ## Return whether a hole-punch attempt is in flight.
  key in hp.inFlight

proc isExpected*(hp: HolepunchState, key: string, nowTs = epochTime()): bool =
  ## Return whether a hole-punch response is expected.
  if key in hp.expected:
    return nowTs < hp.expected[key].expires

proc expectedFrom*(hp: HolepunchState, key, relay: string, nowTs = epochTime()): bool =
  ## True only for the relay currently handling a live rendezvous request.
  relay.len > 0 and hp.isExpected(key, nowTs) and hp.expected[key].awaitingReply and
    hp.expected[key].via.key == relay

proc expectedFrom*(hp: HolepunchState, key: string, via: RelayRef, nowTs = epochTime()): bool =
  ## A replacement connection at the same endpoint cannot answer an older request.
  hp.expectedFrom(key, via.key, nowTs) and hp.expected[key].via.generation == via.generation

proc solicitedConnect*(hp: HolepunchState, key: string, via: RelayRef,
                       swarm: SwarmHash, received, now: float): bool =
  ## A queued message cannot answer a request sent after it arrived.
  hp.expectedFrom(key, via, now) and hp.expected[key].swarm == swarm and
    received >= hp.expected[key].expires - DefaultExpectedSec

proc introducer*(hp: HolepunchState, key: string): RelayRef =
  ## Retain attribution until the peer handshake even if CONNECT arrived late.
  hp.inFlight.getOrDefault(key).via

proc introducedOn*(hp: HolepunchState, key: string, swarm: SwarmHash): bool =
  ## Check the wire identity that the relay used, even after it disconnected.
  key in hp.inFlight and hp.inFlight[key].swarm == swarm

proc expectedOn*(hp: HolepunchState, key: string, swarm: SwarmHash): bool =
  ## Check whether a live rendezvous targets this endpoint and wire swarm.
  hp.isExpected(key) and hp.expected[key].swarm == swarm

proc needsConfirmation*(hp: HolepunchState, key: string): bool =
  ## A speculative relay may not even know the target. An inbound SYN
  ## alone cannot establish that the relay introduced this peer.
  hp.isExpected(key) and hp.expected[key].unconfirmed and hp.expected[key].awaitingReply

proc hasRelayWork*(hp: HolepunchState, relay: string, nowTs: float): bool =
  ## Protect a control connection while it is arranging an introduction.
  ## A stale PEX hint alone must not pin an idle socket indefinitely.
  for attempt in hp.expected.values:
    if attempt.expires > nowTs and attempt.via.key == relay: return true
  for attempt in hp.inFlight.values:
    if attempt.via.key == relay: return true

proc clearInFlight*(hp: var HolepunchState, key: string) =
  ## Remove an in-flight hole-punch attempt.
  hp.inFlight.del(key)

proc clearExpected*(hp: var HolepunchState, key: string) =
  ## Remove an expected hole-punch response.
  hp.expected.del(key)

proc dropDeferredConnect*(hp: var HolepunchState, key: string) =
  ## Discard the pending invitation on endpoint reuse, including a TCP dial.
  for i in countdown(hp.deferred.high, 0):
    if hp.deferred[i].key == key:
      hp.deferred.del(i)
      break

proc rememberConnect*(hp: var HolepunchState, key: string, via: RelayRef,
                      swarm: SwarmHash, received: float, now = epochTime()) =
  ## Called only for a validated CONNECT. This must not authorize a dial,
  ## change peer limits or count a successful introduction.
  if via.key.len == 0 or received <= 0 or received > now or hp.isInFlight(key): return
  if hp.isExpected(key, now):
    # Keep the original simultaneous-open deadline. Don't rotate to a
    # second relay just because the reply arrived without room to dial.
    if hp.solicitedConnect(key, via, swarm, received, now):
      hp.expected[key].awaitingReply = false
      hp.backoff[key] = max(hp.backoff.getOrDefault(key), hp.expected[key].expires)
    return
  if now - received >= IncomingConnectGraceSec: return
  for i in countdown(hp.deferred.high, 0):
    let stamp = hp.deferred[i].received
    if now < stamp or now - stamp >= IncomingConnectGraceSec:
      hp.deferred.del(i)
    elif hp.deferred[i].key == key:
      return
  if hp.deferred.len >= MaxDeferredConnects:
    var oldest = 0
    for i in 1 ..< hp.deferred.len:
      if hp.deferred[i].received < hp.deferred[oldest].received: oldest = i
    hp.deferred.del(oldest)
  hp.deferred.add((key, received, (via, swarm)))

proc markInFlight*(hp: var HolepunchState, key: string, nowTs = epochTime(),
                   via = default(RelayRef), swarm = default(SwarmHash)) =
  ## Start the direct dial. A local rendezvous request already counted
  ## this attempt. Count a relay invitation on the responding side too.
  let expected = hp.isExpected(key, nowTs)
  if key notin hp.inFlight and not expected:
    inc hp.attempts
  # A crossed SYN can replace the outbound attempt before the relay's
  # CONNECT is delivered. Keep the introducer through either ordering.
  let route: Introduction = if via.key.len > 0: (via, swarm)
                            elif expected: (hp.expected[key].via, hp.expected[key].swarm)
                            else: hp.inFlight.getOrDefault(key)
  hp.inFlight[key] = route
  hp.expected[key] = (nowTs + DefaultExpectedSec, route.via, false, route.swarm, false)
  # A second relay is no longer needed during simultaneous open, even
  # when the outgoing dial fails before its incoming counterpart arrives.
  hp.backoff[key] = max(hp.backoff.getOrDefault(key), nowTs + DefaultExpectedSec)

proc claimDeferredConnect*(hp: var HolepunchState, key: string, now = epochTime()): bool =
  ## Only after an inbound uTP connection passes ordinary admission. Its
  ## requested swarm is checked separately when the handshake completes.
  for i in countdown(hp.deferred.high, 0):
    if hp.deferred[i].key != key: continue
    let invitation = hp.deferred[i]
    hp.deferred.del(i)
    if now < invitation.received or now - invitation.received >= IncomingConnectGraceSec or
        hp.isInFlight(key) or hp.isExpected(key, now): return false
    hp.markInFlight(key, now, invitation.route.via, invitation.route.swarm)
    return true

proc recordSuccess*(hp: var HolepunchState, key: string) =
  ## Record a successful holepunch connection. Resets backoff state
  ## and removes relay mappings — we no longer need relay candidates
  ## for a target we've directly connected to.
  hp.successes += 1
  hp.removeTarget(key)

proc recordError*(hp: var HolepunchState, key: string, errCode: uint32, nowTs = epochTime()) =
  ## Record a holepunch error from a relay. Applies exponential backoff.
  hp.lastError = errorName(errCode)
  hp.inFlight.del(key)
  hp.expected.del(key)
  # recordAttempt already counted this round when a relay was selected.
  let count = max(1, hp.retryCount.getOrDefault(key, 0))
  hp.retryCount[key] = count
  let backoff = min(DefaultErrorBackoffSec * pow(BackoffMultiplier,
                    float(count - 1)), MaxBackoffSec)
  hp.backoff[key] = nowTs + backoff

proc refreshRetry(hp: var HolepunchState, key: string, nowTs: float) =
  # Never overlap a direct dial or retry a busy route just because a
  # different relay fell silent. New routes may bypass a stale cooldown.
  var earliest = Inf
  for route in hp.relayByTarget[key].routes:
    if not route.rejected: earliest = min(earliest, route.retryAfter)
  if earliest == Inf: return
  if hp.isExpected(key, nowTs):
    let pending = hp.expected[key]
    if not pending.awaitingReply: return
    earliest = max(earliest, pending.expires - DefaultExpectedSec + RelayResponseSec)
  if earliest > nowTs: hp.backoff[key] = earliest
  else: hp.backoff.del(key)

proc recordAttempt*(hp: var HolepunchState, key: string, relayKey = "", nowTs = epochTime(),
                    generation = 0'u32, swarm = default(SwarmHash), unconfirmed = false) =
  ## Rotate the chosen relay to the back and back it off independently.
  hp.dropDeferredConnect(key)
  hp.attempts += 1
  hp.expected[key] = (nowTs + DefaultExpectedSec, (relayKey, generation), relayKey.len > 0, swarm, unconfirmed)
  var count = hp.retryCount.getOrDefault(key)
  var selected = -1
  if key in hp.relayByTarget:
    for i, route in hp.relayByTarget[key].routes:
      if route.key == relayKey:
        count = route.retries
        selected = i
        break
  count = min(16, count + 1)
  hp.retryCount[key] = count
  let backoff = min(DefaultRetrySec * pow(BackoffMultiplier,
                    float(count - 1)), MaxBackoffSec)
  if selected < 0:
    hp.backoff[key] = nowTs + backoff
  else:
    let route = RelayRoute(key: relayKey, retries: count, retryAfter: nowTs + backoff)
    hp.relayByTarget[key].routes.delete(selected)
    hp.relayByTarget[key].routes.add(route)
    hp.refreshRetry(key, nowTs)

proc eraseTarget(hp: var HolepunchState, target: string) =
  let index = hp.relayByTarget[target].index
  hp.targetKeys.del(index)
  if index < hp.targetKeys.len: hp.relayByTarget[hp.targetKeys[index]].index = index
  hp.relayByTarget.del(target)

proc releaseRelay(hp: var HolepunchState, target, relay: string) =
  if target in hp.relayByTarget:
    for i, route in hp.relayByTarget[target].routes:
      if route.key == relay:
        hp.relayByTarget[target].routes.delete(i)
        if hp.relayByTarget[target].routes.len == 0: hp.eraseTarget(target)
        break
  # A departed relay cannot answer our request. An active direct dial
  # no longer depends on the relay and keeps its simultaneous-open window.
  if target in hp.expected and hp.expected[target].awaitingReply and hp.expected[target].via.key == relay:
    hp.expected.del(target)
    hp.backoff.del(target)
  if target notin hp.relayByTarget and target notin hp.backoff:
    hp.retryCount.del(target)

proc forgetRelay*(hp: var HolepunchState, key: string) =
  ## Release pending routes when a peer disconnects or disables BEP 55.
  ## An unadvertised DHT request has no inverse PEX entry.
  if key in hp.targetsByRelay:
    let targets = hp.targetsByRelay[key]
    for target in targets:
      hp.releaseRelay(target, key)
    hp.targetsByRelay.del(key)
  var unanswered: seq[string]
  for target, pending in hp.expected:
    if pending.awaitingReply and pending.via.key == key:
      unanswered.add(target)
  for target in unanswered: hp.releaseRelay(target, key)

proc recordDisconnect*(hp: var HolepunchState, key: string, preserveAttempt = false) =
  ## Clean up all holepunch state for a disconnected peer.
  hp.inFlight.del(key)
  if not preserveAttempt:
    hp.backoff.del(key)
    hp.retryCount.del(key)
    hp.expected.del(key)
  hp.forgetRelay(key)

proc removeRelay*(hp: var HolepunchState, targetKey, relayKey: string) =
  ## A PEX drop withdraws only the reporting relay's link.
  if relayKey in hp.targetsByRelay:
    hp.targetsByRelay[relayKey].excl(targetKey)
    if hp.targetsByRelay[relayKey].len == 0: hp.targetsByRelay.del(relayKey)
  hp.releaseRelay(targetKey, relayKey)

proc hasRoute*(hp: HolepunchState, targetKey, relayKey: string): bool =
  ## Include cooled down and rejected routes so guesses cannot bypass them.
  if targetKey in hp.relayByTarget:
    for route in hp.relayByTarget[targetKey].routes:
      if route.key == relayKey: return true

proc hasRelay*(hp: HolepunchState, targetKey: string): bool =
  ## Whether any connected peer has advertised this endpoint.
  if targetKey in hp.relayByTarget:
    for route in hp.relayByTarget[targetKey].routes:
      if not route.rejected: return true

proc relayError*(hp: var HolepunchState, key, relay: string, code: uint32,
                 nowTs = epochTime()) =
  ## Accept an error only from the relay selected for this live request.
  ## A stale relay must not hold up an independently advertised route.
  if not hp.expectedFrom(key, relay, nowTs): return
  hp.recordError(key, code, nowTs)
  if key in hp.relayByTarget and code in [HpErrNotConnected, HpErrNoSupport,
                                          HpErrNoSuchPeer, HpErrNoSelf]:
    # Keep a bounded negative entry. Repeated PEX snapshots cannot
    # resurrect this route until a fresh advertisement after cooldown.
    for route in hp.relayByTarget[key].routes.mitems:
      if route.key == relay:
        route.rejected = true
        route.retryAfter = hp.backoff[key]
        break
    hp.refreshRetry(key, nowTs)

proc recordRelay*(hp: var HolepunchState, targetKey: string, relayKey: string,
                  nowTs = epochTime()) =
  ## Record that `relayKey` can relay for `targetKey`.
  ## Maintain both indexes, bounded by MaxRelaysPerTarget.
  if targetKey.len == 0 or relayKey.len == 0 or targetKey == relayKey: return
  if targetKey notin hp.relayByTarget:
    if hp.relayByTarget.len >= MaxRelayTargets: return
    hp.relayByTarget[targetKey] = TargetRelays(index: hp.targetKeys.len)
    hp.targetKeys.add(targetKey)
  for route in hp.relayByTarget[targetKey].routes.mitems:
    if route.key == relayKey:
      if route.rejected and nowTs >= route.retryAfter:
        route.rejected = false
        hp.refreshRetry(targetKey, nowTs)
      return
  if hp.relayByTarget[targetKey].routes.len >= MaxRelaysPerTarget: return
  hp.relayByTarget[targetKey].routes.add(RelayRoute(key: relayKey))
  # Maintain inverse index
  if relayKey notin hp.targetsByRelay:
    hp.targetsByRelay[relayKey] = initHashSet[string]()
  hp.targetsByRelay[relayKey].incl(targetKey)
  hp.refreshRetry(targetKey, nowTs)

proc removeTarget*(hp: var HolepunchState, targetKey: string) =
  ## Remove all state for a target peer.
  hp.dropDeferredConnect(targetKey)
  if targetKey in hp.relayByTarget:
    for route in hp.relayByTarget[targetKey].routes:
      let rk = route.key
      if rk in hp.targetsByRelay:
        hp.targetsByRelay[rk].excl(targetKey)
        if hp.targetsByRelay[rk].len == 0:
          hp.targetsByRelay.del(rk)
    hp.eraseTarget(targetKey)
  hp.backoff.del(targetKey)
  hp.retryCount.del(targetKey)
  hp.expected.del(targetKey)
  hp.inFlight.del(targetKey)

proc cleanupExpired*(hp: var HolepunchState, now = epochTime()) =
  ## Remove stale entries to prevent unbounded table growth.
  ## Call periodically (e.g., every 60s).
  var rejected: seq[tuple[target, relay: string]]
  for target, routes in hp.relayByTarget:
    for route in routes.routes:
      if route.rejected and route.retryAfter <= now:
        rejected.add((target, route.key))
  for item in rejected: hp.removeRelay(item.target, item.relay)
  var expiredBackoffs: seq[string]
  for k, v in hp.backoff:
    if v <= now:
      expiredBackoffs.add(k)
  for k in expiredBackoffs:
    hp.backoff.del(k)
    if k notin hp.inFlight and not hp.hasRelay(k):
      hp.retryCount.del(k)
  var expiredExpected: seq[string]
  for k, v in hp.expected:
    if v.expires <= now:
      expiredExpected.add(k)
  for k in expiredExpected:
    hp.expected.del(k)

  # Relay links live until a PEX drop, disconnect, eviction or success.
  # A still-connected relay need not repeat a PEX delta every minute.

iterator relayTargets*(hp: var HolepunchState): string =
  ## Continue where the previous pass ran out of peer slots.
  for i in 0 ..< hp.targetKeys.len:
    if hp.cursor >= hp.targetKeys.len: hp.cursor = 0
    let key = hp.targetKeys[hp.cursor]
    inc hp.cursor
    yield key

iterator relaysFor*(hp: HolepunchState, targetKey: string, nowTs = Inf): string =
  ## Yield non-rejected relays, optionally restricting to those ready now.
  if targetKey in hp.relayByTarget:
    for route in hp.relayByTarget[targetKey].routes:
      if not route.rejected and route.retryAfter <= nowTs:
        yield route.key
