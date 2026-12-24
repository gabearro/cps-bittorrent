## BEP 55: Holepunch Extension.
##
## Enables NAT traversal via a relay peer. The initiating peer sends a
## rendezvous message to a relay, which forwards connect messages to both
## sides, prompting simultaneous uTP connection attempts.

import std/[strutils, tables, sets, times, math, deques]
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
  MaxRetiredTransports = 2048    # Bound endpoint reuse checks under heavy churn.
  MaxRelayTargets = 2000         # Same bound as the PEX hint cache.
  MaxRecentRequests = 2048       # Includes routes that have disappeared from PEX.
  MaxRecentRelays = 128          # Shared across scheduled requests and direct races.

type
  RelayRef* = tuple[key: string, generation: uint32]
    ## An endpoint can reconnect while the introduced peer is handshaking.
    ## Only the original control connection may take credit.
  SwarmHash = array[20, byte]
  HolepunchRoute* = tuple[via: RelayRef, swarm: SwarmHash, probe: bool]
    ## Immutable evidence copied to the winning connection, independent of
    ## the scheduler's endpoint, retry and relay lifetimes.
  ExpectedPeer = object
    since, expires: float
    via: RelayRef
    swarm: SwarmHash
    awaitingReply, probe, crossedDht: bool
    predecessor: uint32          # Losing dial of this rendezvous, if already removed

  RelayRoute = object
    key: string
    retryAfter: float
    retries: int
    rejected: bool

  TargetRelays = object
    index: int
    routes: seq[RelayRoute]      # At most six. Last attempted goes to the back.

  RelayUse = object
    sent: array[MaxCandidatesPerCycle, float] # Newest first.
    lastProbe: float

  HolepunchExchange* = object
    ## Session counters, with no endpoint or peer identity. A request is
    ## queued locally. A reply is counted only if matched to that request.
    ## Probes are the subset sent for a DHT target without a PEX hint.
    requests*, connects*, declines*, invitations*, directWins*: int
    probes*, probeConnects*, probeDeclines*, probeSuccesses*: int

  HolepunchState* = object
    relayByTarget: Table[string, TargetRelays]
    targetKeys: seq[string]                       ## Round-robin scan across scheduler ticks
    cursor: int
    targetsByRelay: Table[string, HashSet[string]]  ## relay key -> target keys (inverse index)
    inFlight: Table[string, HolepunchRoute]         ## direct attempts awaiting a handshake
    expected: Table[string, ExpectedPeer]
    deferred: seq[tuple[key: string, received, relayStarted: float, route: HolepunchRoute]]
    retired: Deque[tuple[endpoint: string, generation: uint32, at, closed: float]]
    discardedThrough: float
    backoff: Table[string, float]                   ## key -> retry-after epoch
    retryCount: Table[string, int]                  ## key -> consecutive failure count
    # Outbound requests only. A successful introduction consumes the live
    # route, but neither a new PEX message nor an EOF means we can ask again.
    recentRequests: Table[tuple[target, relay: string], float]
    # Key by endpoint, not connection generation. Reconnecting to an
    # introducer does not give it another burst of speculative requests.
    relayUse: Table[string, RelayUse]
    attempts*: int       ## Rendezvous requests sent and new invitations accepted.
    successes*: int      ## Coordinated uTP connections that completed the peer handshake.
    exchange*: HolepunchExchange
    lastError*: string

## Remove all hole-punch state for the target endpoint.
proc removeTarget*(hp: var HolepunchState, targetKey: string)  # forward decl

proc initHolepunchState*(): HolepunchState =
  ## Initialize holepunch state.
  HolepunchState(
    relayByTarget: initTable[string, TargetRelays](),
    targetsByRelay: initTable[string, HashSet[string]](),
    inFlight: initTable[string, HolepunchRoute](),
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
  hp.retired.clear()
  hp.discardedThrough = 0
  hp.backoff.clear()
  hp.retryCount.clear()
  hp.recentRequests.clear()
  hp.relayUse.clear()

proc recent(at, now, period: float): bool {.inline.} =
  at > 0 and now >= at and now - at < period

proc mayRequest*(hp: HolepunchState, target, relay: string, now: float,
                 blind = false): bool {.inline.} =
  ## Do not use this for CONNECTs, incoming SYNs or handshakes. A peer can
  ## legitimately ask for its own introduction during our quiet period.
  if hp.recentRequests.getOrDefault((target, relay)) > now: return false
  hp.relayUse.withValue(relay, usage):
    if recent(usage.sent[^1], now, RelayResponseSec) or
        (blind and recent(usage.lastProbe, now, DefaultRetrySec)): return false
  true

proc noteRelay(hp: var HolepunchState, relay: string, now: float, blind: bool) =
  if relay.len == 0: return
  if hp.relayUse.len >= MaxRecentRelays and relay notin hp.relayUse:
    var oldest: string
    var earliest = Inf
    for key, usage in hp.relayUse:
      if usage.sent[0] < earliest:
        oldest = key
        earliest = usage.sent[0]
    hp.relayUse.del(oldest)
  var usage = hp.relayUse.getOrDefault(relay)
  for i in countdown(usage.sent.high, 1): usage.sent[i] = usage.sent[i - 1]
  usage.sent[0] = now
  if blind: usage.lastProbe = now
  hp.relayUse[relay] = usage

proc quietRoute(hp: var HolepunchState, target, relay: string, until: float) =
  if target.len == 0 or relay.len == 0: return
  let pair = (target, relay)
  hp.recentRequests.withValue(pair, previous):
    previous[] = max(previous[], until)
    return
  if hp.recentRequests.len >= MaxRecentRequests:
    # The wire budget ordinarily keeps the table well below this bound.
    # Prefer the nearest expiry if a burst of incoming introductions fills it.
    var oldest: tuple[target, relay: string]
    var earliest = Inf
    for key, expires in hp.recentRequests:
      if expires < earliest:
        oldest = key
        earliest = expires
    hp.recentRequests.del(oldest)
  hp.recentRequests[pair] = until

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

proc expectedIncoming*(hp: HolepunchState, key: string, syn: float, now = epochTime()): bool =
  ## A slow routing handshake must not inherit a later rendezvous.
  hp.isExpected(key, now) and (syn == 0 or (syn >= hp.expected[key].since and syn <= now))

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
    received >= hp.expected[key].since

proc activeIntroduction*(hp: HolepunchState, key: string): HolepunchRoute =
  ## Snapshot the introducer and swarm for the current transport only.
  hp.inFlight.getOrDefault(key)

proc introducer*(hp: HolepunchState, key: string): RelayRef =
  ## Retain attribution until the peer handshake even if CONNECT arrived late.
  hp.inFlight.getOrDefault(key).via

proc introducedOn*(hp: HolepunchState, key: string, swarm: SwarmHash): bool =
  ## Check the wire identity that the relay used, even after it disconnected.
  key in hp.inFlight and hp.inFlight[key].swarm == swarm

proc expectedOn*(hp: HolepunchState, key: string, swarm: SwarmHash): bool =
  ## Check whether a live rendezvous targets this endpoint and wire swarm.
  hp.isExpected(key) and hp.expected[key].swarm == swarm

proc handoffDial*(hp: var HolepunchState, key: string, swarm: SwarmHash,
                  generation: uint32, dht: bool) =
  ## A failed or crossed dial can finish before accept. Only that dial's
  ## own introduction may outlive its removal on this exact wire swarm.
  if hp.expectedOn(key, swarm):
    hp.expected[key].predecessor = generation
    hp.expected[key].crossedDht = dht

proc expireRetired(hp: var HolepunchState, now: float) =
  while hp.retired.len > 0 and now - hp.retired.peekFirst().at >= DefaultExpectedSec:
    discard hp.retired.popFirst()

proc retireTransport*(hp: var HolepunchState, key: string, generation: uint32, now = epochTime(),
                      closedAt = 0.0) =
  ## Keep ownership independent of the much shorter, user-visible event log.
  if generation == 0: return
  hp.expireRetired(now)
  if hp.retired.len >= MaxRetiredTransports:
    hp.discardedThrough = hp.retired.popFirst().at
  # Insertion order follows the client inbox. The actual close may have
  # preceded a new CONNECT that was also delayed in that inbox.
  let closed = if closedAt > 0 and closedAt <= now: closedAt else: now
  hp.retired.addLast((key, generation, now, closed))

proc reusedEndpoint*(hp: HolepunchState, key: string, received: float, now = epochTime()): bool =
  ## A queued CONNECT cannot cross a closed owner's boundary. Only an
  ## outstanding request can identify the old dial as this SYN's loser.
  if received <= hp.discardedThrough: return true
  let predecessor = if hp.isExpected(key, now): hp.expected[key].predecessor else: 0'u32
  for i in countdown(hp.retired.len - 1, 0):
    let record {.cursor.} = hp.retired[i]
    if record.at < received: break
    if record.endpoint == key and received <= record.closed and
        record.generation != predecessor: return true

proc claimDhtDial*(hp: var HolepunchState, key: string, swarm: SwarmHash): bool =
  ## A fresh request, failed relay, expired attempt or other swarm
  ## cannot inherit the old handshake statistic.
  if hp.expectedOn(key, swarm) and hp.expected[key].crossedDht:
    hp.expected[key].crossedDht = false
    return true

proc needsConfirmation*(hp: HolepunchState, key: string): bool =
  ## A PEX hint selects a relay. Only a negotiated CONNECT confirms it
  ## introduced this endpoint. The reserved inbound slot is independent.
  hp.isExpected(key) and hp.expected[key].awaitingReply

proc introductionWindow*(hp: HolepunchState, key: string, swarm: SwarmHash,
                         now = epochTime()): tuple[since, until: float] =
  ## SYN admission window for a confirmed relay message, without consuming
  ## the proof. A PEX hint or a rendezvous awaiting its reply grants nothing.
  if hp.isExpected(key, now):
    let e = hp.expected[key]
    if not e.awaitingReply and e.via.key.len > 0 and e.swarm == swarm:
      return (e.since, e.expires)
    return
  if hp.isInFlight(key): return
  for invitation in hp.deferred:
    if invitation.key == key and invitation.route.swarm == swarm and
        invitation.received <= now and now - invitation.received < DefaultExpectedSec:
      return (max(invitation.relayStarted, invitation.received - DefaultExpectedSec),
              invitation.received + IncomingConnectGraceSec)

iterator confirmedIntroductions*(hp: HolepunchState, now: float): tuple[key: string, swarm: SwarmHash] =
  ## Pending CONNECTs that can still admit a new SYN when the listener
  ## changes policy. Never export an unanswered local rendezvous request.
  for key, attempt in hp.expected.pairs:
    if not attempt.awaitingReply and attempt.via.key.len > 0 and
        now >= attempt.since and now < attempt.expires:
      yield (key, attempt.swarm)
  for invitation in hp.deferred:
    if invitation.received <= now and now - invitation.received < IncomingConnectGraceSec and
        not hp.isExpected(invitation.key, now) and not hp.isInFlight(invitation.key):
      yield (invitation.key, invitation.route.swarm)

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

proc expireDeferred(hp: var HolepunchState, now: float) =
  for i in countdown(hp.deferred.high, 0):
    let received = hp.deferred[i].received
    if now < received or now - received >= DefaultExpectedSec:
      hp.deferred.del(i)

proc noteConnect(hp: var HolepunchState, key: string) =
  # A deferred invitation, an incoming SYN and the outgoing uTP dial can
  # all refer to the same reply. Consume its credit only once.
  if hp.expected[key].awaitingReply:
    inc hp.exchange.connects
    if hp.expected[key].probe: inc hp.exchange.probeConnects
    hp.expected[key].awaitingReply = false

proc rememberConnect*(hp: var HolepunchState, key: string, via: RelayRef,
                      swarm: SwarmHash, received: float, now = epochTime(),
                      relayStarted = 0.0) =
  ## Called only for a validated CONNECT. This must not authorize a dial,
  ## change peer limits or count a successful introduction.
  if via.key.len == 0 or received <= 0 or received > now or received < relayStarted or
      now - received >= DefaultExpectedSec or hp.isInFlight(key): return
  if hp.isExpected(key, now):
    # Keep the original simultaneous-open deadline. Don't rotate to a
    # second relay just because the reply arrived without room to dial.
    if hp.solicitedConnect(key, via, swarm, received, now):
      hp.noteConnect(key)
      hp.backoff[key] = max(hp.backoff.getOrDefault(key), hp.expected[key].expires)
    return
  # The shared listener may still be reading the encryption or routing
  # header. Retention covers that work. The two-second SYN grace is
  # checked against the actual packet time when the stream is handed off.
  hp.expireDeferred(now)
  for i in countdown(hp.deferred.high, 0):
    if hp.deferred[i].key == key and hp.deferred[i].route.swarm == swarm:
      if received - hp.deferred[i].received < IncomingConnectGraceSec: return
      hp.deferred.del(i)
  if hp.deferred.len >= MaxDeferredConnects:
    var oldest = 0
    for i in 1 ..< hp.deferred.len:
      if hp.deferred[i].received < hp.deferred[oldest].received: oldest = i
    hp.deferred.del(oldest)
  hp.deferred.add((key, received, relayStarted, (via, swarm, false)))

proc markInFlight*(hp: var HolepunchState, key: string, nowTs = epochTime(),
                   via = default(RelayRef), swarm = default(SwarmHash), since = 0.0) =
  ## Start the direct dial. A local rendezvous request already counted
  ## this attempt. Count a relay invitation on the responding side too.
  let expected = hp.isExpected(key, nowTs)
  if key notin hp.inFlight and not expected:
    inc hp.attempts
    inc hp.exchange.invitations
  if expected and via.key.len > 0 and hp.expected[key].via == via and hp.expected[key].swarm == swarm:
    hp.noteConnect(key)
  # A crossed SYN can replace the outbound attempt before the relay's
  # CONNECT is delivered. Keep the introducer through either ordering.
  let probe = expected and hp.expected[key].probe
  let route: HolepunchRoute = if via.key.len > 0: (via, swarm, probe)
                              elif expected: (hp.expected[key].via, hp.expected[key].swarm, probe)
                              else: hp.inFlight.getOrDefault(key)
  hp.inFlight[key] = route
  let earliest = if expected: hp.expected[key].since else: since
  hp.expected[key] = ExpectedPeer(since: earliest, expires: nowTs + DefaultExpectedSec,
    via: route.via, swarm: route.swarm, probe: route.probe,
    crossedDht: expected and hp.expected[key].crossedDht)
  # A second relay is no longer needed during simultaneous open, even
  # when the outgoing dial fails before its incoming counterpart arrives.
  hp.backoff[key] = max(hp.backoff.getOrDefault(key), nowTs + DefaultExpectedSec)

proc takeDeferredConnects*(hp: var HolepunchState, key: string, now = epochTime(),
                           acceptedAt = 0.0): seq[HolepunchRoute] =
  ## Hand off evidence once, after normal inbound uTP admission. Two
  ## introductions can refer to the distinct wire swarms of one hybrid.
  let syn = if acceptedAt > 0: acceptedAt else: now
  let eligible = syn <= now and not hp.isInFlight(key) and not hp.isExpected(key, now)
  for i in countdown(hp.deferred.high, 0):
    if hp.deferred[i].key != key: continue
    let invitation = hp.deferred[i]
    hp.deferred.del(i)
    if not eligible or syn < invitation.relayStarted or now < invitation.received or
        now - invitation.received >= DefaultExpectedSec or
        syn - invitation.received >= IncomingConnectGraceSec or
        invitation.received - syn >= DefaultExpectedSec or result.len >= 2: continue
    result.add(invitation.route)
  if result.len != 0:
    hp.markInFlight(key, now, result[0].via, result[0].swarm)

proc claimDeferredConnect*(hp: var HolepunchState, key: string, now = epochTime(),
                           acceptedAt = 0.0): bool =
  ## Claim an invitation when only one wire swarm is possible.
  hp.takeDeferredConnects(key, now, acceptedAt).len > 0

proc recordSuccess*(hp: var HolepunchState, key: string, fromProbe: bool) =
  ## Record a successful holepunch connection. Resets backoff state
  ## and removes relay mappings — we no longer need relay candidates
  ## for a target we've directly connected to.
  hp.successes += 1
  if fromProbe: inc hp.exchange.probeSuccesses
  hp.removeTarget(key)

proc recordSuccess*(hp: var HolepunchState, key: string) =
  ## Complete the running attempt when no peer handoff is needed.
  hp.recordSuccess(key, hp.activeIntroduction(key).probe)

proc recordError*(hp: var HolepunchState, key: string, errCode: uint32, nowTs = epochTime()) =
  ## Record a holepunch error from a relay. Applies exponential backoff.
  # An unhinted DHT lookup commonly asks a relay that does not know the
  # target. Retain the decline in history without raising a protocol alarm.
  if not (key in hp.expected and hp.expected[key].probe and
          errCode in [HpErrNotConnected, HpErrNoSuchPeer, HpErrNoSupport]):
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
  inc hp.exchange.requests
  if unconfirmed: inc hp.exchange.probes
  hp.noteRelay(relayKey, nowTs, unconfirmed)
  hp.expected[key] = ExpectedPeer(since: nowTs, expires: nowTs + DefaultExpectedSec,
    via: (relayKey, generation), awaitingReply: relayKey.len > 0, swarm: swarm, probe: unconfirmed)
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
  hp.quietRoute(key, relayKey, nowTs + backoff)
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

proc recordDisconnect*(hp: var HolepunchState, key: string, preserveAttempt = false,
                       introducedBy = "", nowTs = epochTime()) =
  ## Only a confirmed introduction starts a new quiet period at EOF.
  ## A crossed or failed dial still belongs to the pending rendezvous.
  hp.quietRoute(key, introducedBy, nowTs + DefaultRetrySec)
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
  inc hp.exchange.declines
  if hp.expected[key].probe: inc hp.exchange.probeDeclines
  hp.recordError(key, code, nowTs)
  hp.quietRoute(key, relay, hp.backoff[key])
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
  hp.expireDeferred(now)
  hp.expireRetired(now)
  var done: seq[tuple[target, relay: string]]
  for pair, expires in hp.recentRequests:
    if expires <= now: done.add(pair)
  for pair in done: hp.recentRequests.del(pair)
  var idle: seq[string]
  for key, usage in hp.relayUse:
    if now - usage.sent[0] >= DefaultRetrySec: idle.add(key)
  for key in idle: hp.relayUse.del(key)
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
  ## Spread simultaneous targets across the relays that advertised them.
  ## Stable ties preserve the per-target retry rotation. At most six entries.
  if targetKey in hp.relayByTarget:
    var ready: array[MaxRelaysPerTarget, tuple[key: string, count: int, last: float]]
    var n = 0
    for route in hp.relayByTarget[targetKey].routes:
      if route.rejected or route.retryAfter > nowTs or
          not hp.mayRequest(targetKey, route.key, nowTs): continue
      var item = (key: route.key, count: 0, last: 0.0)
      hp.relayUse.withValue(route.key, usage):
        if recent(usage.sent[0], nowTs, DefaultRetrySec):
          item.last = usage.sent[0]
          for at in usage.sent:
            if recent(at, nowTs, RelayResponseSec): inc item.count
      var pos = n
      while pos > 0 and (item.count, item.last) < (ready[pos-1].count, ready[pos-1].last):
        ready[pos] = ready[pos-1]
        dec pos
      ready[pos] = item
      inc n
    for i in 0 ..< n: yield ready[i].key
