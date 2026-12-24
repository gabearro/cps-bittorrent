## Multiple PEX sources for one endpoint share a bounded set of routes.
## Exercise the same forward and reverse indexes used by the scheduler.
import std/[sequtils, sets]
import cps/bittorrent/holepunch

const
  target = "[2001:db8::1]:6881"
  second = "192.0.2.2:7000"
  third = "192.0.2.3:7000"
  now = 1000.0

block replaceFullRoute:
  var hp = initHolepunchState()
  var relays: seq[string]
  for i in 0 ..< MaxRelaysPerTarget:
    let relay = "192.0.2.4:" & $(6000 + i)
    relays.add(relay)
    hp.recordRelay(target, relay, now)
    hp.recordRelay(target, relay, now) # repeated PEX must not displace another relay

  let spare = "[2001:db8::5]:6000"
  hp.recordRelay(target, spare, now)
  doAssert toSeq(hp.relaysFor(target, now)) == relays
  doAssert not hp.hasRoute(target, spare)

  # Losing an arbitrary control connection opens exactly one place.
  let middle = relays.len div 2
  let lost = relays[middle]
  hp.recordDisconnect(lost, nowTs = now)
  hp.recordRelay(target, spare, now)
  relays.delete(middle)
  relays.add(spare)
  doAssert toSeq(hp.relaysFor(target, now)) == relays
  doAssert not hp.hasRoute(target, lost)
  for relay in relays: hp.recordDisconnect(relay, nowTs = now)
  doAssert not hp.hasRelay(target)
  doAssert toSeq(hp.relayTargets()).len == 0
  echo "PASS: repeated PEX, full relay sets and replacement after disconnect"

block independentWithdrawals:
  var hp = initHolepunchState()
  let a = "192.0.2.4:6000"
  let b = "192.0.2.4:6001"
  for key in [target, second, third]:
    hp.recordRelay(key, a, now)
    hp.recordRelay(key, b, now)
  hp.removeRelay(target, a) # a withdrew only the IPv6 endpoint
  hp.removeTarget(second)
  hp.recordRelay(second, a, now) # reused after removal from both indexes
  hp.forgetRelay(b)
  doAssert toSeq(hp.relaysFor(target, now)).len == 0
  doAssert toSeq(hp.relaysFor(second, now)) == @[a]
  doAssert toSeq(hp.relaysFor(third, now)) == @[a]
  let remaining = toSeq(hp.relayTargets())
  doAssert remaining.len == 2 and remaining.toHashSet == [second, third].toHashSet

  hp.forgetRelay(a)
  doAssert toSeq(hp.relayTargets()).len == 0
  echo "PASS: withdrawal and target reuse preserve unrelated routes and the scheduler index"
