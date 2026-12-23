## Time the discovery queue, with one slot reopening at each connection tick.
## No transport or discovery service is started.
include cps/bittorrent/client
import std/[algorithm, monotimes]

let tc = newMagnetClient(default(array[20, byte]), @[], "queue benchmark")
tc.natMgr = NatManager(localIp: "192.168.10.10")
var endpoints: seq[string]
for index in 0 ..< MaxPendingPeers:
  endpoints.add("10." & $((index * 43) mod 251) & ".32.1")

var samples: seq[int64]
for trial in 0 ..< 11:
  let start = getMonoTime()
  for i, ip in endpoints:
    doAssert tc.queuePeerIfNeeded(ip, uint16(2000 + i), srcLsd)
  var previous = 0'u32
  while tc.pendingPeers.len > 0:
    when declared(popPendingPeer):
      let candidate = tc.popPendingPeer()
    else:
      tc.sortPendingPeersByPriority(tc.natMgr.localIp)
      let candidate = tc.pendingPeers[0]
      tc.pendingPeers.delete(0)
    let rank = peerPriority(tc.natMgr.localIp, candidate.ip)
    doAssert rank >= previous
    previous = rank
  samples.add((getMonoTime() - start).inMicroseconds)
samples.sort()
echo MaxPendingPeers, " pending peers (median of 11): ", samples[samples.len div 2], " us"
