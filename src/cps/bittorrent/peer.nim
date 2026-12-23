## BitTorrent peer connection.
##
## Handles async communication with a single peer using the CPS runtime.
## Each peer runs as an independent CPS task with its own read/write loops.

import std/[times, deques, atomics, options]
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/tcp
import cps/io/buffered
import cps/io/timeouts
import cps/concurrency/channels
import cps/private/spinlock
import peer_protocol
import merkle
import pieces
import extensions
from holepunch import UtHolepunchName
import utp_stream
import network_route
import mse
import ratelimit
import utils

const
  MaxPendingRequests* = 512     ## Max outstanding block requests per peer
  MaxQueuedUploads* = 64        ## Advertised BEP 10 request queue per peer
  MaxQueuedUploadBytes* = 8 * 1024 * 1024  ## Payload waiting to write across a torrent
  MaxQueuedHashBytes* = 1024 * 1024  ## BEP 52 replies waiting on one socket
  KeepAliveIntervalMs* = 90000  ## Send keep-alive every 90s
  PeerTimeoutMs* = 120000       ## Disconnect after 120s of silence
  MaxMessageSize* = 2 * 1024 * 1024  ## 2 MiB max message size
  UtpFallbackTimeoutMs* = 2000  ## uTP connect timeout before TCP fallback
  UtpPreferredTimeoutMs* = 5000 ## uTP connect timeout for peers known to support uTP (from PEX)
  ReadQuantum = BlockSize + 13  ## One normal PIECE frame including its header
  ClientName = "NimCPS/0.1.0"

proc canonicalPeerAddress*(ip: string, port: uint16): tuple[host, key: string] =
  ## Use the same IP spelling for per-host limits and endpoint lookups.
  if ip.contains(':'):
    # A displayed [address] may come back from an explicit peer entry.
    # Brackets belong only in the endpoint key, never in the dial host.
    let raw = if ip[0] == '[' and ip[^1] == ']': ip[1 .. ^2] else: ip
    let host = unmapIpv4(raw)
    if host != raw: return (host, host & ":" & $port)
    let canonical = canonicalizeIpv6(raw)
    return (canonical, "[" & canonical & "]:" & $port)
  (ip, ip & ":" & $port)

proc formatPeerAddr*(ip: string, port: uint16): string =
  ## Return an address such as ``1.2.3.4:6881`` or ``[2001:db8::1]:6881``.
  ## Enclose canonical IPv6 addresses in brackets.
  canonicalPeerAddress(ip, port).key

type
  TransportKind* = enum
    ptTcp
    ptUtp

  PeerSource* = enum
    srcUnknown    ## Source not tracked
    srcTracker    ## Discovered via HTTP/UDP tracker announce
    srcDht        ## Discovered via DHT get_peers
    srcPex        ## Discovered via PEX (Peer Exchange, BEP 11)
    srcLsd        ## Discovered via LSD (Local Service Discovery, BEP 14)
    srcIncoming   ## Peer connected to us (accept loop)
    srcHolepunch  ## Connected via BEP 55 holepunch
    srcManual     ## User-specified numeric endpoint
    srcMagnet     ## Explicit BEP 9 x.pe hint

  PeerState* = enum
    psConnecting
    psHandshaking
    psActive
    psDisconnected

  ConnectionStep* = enum
    ## Retain the last operation after the transport itself is gone.
    stepUnknown, stepTcpConnect, stepUtpConnect, stepNegotiation,
    stepHandshake, stepExtensions, stepSession

  PeerEventKind* = enum
    pekConnected
    pekDisconnected
    pekHandshake
    pekChoke
    pekUnchoke
    pekInterested
    pekNotInterested
    pekHave
    pekBitfield
    pekBlock           ## Received a piece block
    pekRequest         ## Peer requests a block from us
    pekCancel
    pekError
    pekExtHandshake    ## Extension handshake received (BEP 10)
    pekExtMessage      ## Extension message received (BEP 10)
    pekHaveAll         ## BEP 6: peer has all pieces
    pekHaveNone        ## BEP 6: peer has no pieces
    pekSuggestPiece    ## BEP 6: peer suggests a piece
    pekRejectRequest   ## BEP 6: peer rejected our request
    pekAllowedFast     ## BEP 6: piece requestable while choked
    pekHashRequest     ## BEP 52 file tree request
    pekHashes
    pekHashReject
    pekPort            ## BEP 5: DHT port

  PeerEvent* = object
    peerId*: array[20, byte]
    peerAddr*: string
    connGeneration*: uint32  ## Generation of the PeerConn that emitted this event
    case kind*: PeerEventKind
    of pekConnected, pekDisconnected, pekChoke, pekUnchoke,
       pekInterested, pekNotInterested, pekHaveAll, pekHaveNone:
      discard
    of pekHandshake:
      hsInfoHash*: array[20, byte]
      hsPeerId*: array[20, byte]
      supportsExtensions*: bool
      supportsFastExt*: bool
    of pekHave, pekSuggestPiece, pekAllowedFast:
      haveIndex*: uint32
    of pekBitfield:
      bitfield*: seq[byte]
    of pekBlock:
      blockIndex*: uint32
      blockBegin*: uint32
      blockRequestClock*: float  ## Arrival before waiting for the client inbox or disk queue
      blockData*: string
    of pekRequest, pekCancel, pekRejectRequest:
      reqIndex*: uint32
      reqBegin*: uint32
      reqLength*: uint32
    of pekError:
      errMsg*: string
    of pekExtHandshake:
      extRegistry*: ExtensionRegistry
    of pekExtMessage:
      extName*: string    ## Extension name (e.g., "ut_metadata", "ut_pex")
      extPayload*: string ## Raw extension message payload
      hpReceivedAt*: float ## Negotiated BEP 55 frame arrival, before inbox backpressure
    of pekPort:
      dhtPort*: uint16
    of pekHashRequest, pekHashes, pekHashReject:
      hashRequest*: HashRequest
      hashes*: string

  UploadBudget* = ref object
    ## Shared by a torrent's writers, including choked peers using allowed-fast.
    queued: Atomic[int]

  UploadSlot = object
    index, offset, length: uint32
    cancelled: bool

  PeerSchedulingStats* = object
    ## Owned snapshot for a peer connection. Counters reflect matched block
    ## requests only. Local cancellations and unsolicited frames are neutral.
    score*: int                 ## 0..100. A new source starts at 50.
    responseMs*: int            ## Smoothed response including queue time, zero until sampled
    bytesPerSecond*: int64      ## Useful payload rate of the last active delivery train
    completed*, rejected*, timedOut*: int
    reliability*: float         ## Recent success fraction, from zero to one
    pending*, target*: int      ## Actual depth and effective ceiling after local caps

  PeerTrackerExchangeStats* = object
    ## One connection. Advertisement alone does not imply mutual support.
    advertised*, negotiated*: bool
    messagesSent*, messagesReceived*: int
    urlsSent*, urlsReceived*, urlsAccepted*, urlsRejected*: int
    lastActivity*: float

  TrackerExchangeTraffic* = ref object
    ## Allocated only for peers exchanging tracker messages. The callback
    ## retains the bounded activity log, never a peer or a torrent client.
    stats*: PeerTrackerExchangeStats
    didSend*: proc(peer: PeerConn, count: int, now: float) {.closure, gcsafe.}

  RequestMark = object
    sent: float                 # Request clock excludes local bandwidth and inbox waits.
    ahead: int                  # Queue occupancy at submission, before this request
    completed: int              # Matched responses already seen at submission

  PeerConn* = ref object
    route*: NetworkRoute
    ip*: string
    port*: uint16
    cachedAddr*: string       ## Formatted "ip:port" — computed once, reused everywhere
    state*: PeerState
    handshakeComplete*: bool  ## Wire handshake succeeded, even if pekConnected is still queued
    wasConnected*: bool       ## Client moved this slot from half-open to active
    slotRotated*: bool        ## Local replacement of a stale peer is not an IP failure
    slotDraining*: bool       ## Finish outstanding payloads before yielding a reduced connection slot
    closedByPolicy*: bool     ## A later unban must not turn a local close into a failed dial
    inbound*: bool            ## Accepted this transport locally, including via BEP 55
    transport*: TransportKind
    stream: AsyncStream
    reader: BufferedReader
    events*: AsyncChannel[PeerEvent]
    commands*: AsyncChannel[PeerMessage]
    peerId*: array[20, byte]
    remotePeerId*: array[20, byte]
    infoHash*: array[20, byte]   ## Dial route, then the negotiated swarm after handshake
    infoHashV2*: Hash256          ## Known full identity for hybrid upgrades
    handshakeHash: array[20, byte] ## Initial swarm before BEP 52 upgrade
    usingV2*: bool                ## Selected by the wire handshake
    alternateHash*: array[20, byte] ## Other hybrid swarm for inbound handshakes
    hashRetryAt*: float           ## BEP 52 source backoff after rejection or timeout
    amChoking*: bool       ## We are choking the peer
    amInterested*: bool    ## We are interested in the peer
    interestCandidate*: int ## One offered, wanted piece plus one. 0 unknown, -1 exhausted.
    peerChoking*: bool     ## Peer is choking us
    peerInterested*: bool  ## Peer is interested in us
    peerBitfield*: seq[byte]
    pendingHaveAll*: bool  ## Received HAVE_ALL while the magnet piece count was unknown
    requestProgressAt*: float  ## Last progress in this peer's request clock
    inboxBlocks*: int          ## Complete frames awaiting TorrentClient dispatch
    trackInboxBlocks*: bool    ## Only the managed inbox acknowledges each frame
    readWaitAt, readWaited: float
    requestRetryAt*: float     ## Pause refills until this time after a reject or timeout
    requestDepth*: int         ## Learned pipeline depth before reqq and storage caps
    playbackBurst*: int        ## Consecutive playback requests since background service
    deliveryStart, firstDelivery, lastDelivery, responseDelay, blocksPerSecond: float
    delivered: int
    deliveredBytes, firstBytes: int
    usefulRate, requestDelay, flightDelay, variation: float
    lastMatchedAt: float        # Receipt clock, before the client inbox and disk queue
    responses, rejections, timeouts: int
    recentSuccess: float
    marks: seq[RequestMark]    # Same swap-delete order as activeRequests, bounded by reqq
    lastUploadGrant*: uint64   ## Regular round-robin grant order on this connection
    pendingRequests*: int
    activeRequests*: seq[tuple[pieceIdx: int, offset: int]]  ## Blocks currently in-flight to this peer
    lastActivity*: float
    lastPieceTime*: float   ## Last time we received piece data from this peer
    bytesDownloaded*: int64
    bytesUploaded*: int64
    # Per-interval snapshots for instantaneous rate calculation (unchokeLoop)
    prevBytesDownloaded*: int64
    prevBytesUploaded*: int64
    # BEP 10: Extension Protocol
    extensions*: ExtensionRegistry
    remoteListenPort*: uint16   ## Remote listen port from BEP 10 "p"
    localUtpPort*: uint16       ## BEP 10 "p" is the TCP listen port. Legacy field name.
    peerSupportsExtensions*: bool
    handledExtHandshake*: bool    ## Only the first BEP 10 event may trigger a transport change
    peerShareMode*: bool          ## A selective uploader is not a potential full download.
    availabilityKnown*: bool     ## Received a bitfield, availability shorthand or HAVE.
    superSeedHidden*: bool       ## This connection started with an empty availability map.
    superSeedOffer*: int         ## The one advertised piece plus one, or zero when waiting.
    sentShareModeId*: uint8      ## Last negotiated share_mode ID acknowledged on this connection.
    sentTrackers*: seq[string]   ## Bounded BEP 28 history for this peer.
    lastTexSent*, lastTexReceived*: float ## Per-peer tracker exchange clocks.
    texTraffic*: TrackerExchangeTraffic
    peerSupportsFastExt*: bool
    localDhtPort*: uint16          ## Zero until the public DHT socket is bound
    peerSupportsDht*, receivedDhtPort*: bool
    localMetadataSize*: int       ## Size of our raw info dict (for BEP 9/10)
    # BEP 6: Fast Extension
    allowedFastSet*: seq[uint32]  ## Pieces we can request while choked (inbound: remote told us)
    outboundAllowedFast*: seq[uint32]  ## Pieces remote can request while choked (outbound: we told them)
    # uTP transport
    utpManager*: UtpManager       ## Shared uTP manager (nil = TCP only)
    utpConnectTimeoutMs*: int     ## Per-peer uTP connect timeout
    pendingUtp: CpsFuture[UtpStream]
    pendingTcp: CpsFuture[TcpStream]
    # MSE/PE (Message Stream Encryption)
    encryptionMode*: EncryptionMode  ## Desired encryption mode
    mseEncrypted*: bool              ## Whether MSE RC4 is active
    # BEP 21: upload_only
    peerUploadOnly*: bool  ## Remote peer is a partial seed
    # BEP 40: Canonical Peer Priority
    priority*: uint32      ## CRC32C-based peer priority (lower = higher)
    # PEX-discovered capability hints (BEP 11 added.f)
    pexFlags*: uint8
    pexHasUtp*: bool
    pexHasHolepunch*: bool
    # BEP 6 suggest-piece hints
    suggestedPieces*: seq[int]
    # Discovery source
    source*: PeerSource    ## How this peer was discovered
    connectionStep*: ConnectionStep
    pendingDhtDial*: bool  ## Count the first successful handshake on this dial once
    duringRendezvous*: bool  ## Ordinary dial started during a local BEP 55 request
    matchedConnect*: bool    ## The requested relay's CONNECT joined this dial
    relayedConnections*: int ## Successful introductions made on this control connection
    introducedBy*: string   ## Control endpoint for a confirmed BEP 55 connection
    closeReason*: string    ## Bounded diagnostic, set before retiring the connection
    yieldedUtp: bool         ## Crossed SYNs elected the incoming stream (uploadLock)
    # BEP 16: Super Seeding
    isSuperSeeder*: bool   ## Detected super seeder (HAVE without prior BITFIELD)
    # Seeder eviction
    connectedAt*: float    ## Timestamp when connection was established
    reconnectedAt*: float  ## Start of the replacement transport after a TCP upgrade
    markedSeedAt*: float   ## When peer was marked as seeder for eviction (0 = not marked)
    pexCountAtMark*: int   ## PEX peers received at time of marking (for conditional eviction)
    connGeneration*: uint32 ## Monotonic generation counter to distinguish replaced peers
    # Global bandwidth limiter (shared across all peers)
    bandwidthLimiter*: BandwidthLimiter
    # Per-torrent wire byte counters (points to TorrentClient fields)
    torrentWireDownloaded*: ptr int64
    torrentWireUploaded*: ptr int64
    uploadAccount*: PieceManager  ## Count payload only after a successful write
    uploadBudget*: UploadBudget
    uploadRetrySize*: int  ## Legacy request deferred until a later unchoke round
    # One entry per PIECE in commands, including the writer's throttled head.
    # Control commands consume no slots and never block the client's mutex.
    uploadLock: SpinLock
    uploads: Deque[UploadSlot]
    queuedHashBytes: int
    writingPayload: Atomic[bool]  ## The writer has taken a PIECE or HASHES frame out of the queue.
    charge: array[Direction, BandwidthReservation]
    chargingPiece: bool  ## CANCEL only withdraws the matching PIECE, never a control frame

proc requestClock*(peer: PeerConn, now: float): float {.inline.} =
  ## Measure peer silence excluding our budget and inbox capacity waits.
  ## The clock advances during actual socket reads, including partial frames.
  (if peer.readWaitAt > 0: peer.readWaitAt else: now) - peer.readWaited

when defined(macosx) or defined(linux):
  {.emit: """
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
static double cpsBtSocketRttMs(int fd) {
#if defined(__APPLE__) && defined(TCP_CONNECTION_INFO)
  struct tcp_connection_info info = {0};
  socklen_t len = sizeof(info);
  if (!getsockopt(fd, IPPROTO_TCP, TCP_CONNECTION_INFO, &info, &len))
    return (double)info.tcpi_srtt;
#elif defined(__linux__) && defined(TCP_INFO) && defined(__USE_MISC)
  struct tcp_info info = {0};
  socklen_t len = sizeof(info);
  if (!getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &len))
    return (double)info.tcpi_rtt / 1000.0;
#endif
  return 0.0;
}
""".}
  proc socketRttMs(fd: cint): cdouble {.importc: "cpsBtSocketRttMs", nodecl.}

proc roundTripMs*(peer: PeerConn): float =
  ## Inspect on the socket executor only, outside the transfer hot path.
  ## For a proxied stream this measures only the local leg to the proxy.
  ## Zero represents a missing sample or an unsupported operating system.
  var stream = peer.stream
  for i in 0 ..< 6:
    if stream == nil or stream.closed: break
    if stream of PrefixedStream: stream = PrefixedStream(stream).inner
    elif stream of MseStream: stream = MseStream(stream).inner
    elif stream of UtpStream: return UtpStream(stream).roundTripMs()
    else:
      when defined(macosx) or defined(linux):
        if stream of TcpStream: return socketRttMs(cint(TcpStream(stream).fd))
      break

proc requestAge*(peer: PeerConn, index: int, now: float): float =
  ## Seconds on the peer clock, excluding local rate and inbox waits.
  if peer.marks.len == peer.activeRequests.len and index >= 0 and index < peer.marks.len and
      peer.marks[index].sent > 0:
    result = max(0.0, peer.requestClock(now) - peer.marks[index].sent)

proc queuedUploadBlocks*(peer: PeerConn): seq[tuple[piece, offset, length: int]] =
  ## Bounded copy. Do no formatting or JSON construction under the writer lock.
  withSpinLock(peer.uploadLock):
    for slot in peer.uploads:
      if not slot.cancelled:
        result.add((slot.index.int, slot.offset.int, slot.length.int))

proc localReadPaused*(peer: PeerConn): bool {.inline.} =
  ## Budget and inbox waits are local pressure, not evidence of remote delay.
  peer.readWaitAt > 0 or peer.inboxBlocks > 0

proc skippedRequest*(peer: PeerConn, now, timeout: float): int =
  ## Oldest overdue block demonstrably passed by later requests, or -1.
  ## Silence is handled separately. A slow FIFO can spend many timeouts
  ## draining the requests that were already ahead of a block.
  result = -1
  if peer.localReadPaused or peer.marks.len != peer.activeRequests.len: return
  var oldest = 0.0
  for i, mark in peer.marks:
    if mark.sent <= 0 or peer.responses - mark.completed <= mark.ahead: continue
    # Never count time since the last matched frame against this request.
    # In particular the handler may just have drained a long disk backlog.
    let age = min(peer.requestAge(i, now), peer.lastMatchedAt - mark.sent)
    if age < timeout or age <= oldest: continue
    # Account for the original queue, but bound the allowance if the
    # measured rate has fallen since this request was issued.
    let queueTime = if peer.blocksPerSecond > 0:
        min(timeout, mark.ahead.float / peer.blocksPerSecond)
      else: 0.0
    if age >= timeout + queueTime:
      result = i
      oldest = age

proc reliability(peer: PeerConn): float {.inline.} =
  if peer.responses + peer.rejections + peer.timeouts == 0: 1.0 else: peer.recentSuccess

proc deliveryEstimate*(peer: PeerConn): float {.inline.} =
  ## Seconds to receive another queued block, including the estimated time
  ## to drain work ahead of it. Unknown sources get a bounded trial estimate.
  let latency = if peer.flightDelay > 0: peer.flightDelay
                elif peer.responseDelay > 0: peer.responseDelay
                else: 0.15
  let rate = if peer.blocksPerSecond > 0: peer.blocksPerSecond else: 32.0
  (latency + peer.variation + (peer.pendingRequests + 1).float / rate) /
    max(0.2, peer.reliability)

proc deliveryStats*(peer: PeerConn, target: int): PeerSchedulingStats =
  ## Snapshot the delivery model on the scheduler executor. Use the client's
  ## peerScheduling helper to include disk pressure and remote queue limits.
  result = PeerSchedulingStats(pending: peer.pendingRequests, target: target,
    completed: peer.responses, rejected: peer.rejections, timedOut: peer.timeouts,
    bytesPerSecond: int64(peer.usefulRate + 0.5), reliability: peer.reliability)
  let delay = if peer.requestDelay > 0: peer.requestDelay else: peer.responseDelay
  if delay > 0: result.responseMs = max(1, int(delay * 1000 + 0.5))
  if peer.responses + peer.rejections + peer.timeouts == 0 and peer.usefulRate == 0:
    result.score = 50
  else:
    # Saturating terms keep throughput useful at both modem and LAN speeds.
    let throughput = peer.usefulRate / (peer.usefulRate + 512 * 1024.0)
    let latency = if peer.flightDelay > 0: peer.flightDelay else: peer.responseDelay
    let responsiveness = 1.0 / (1.0 + 4.0 * latency)
    result.score = int(0.5 + result.reliability * (15.0 + 55.0 * throughput +
                                                  30.0 * responsiveness))

proc trackRequest*(peer: PeerConn, pi, offset: int, sent: float) =
  ## Record only a successfully enqueued request and its queue position.
  if peer.marks.len != peer.activeRequests.len:
    peer.marks.setLen(peer.activeRequests.len)
  peer.marks.add(RequestMark(sent: sent, ahead: peer.activeRequests.len, completed: peer.responses))
  peer.activeRequests.add((pi, offset))
  peer.pendingRequests = peer.activeRequests.len

proc dropRequestAt*(peer: PeerConn, i: int, received = 0.0) =
  ## Retire one request. Only a matching, correctly sized response supplies
  ## a nonzero request clock. Cancellation never lowers delivery reliability.
  let indexed = peer.marks.len == peer.activeRequests.len
  if received > 0:
    peer.lastMatchedAt = received
    peer.recentSuccess = 0.875 * peer.reliability + 0.125
    inc peer.responses
    if indexed and peer.marks[i].sent > 0:
      let mark = peer.marks[i]
      let elapsed = clamp(received - mark.sent, 0.001, 30.0)
      if peer.requestDelay == 0: peer.requestDelay = elapsed
      else: peer.requestDelay += (elapsed - peer.requestDelay) * 0.125
      # Queueing is part of response time, but feeding the whole queue
      # back as RTT would make the bandwidth-delay target grow without bound.
      if mark.ahead == 0 or peer.blocksPerSecond > 0:
        let queued = if mark.ahead > 0: mark.ahead.float / peer.blocksPerSecond else: 0.0
        let sample = clamp(elapsed - queued, 0.001, 2.0)
        if peer.flightDelay == 0:
          peer.flightDelay = sample
        else:
          let delta = sample - peer.flightDelay
          peer.flightDelay += delta * 0.125
          peer.variation += (abs(delta) - peer.variation) * 0.125
  if indexed: peer.marks.del(i)
  else: peer.marks.setLen(0)
  peer.activeRequests.del(i)
  peer.pendingRequests = peer.activeRequests.len

proc forgetRequests*(peer: PeerConn) =
  ## Invalidate the queue atomically for a disk recheck.
  peer.marks.setLen(0)
  peer.activeRequests.setLen(0)
  peer.pendingRequests = 0

proc recordRequestFailure*(peer: PeerConn, timeout = false, expired = 0) =
  ## Count each failed request, but apply only one reliability penalty to
  ## a batch that expired together or to a burst of simultaneous rejects.
  if peer.requestRetryAt == 0:
    peer.recentSuccess = peer.reliability * (if timeout: 0.5 else: 0.75)
  elif peer.responses + peer.rejections + peer.timeouts == 0:
    peer.recentSuccess = 1.0
  if timeout: peer.timeouts += (if expired > 0: expired else: peer.pendingRequests)
  else: inc peer.rejections

proc startDeliveryWindow*(peer: PeerConn, now: float) =
  ## Measure an idle-to-busy turn separately from a continuous delivery train.
  # A single-slot pipeline can drain and refill inside the same event. Keep
  # that train alive so a recovered peer can grow out of the one-slot state.
  if peer.deliveryStart > 0 and peer.lastDelivery > 0 and
     now >= peer.lastDelivery and now - peer.lastDelivery < 0.05: return
  peer.deliveryStart = now
  peer.firstDelivery = 0
  peer.lastDelivery = 0
  peer.delivered = 0
  peer.deliveredBytes = 0
  peer.firstBytes = 0

proc recordDelivery*(peer: PeerConn, now: float, payloadBytes = BlockSize) =
  ## Estimate useful throughput, including short tails. Size the queue from
  ## measured flight time and jitter once matched request samples exist.
  if peer.deliveryStart <= 0 or now < peer.deliveryStart:
    peer.startDeliveryWindow(now)
  peer.lastDelivery = now
  if peer.firstDelivery == 0:
    let response = min(1.0, now - peer.deliveryStart)
    if peer.responseDelay == 0: peer.responseDelay = response
    else: peer.responseDelay += (response - peer.responseDelay) * 0.25
    peer.firstDelivery = now
    peer.firstBytes = payloadBytes
  inc peer.delivered
  peer.deliveredBytes += payloadBytes
  # With other requests in flight, one response measures propagation and
  # queueing, not delivery rate. A long first RTT must not collapse a
  # fresh window to four slots before the rest of its burst arrives.
  if peer.delivered == 1 and peer.pendingRequests > 0 and now - peer.deliveryStart >= 0.25:
    peer.deliveryStart = now
    return
  let span = now - peer.deliveryStart
  if span < 0.25:
    # Grow a cold pipeline from actual deliveries. A fast LAN peer need
    # not wait a quarter second to get past the small initial window.
    # Slow peers reach the measured-rate branch before they can grow.
    # Double on whole windows. Raising the target for each arrival
    # fragments refills across many pieces and starves agreement groups.
    if peer.blocksPerSecond == 0 and peer.delivered >= 16 and
        peer.delivered <= MaxPendingRequests div 2 and
        (peer.delivered and (peer.delivered - 1)) == 0:
      peer.requestDepth = max(peer.requestDepth, 2 * peer.delivered)
    return
  # With a burst after initial latency, measure the train itself. Avoid
  # extrapolating the throughput of a single coalesced read.
  let train = now - peer.firstDelivery
  let rate = if train >= 0.05: (peer.delivered - 1).float / train
             else: peer.delivered.float / span
  if peer.blocksPerSecond == 0: peer.blocksPerSecond = rate
  else: peer.blocksPerSecond += (rate - peer.blocksPerSecond) * 0.5
  let payloadRate = if train >= 0.05: (peer.deliveredBytes - peer.firstBytes).float / train
                    else: peer.deliveredBytes.float / span
  if peer.usefulRate == 0: peer.usefulRate = payloadRate
  else: peer.usefulRate += (payloadRate - peer.usefulRate) * 0.5
  let horizon = if peer.flightDelay > 0:
      clamp(0.18 + 1.6 * peer.flightDelay + 2.0 * peer.variation, 0.24, 2.5) *
        (0.5 + 0.5 * peer.reliability)
    else:
      0.5 + 2.0 * peer.responseDelay
  let slots = peer.blocksPerSecond * horizon
  peer.requestDepth = clamp(int(slots + 0.5), 4, MaxPendingRequests)
  peer.deliveryStart = now
  peer.firstDelivery = now
  peer.delivered = 1  # This arrival anchors the next train's first interval.
  peer.deliveredBytes = payloadBytes
  peer.firstBytes = payloadBytes

proc reduceRequestDepth*(peer: PeerConn, previous: int) =
  ## Congestion feedback applies once per cooldown. Tiny remote caps still
  ## take precedence over the learned depth on every refill.
  peer.requestDepth = max(1, previous div 2)
  peer.blocksPerSecond *= 0.5
  peer.deliveryStart = 0

proc newPeerConn*(ip: string, port: uint16, infoHash: array[20, byte],
                  peerId: array[20, byte],
                  events: AsyncChannel[PeerEvent],
                  localExtensions: ExtensionRegistry = newExtensionRegistry()): PeerConn =
  ## Create a new peer conn.
  let endpoint = canonicalPeerAddress(ip, port)
  result = PeerConn(
    ip: endpoint.host,
    port: port,
    cachedAddr: endpoint.key,
    state: psConnecting,
    events: events,
    commands: newAsyncChannel[PeerMessage](),  # Unbounded — must never block handlePeerEvent
    peerId: peerId,
    infoHash: infoHash,
    handshakeHash: infoHash,
    amChoking: true,
    amInterested: false,
    peerChoking: true,
    peerInterested: false,
    lastActivity: epochTime(),
    lastPieceTime: epochTime(),
    extensions: localExtensions,
    utpConnectTimeoutMs: UtpFallbackTimeoutMs,
    encryptionMode: emPreferPlaintext,  # Default to plaintext; MSE tried on retry
    connectedAt: epochTime()
  )
  initSpinLock(result.uploadLock)

proc requestedSwarm*(peer: PeerConn): array[20, byte] {.inline.} =
  ## A v1 introduction can negotiate v2, unlike a separate dial to v2.
  if peer.usingV2: peer.handshakeHash else: peer.infoHash

proc transportStartedAt*(peer: PeerConn): float {.inline.} =
  ## Return the current transport start while retaining the original session age.
  if peer.reconnectedAt > 0: peer.reconnectedAt else: peer.connectedAt

proc canQueueUpload*(peer: PeerConn, length: int): bool =
  ## Check payload capacity before performing an upload read from disk.
  if length <= 0 or length > MaxBlockSize or peer.commands.isClosed: return false
  withSpinLock(peer.uploadLock):
    result = peer.state == psActive and peer.uploads.len < MaxQueuedUploads and
      (peer.uploadBudget == nil or peer.uploadBudget.queued.load(moRelaxed) <= MaxQueuedUploadBytes - length)

proc hasPendingUpload*(peer: PeerConn): bool =
  ## A choked connection can still have outstanding allowed-fast or hash
  ## replies while the writer waits for the transfer's upload budget.
  withSpinLock(peer.uploadLock):
    result = peer.uploads.len != 0 or peer.queuedHashBytes > 0 or
      peer.charge[Upload] != nil or peer.writingPayload.load(moRelaxed)

proc reserveBytes(peer: PeerConn, length: int): bool =
  # Both piece and BEP 52 responses count against the torrent-wide bound.
  # Called with the per-peer upload lock held.
  if peer.uploadBudget != nil:
    let prior = peer.uploadBudget.queued.fetchAdd(length, moRelaxed)
    if prior > MaxQueuedUploadBytes - length:
      discard peer.uploadBudget.queued.fetchSub(length, moRelaxed)
      return false
  true

proc reserveUpload(peer: PeerConn, index, offset, length: uint32): bool =
  # The client serializes producers, but any peer's writer can free space.
  withSpinLock(peer.uploadLock):
    if peer.state != psActive or peer.uploads.len >= MaxQueuedUploads: return false
    if not peer.reserveBytes(length.int): return false
    peer.uploads.addLast(UploadSlot(index: index, offset: offset, length: length))
    result = true

proc canQueueHashes*(peer: PeerConn, length: int): bool =
  ## Check response capacity before reading any leaf hashes from storage.
  if length <= 0 or length > (MaxHashRange + 32) * 32 or peer.commands.isClosed:
    return false
  withSpinLock(peer.uploadLock):
    result = peer.state == psActive and peer.queuedHashBytes <= MaxQueuedHashBytes - length and
      (peer.uploadBudget == nil or peer.uploadBudget.queued.load(moRelaxed) <= MaxQueuedUploadBytes - length)

proc releaseHashBytes(peer: PeerConn, length: int) =
  withSpinLock(peer.uploadLock):
    # A simultaneous disconnect may have refunded the entire queue.
    let refund = min(peer.queuedHashBytes, length)
    peer.queuedHashBytes -= refund
    if peer.uploadBudget != nil:
      discard peer.uploadBudget.queued.fetchSub(refund, moRelaxed)

proc tryQueueHashes*(peer: PeerConn, request: HashRequest, data: sink string): bool =
  ## Reserve space until the writer has obtained bandwidth or disconnected.
  let length = data.len
  if length <= 0 or length > (MaxHashRange + 32) * 32: return false
  withSpinLock(peer.uploadLock):
    if peer.state != psActive or peer.queuedHashBytes > MaxQueuedHashBytes - length or
        not peer.reserveBytes(length): return false
    peer.queuedHashBytes += length
  result = peer.commands.trySend(PeerMessage(id: msgHashes, hashRequest: request,
                                             hashes: move(data)))
  if not result: peer.releaseHashBytes(length)

proc cancelUpload*(peer: PeerConn, index, offset, length: uint32) =
  ## Cancel one matching request. Its writer owns the sole BEP 6 response.
  var refund: BandwidthReservation
  withSpinLock(peer.uploadLock):
    for i in 0 ..< peer.uploads.len:
      let slot = peer.uploads[i]
      if not slot.cancelled and slot.index == index and slot.offset == offset and slot.length == length:
        peer.uploads[i].cancelled = true
        if i == 0 and peer.chargingPiece: refund = move(peer.charge[Upload])
        break
  refund.refund()

proc invalidateUploads*(peer: PeerConn) =
  ## Suppress outstanding reads of the previous disk snapshot before a recheck.
  var refund: BandwidthReservation
  withSpinLock(peer.uploadLock):
    for slot in peer.uploads.mitems: slot.cancelled = true
    if peer.chargingPiece: refund = move(peer.charge[Upload])
  refund.refund()

proc beginCharge(peer: PeerConn, size: int, dir: Direction,
                 piece = false): BandwidthReservation =
  # Reserve outside the peer lock. If close or CANCEL won the race before
  # publication, release the reservation without waiting for its turn.
  let ticket = peer.bandwidthLimiter.reserveBandwidth(size, dir)
  if ticket == nil: return nil
  withSpinLock(peer.uploadLock):
    if peer.state != psDisconnected and
       (not piece or (peer.uploads.len > 0 and not peer.uploads.peekFirst().cancelled)):
      peer.charge[dir] = ticket
      if dir == Upload: peer.chargingPiece = piece
      return ticket
  ticket.refund()

proc finishCharge(peer: PeerConn, dir: Direction) =
  withSpinLock(peer.uploadLock):
    peer.charge[dir] = nil

proc takeUpload(peer: PeerConn): bool =
  # The final cancellation check immediately precedes writing the frame.
  var refund: BandwidthReservation
  withSpinLock(peer.uploadLock):
    peer.chargingPiece = false
    if peer.uploads.len == 0: return false
    let slot = peer.uploads.popFirst()
    if peer.uploadBudget != nil:
      discard peer.uploadBudget.queued.fetchSub(slot.length.int, moRelaxed)
    result = not slot.cancelled
    if slot.cancelled: refund = move(peer.charge[Upload])
    else: peer.charge[Upload] = nil
  refund.refund()

proc discardUploads(peer: PeerConn) =
  var bytes = 0
  var charges: array[Direction, BandwidthReservation]
  withSpinLock(peer.uploadLock):
    peer.state = psDisconnected
    charges = move(peer.charge)
    peer.chargingPiece = false
    bytes += peer.queuedHashBytes
    peer.queuedHashBytes = 0
    while peer.uploads.len > 0: bytes += peer.uploads.popFirst().length.int
  for ticket in charges: ticket.refund()
  if bytes > 0:
    if peer.uploadBudget != nil:
      discard peer.uploadBudget.queued.fetchSub(bytes, moRelaxed)
    # A closed channel retains its buffered messages until they are drained.
    peer.commands.close()
    while peer.commands.tryRecv().isSome: discard

proc closeCarrier(peer: PeerConn, aborting: bool) =
  # A failed negotiation owns only its current transport. Detach it before
  # close can wake a pending read or hand off to a replacement stream.
  let stream = move(peer.stream)
  if stream == nil: return
  if aborting and peer.transport == ptUtp:
    # A retired transfer on a shared manager must not keep retransmitting
    # its uploads. The carrier may be wrapped by MSE or a shared listener.
    var carrier = stream
    while carrier != nil:
      if carrier of PrefixedStream: carrier = PrefixedStream(carrier).inner
      elif carrier of MseStream: carrier = MseStream(carrier).inner
      else: break
    if carrier of UtpStream: UtpStream(carrier).abort()
  try: stream.close()
  except Exception: discard

proc closeStream*(peer: PeerConn) =
  ## Close the peer's underlying stream safely. Non-CPS.
  # A dial has no stream yet. Cancel the underlying operation, leaving the
  # shared manager, listener and event channel available for other peers.
  var udp: CpsFuture[UtpStream]
  var tcp: CpsFuture[TcpStream]
  withSpinLock(peer.uploadLock):
    udp = move(peer.pendingUtp)
    tcp = move(peer.pendingTcp)
  let aborting = peer.state != psActive or peer.closedByPolicy or peer.slotRotated or
    (peer.commands != nil and peer.commands.isClosed)
  peer.discardUploads()
  if udp != nil: udp.cancel()
  if tcp != nil: tcp.cancel()
  peer.closeCarrier(aborting)
  peer.uploadAccount = nil

proc finishPeerReport(sent: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # A terminal notification can already be waiting for inbox space when
  # shutdown closes the channel. The peer must still finish its cleanup.
  try:
    await sent
  except ChannelClosed:
    discard

proc waitForLocalRead(peer: PeerConn, ready: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # Only the single reader can wait for budget or inbox capacity. Always
  # resume the peer clock before returning to an actual socket read.
  peer.readWaitAt = epochTime()
  try:
    await ready
  finally:
    peer.readWaited += max(0.0, epochTime() - peer.readWaitAt)
    peer.readWaitAt = 0

proc localReadWait(peer: PeerConn, ready: CpsVoidFuture): CpsVoidFuture {.inline.} =
  if ready.finished: ready else: peer.waitForLocalRead(ready)

proc emitEvent(peer: PeerConn, evt: sink PeerEvent): CpsVoidFuture =
  if evt.kind == pekConnected and peer.remotePeerId != peer.peerId:
    peer.handshakeComplete = true
    peer.connectionStep = stepSession
  evt.peerAddr = peer.cachedAddr
  evt.peerId = peer.peerId
  evt.connGeneration = peer.connGeneration
  let terminal = evt.kind in {pekError, pekDisconnected}
  let sent = peer.events.send(move(evt))
  # Ordinary readers must see closure and exit before reading another frame.
  if terminal: finishPeerReport(sent) else: peer.localReadWait(sent)

proc trackWireUpload(peer: PeerConn, bytes: int) {.inline.} =
  if peer.torrentWireUploaded != nil:
    peer.torrentWireUploaded[] += bytes

proc trackWireDownload(peer: PeerConn, bytes: int) {.inline.} =
  if peer.torrentWireDownloaded != nil:
    peer.torrentWireDownloaded[] += bytes

proc checkWritable(peer: PeerConn) {.inline.} =
  if peer.state == psDisconnected or peer.stream == nil or peer.stream.closed:
    raise newException(AsyncIoError, "peer stream closed")

proc sendMessage(peer: PeerConn, msg: PeerMessage): CpsVoidFuture {.cps.} =
  var data: string
  var sendingBlock = false
  if msg.id == msgPiece:
    let ticket = peer.beginCharge(wireSize(msg), Upload, piece = true)
    if ticket != nil: await ticket.waitForBudget()
    sendingBlock = peer.takeUpload()
    if sendingBlock:
      data = encodeMessage(msg)
    else:
      if not peer.peerSupportsFastExt or peer.state != psActive: return
      data = encodeMessage(rejectRequestMsg(msg.blockIndex, msg.blockBegin, msg.blockData.len.uint32))
  else:
    data = encodeMessage(msg)
  if not sendingBlock:
    let control = peer.beginCharge(data.len, Upload)
    if control != nil:
      await control.waitForBudget()
      peer.finishCharge(Upload)
    if msg.id == msgHashes: peer.releaseHashBytes(msg.hashes.len)
  peer.checkWritable()
  let payload = sendingBlock or msg.id == msgHashes
  if payload: peer.writingPayload.store(true, moRelaxed)
  try:
    await peer.stream.write(data)
  finally:
    if payload: peer.writingPayload.store(false, moRelaxed)
  peer.trackWireUpload(data.len)
  # Count only complete stream writes. An extension ID can be reassigned
  # while queued, so use the local marker instead of consulting the new ID.
  if msg.id == msgExtended and msg.texUrlCount > 0 and peer.texTraffic != nil:
    peer.texTraffic.didSend(peer, msg.texUrlCount.int, epochTime())
  if sendingBlock:
    peer.bytesUploaded += msg.blockData.len
    if peer.uploadAccount != nil:
      peer.uploadAccount.uploaded += msg.blockData.len

proc readFramePrefix(peer: PeerConn): CpsFuture[string] {.inline.} =
  when declared(readExactOrEof): peer.reader.readExactOrEof(4)
  else: peer.reader.readExact(4)

proc readMessage(peer: PeerConn): CpsFuture[tuple[isKeepAlive, atEnd: bool, msg: PeerMessage]] {.cps.} =
  ## Do not reserve a block while an idle peer has not even sent a header.
  let lenData = await peer.readFramePrefix()
  if lenData.len == 0: return (false, true, default(PeerMessage))
  let msgLen = readUint32BE(lenData, 0)
  let limited = peer.bandwidthLimiter.isLimited(Download)
  if limited:
    let header = peer.beginCharge(4, Download)
    if header != nil:
      await peer.localReadWait(header.waitForBudget())
      peer.finishCharge(Download)
    if peer.state == psDisconnected:
      raise newException(AsyncIoError, "peer closed during throttled read")

  if msgLen == 0:
    peer.trackWireDownload(4)
    return (true, false, keepAliveMsg())

  if msgLen > MaxMessageSize.uint32:
    raise newException(AsyncIoError, "message too large: " & $msgLen)

  var payload = ""
  if not limited:
    payload = await peer.reader.readExact(msgLen.int)
  else:
    # Split large bitfields and extension frames so a single long message
    # cannot monopolize the shared limiter. Normal blocks need one slice.
    if msgLen.int > ReadQuantum: payload = newStringOfCap(msgLen.int)
    while payload.len < msgLen.int:
      let amount = min(ReadQuantum, msgLen.int - payload.len)
      let ticket = peer.beginCharge(amount, Download)
      if ticket != nil: await peer.localReadWait(ticket.waitForBudget())
      if peer.state == psDisconnected:
        raise newException(AsyncIoError, "peer closed during throttled read")
      var chunk = await peer.reader.readExact(amount)
      if ticket != nil: peer.finishCharge(Download)
      if amount == msgLen.int: payload = move(chunk)
      else: payload.add(chunk)
  peer.trackWireDownload(4 + msgLen.int)
  return (false, false, decodeMessage(payload))

proc checkDialOpen(peer: PeerConn) {.inline.} =
  # A simultaneous-open replacement retires just this dial. The shared
  # events channel stays open for the inbound winner and other peers.
  if peer.state == psDisconnected or peer.events.isClosed or peer.commands.isClosed:
    raise newException(ChannelClosed, "peer dial canceled")

proc sendExtHandshake(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send BEP 10 extension handshake if peer supports it.
  if peer.peerSupportsExtensions:
    let extPayload: string = encodeExtHandshake(
      peer.extensions, peer.localMetadataSize, peer.localUtpPort, MaxQueuedUploads, ClientName)
    await peer.sendMessage(extendedMsg(ExtHandshakeId, extPayload))

proc performHandshake(peer: PeerConn, retryTransport: bool = false,
                      timeoutMs: int = 15000): CpsFuture[string] {.cps.} =
  ## Perform BitTorrent handshake. Returns "" on success, error message on failure.
  peer.connectionStep = stepHandshake
  try:
    let canUpgrade = peer.infoHashV2 != default(Hash256) and
                     peer.infoHash != peer.infoHashV2.truncated
    let hsData = encodeHandshake(peer.infoHash, peer.peerId, upgradeV2 = canUpgrade,
                                 supportDht = peer.localDhtPort > 0)
    await peer.bandwidthLimiter.consume(hsData.len, Upload)
    peer.checkDialOpen()
    if peer.stream == nil or peer.stream.closed:
      raise newException(AsyncIoError, "peer closed during handshake")
    await peer.stream.write(hsData)
    peer.trackWireUpload(hsData.len)

    let respData = await withTimeout(peer.reader.readExact(HandshakeLength), timeoutMs)
    await peer.bandwidthLimiter.consume(HandshakeLength, Download)
    peer.checkDialOpen()
    peer.trackWireDownload(HandshakeLength)
    let hs = decodeHandshake(respData)

    peer.usingV2 = peer.infoHashV2 != default(Hash256) and
                   hs.infoHash == peer.infoHashV2.truncated
    if hs.infoHash != peer.infoHash and not peer.usingV2:
      return "info hash mismatch"

    # A hybrid responder can upgrade a v1 dial to its v2 route.
    peer.handshakeHash = peer.infoHash
    peer.infoHash = hs.infoHash
    peer.remotePeerId = hs.peerId
    peer.peerSupportsExtensions = hs.supportsExtensions
    peer.peerSupportsDht = hs.supportsDht
    peer.peerSupportsFastExt = (hs.reserved[7] and 0x04) != 0
    peer.state = psActive

    await peer.emitEvent(PeerEvent(
      kind: pekHandshake,
      hsInfoHash: hs.infoHash,
      hsPeerId: hs.peerId,
      supportsExtensions: hs.supportsExtensions,
      supportsFastExt: peer.peerSupportsFastExt
    ))

    peer.checkDialOpen()
    peer.connectionStep = stepExtensions
    await peer.sendExtHandshake()
    return ""
  except PeerHandshakeError as err:
    # Keep the fixed diagnostic intact. The event carries the endpoint
    # separately and follows the ordinary per-peer disconnect path.
    raise err
  except AsyncIoError as transportError:
    # Retry only a transport failure before receiving a valid greeting.
    # A malformed response, wrong swarm or failed BEP 10 write is final.
    if retryTransport and peer.state == psHandshaking: raise transportError
    return transportError.msg
  except CatchableError as e:
    return e.msg

proc readLoop(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Read messages from peer until disconnected.
  while peer.state == psActive:
    var readResult = await peer.readMessage()
    if readResult.atEnd: break
    peer.lastActivity = peer.requestClock(epochTime())

    if readResult.isKeepAlive: continue

    var msg: PeerMessage = move(readResult.msg)
    case msg.id
    of msgChoke:
      await peer.emitEvent(PeerEvent(kind: pekChoke))
    of msgUnchoke:
      await peer.emitEvent(PeerEvent(kind: pekUnchoke))
    of msgInterested:
      await peer.emitEvent(PeerEvent(kind: pekInterested))
    of msgNotInterested:
      await peer.emitEvent(PeerEvent(kind: pekNotInterested))
    of msgHave:
      await peer.emitEvent(PeerEvent(kind: pekHave, haveIndex: msg.pieceIndex))
    of msgBitfield:
      await peer.emitEvent(PeerEvent(kind: pekBitfield, bitfield: move(msg.bitfield)))
    of msgPiece:
      if msg.blockData.len > MaxBlockSize:
        raise newException(AsyncIoError, "piece block too large: " & $msg.blockData.len &
                           " > " & $MaxBlockSize)
      peer.bytesDownloaded += msg.blockData.len
      peer.lastPieceTime = epochTime()
      if peer.trackInboxBlocks: inc peer.inboxBlocks
      await peer.emitEvent(PeerEvent(kind: pekBlock,
                                     blockIndex: msg.blockIndex,
                                     blockBegin: msg.blockBegin,
                                     blockRequestClock: peer.lastActivity,
                                     blockData: move(msg.blockData)))
    of msgRequest:
      await peer.emitEvent(PeerEvent(kind: pekRequest,
                                     reqIndex: msg.reqIndex,
                                     reqBegin: msg.reqBegin,
                                     reqLength: msg.reqLength))
    of msgCancel:
      await peer.emitEvent(PeerEvent(kind: pekCancel,
                                     reqIndex: msg.reqIndex,
                                     reqBegin: msg.reqBegin,
                                     reqLength: msg.reqLength))
    of msgPort:
      await peer.emitEvent(PeerEvent(kind: pekPort, dhtPort: msg.dhtPort))
    of msgExtended:
      if msg.extId == ExtHandshakeId:
        peer.extensions.decodeExtHandshake(msg.extPayload)
        peer.remoteListenPort = peer.extensions.remoteListenPort
        await peer.emitEvent(PeerEvent(kind: pekExtHandshake,
                                       extRegistry: peer.extensions))
      else:
        let extName: string = peer.extensions.lookupLocalName(msg.extId)
        if extName.len > 0:
          var hpReceivedAt = 0.0
          if extName == UtHolepunchName:
            # A later handshake can reach the reader before this event
            # is consumed. It cannot retroactively authorize a CONNECT.
            if not peer.peerSupportsExtensions or not peer.extensions.supportsExtension(extName):
              continue
            hpReceivedAt = epochTime()
          # A subsequent partial handshake may be decoded before the
          # client has handled this message. Preserve wire ordering.
          if extName == ExtUploadOnly and msg.extPayload.len == 1:
            peer.extensions.uploadOnly = msg.extPayload[0] != '\0'
          if extName == ExtShareMode and msg.extPayload.len == 1:
            peer.extensions.shareMode = msg.extPayload[0] != '\0'
          await peer.emitEvent(PeerEvent(kind: pekExtMessage,
                                         extName: extName,
                                         hpReceivedAt: hpReceivedAt,
                                         extPayload: move(msg.extPayload)))
    of msgSuggestPiece:
      await peer.emitEvent(PeerEvent(kind: pekSuggestPiece,
                                     haveIndex: msg.fastPieceIndex))
    of msgHaveAll:
      await peer.emitEvent(PeerEvent(kind: pekHaveAll))
    of msgHaveNone:
      await peer.emitEvent(PeerEvent(kind: pekHaveNone))
    of msgRejectRequest:
      await peer.emitEvent(PeerEvent(kind: pekRejectRequest,
                                     reqIndex: msg.reqIndex,
                                     reqBegin: msg.reqBegin,
                                     reqLength: msg.reqLength))
    of msgAllowedFast:
      await peer.emitEvent(PeerEvent(kind: pekAllowedFast,
                                     haveIndex: msg.fastPieceIndex))
    of msgHashRequest:
      await peer.emitEvent(PeerEvent(kind: pekHashRequest, hashRequest: msg.hashRequest))
    of msgHashes:
      await peer.emitEvent(PeerEvent(kind: pekHashes, hashRequest: msg.hashRequest,
                                     hashes: move(msg.hashes)))
    of msgHashReject:
      await peer.emitEvent(PeerEvent(kind: pekHashReject, hashRequest: msg.hashRequest))

const MaxControlFrames = 32

proc smallControl(msg: PeerMessage): bool {.inline.} =
  # Fixed-size frames only, at most 17 bytes each. Payload reservations,
  # extension receipts and variable-sized frames keep their own write.
  msg.id in {msgChoke, msgUnchoke, msgInterested, msgNotInterested,
    msgHave, msgHaveAll, msgHaveNone, msgRequest, msgCancel, msgRejectRequest,
    msgSuggestPiece, msgAllowedFast, msgPort}

proc collectControls(peer: PeerConn, first: PeerMessage,
                     pending: var Option[PeerMessage]): string =
  # No timer and no extra yield. Stop at the first other frame and
  # keep it for the next iteration, including its upload reservation.
  if not first.smallControl or peer.bandwidthLimiter.isLimited(Upload): return
  for i in 1 ..< MaxControlFrames:
    var next = peer.commands.tryRecv()
    if next.isNone: break
    if not next.unsafeGet.smallControl:
      pending = move(next)
      break
    if i == 1:
      result = newStringOfCap(MaxControlFrames * 17)
      result.appendMessage(first)
    result.appendMessage(next.unsafeGet)
  if result.len == 0: result = encodeMessage(first)

proc takePending(pending: var Option[PeerMessage]): PeerMessage =
  result = move(pending.get)
  pending.reset()

proc writeLoop(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Process outgoing commands in order with exactly one stream writer.
  var pending: Option[PeerMessage]
  while peer.state == psActive:
    var msg: PeerMessage
    if pending.isSome:
      msg = takePending(pending)
    else:
      msg = await peer.commands.recv()
    if peer.state != psActive:
      break
    let controls: string = peer.collectControls(msg, pending)
    if controls.len > 0:
      # Fixed-size controls need no separate sendMessage coroutine. The
      # user may have enabled a limit while we were collecting frames.
      let ticket = peer.beginCharge(controls.len, Upload)
      if ticket != nil:
        await ticket.waitForBudget()
        peer.finishCharge(Upload)
      peer.checkWritable()
      await peer.stream.write(controls)
      peer.trackWireUpload(controls.len)
    else:
      await peer.sendMessage(msg)

proc keepAliveLoop(peer: PeerConn, intervalMs: int = KeepAliveIntervalMs): CpsVoidFuture {.cps.} =
  ## Keep one stream writer even if a large frame is partially written.
  while peer.state == psActive:
    await cpsSleep(intervalMs)
    if peer.state != psActive:
      break
    let idle = peer.requestClock(epochTime()) - peer.lastActivity
    if idle > PeerTimeoutMs.float / 1000.0:
      peer.closeReason = "Peer timed out while idle"
      peer.closeStream()
      break
    if peer.stream == nil or peer.stream.closed:
      break
    if peer.commands.len == 0 and not peer.commands.trySend(keepAliveMsg()): break

proc trackDial[T](peer: PeerConn, pending: CpsFuture[T]) =
  # Register before awaiting and re-check retirement after publication.
  # Waiting on a timeout wrapper alone would leave the original TCP dial
  # running on runtimes without cancellation forwarding.
  pending.ensureShared()
  withSpinLock(peer.uploadLock):
    when T is UtpStream: peer.pendingUtp = pending
    else: peer.pendingTcp = pending
  if peer.state == psDisconnected or peer.commands.isClosed or peer.events.isClosed:
    pending.cancel()

proc clearDial[T](peer: PeerConn, pending: CpsFuture[T]) =
  withSpinLock(peer.uploadLock):
    when T is UtpStream:
      if peer.pendingUtp == pending: peer.pendingUtp = nil
    else:
      if peer.pendingTcp == pending: peer.pendingTcp = nil

proc dialingUtp*(peer: PeerConn): bool =
  ## The uTP SYN is still outstanding or just yielded to the incoming stream.
  ## Transport alone is initially TCP until the dial returns a stream.
  withSpinLock(peer.uploadLock):
    result = peer.pendingUtp != nil or peer.yieldedUtp

proc connectTcp(peer: PeerConn): CpsVoidFuture {.cps.} =
  peer.checkDialOpen()
  peer.connectionStep = stepTcpConnect
  let dial = peer.route.routedTcpConnect(peer.ip, peer.port.int)
  peer.trackDial(dial)
  try:
    let stream = await withTimeout(dial, 5000)
    peer.stream = stream.AsyncStream
    peer.transport = ptTcp
    peer.checkDialOpen()
  finally:
    peer.clearDial(dial)

proc tryUtpConnect(peer: PeerConn): CpsFuture[bool] {.cps.} =
  ## Try uTP connection. Returns true on success, false on failure.
  ## On success, peer.stream and peer.transport are set.
  peer.checkDialOpen()
  peer.connectionStep = stepUtpConnect
  let dial = utpConnect(peer.utpManager, peer.ip, peer.port.int, peer.utpConnectTimeoutMs,
                        preferIncoming = peer.source == srcHolepunch)
  peer.trackDial(dial)
  try:
    let utpStream: UtpStream = await dial
    peer.stream = utpStream.AsyncStream
    peer.transport = ptUtp
  except CatchableError as err:
    if err of UtpIncomingWins and peer.duringRendezvous:
      # The matching inbound uTP stream is already being accepted. Starting
      # a TCP fallback here could take its slot before the listener runs.
      withSpinLock(peer.uploadLock):
        peer.yieldedUtp = true
      peer.clearDial(dial)
      raise err
    peer.clearDial(dial)
    if dial.isCancelled:
      raise newException(ChannelClosed, "peer dial canceled")
    return false
  peer.clearDial(dial)
  return true

proc tryMseHandshake(peer: PeerConn, requireRc4: bool = false): CpsFuture[bool] {.cps.} =
  ## Try MSE/PE handshake. Returns true on success, false on failure.
  ## On success, peer.stream may be wrapped with encryption.
  peer.connectionStep = stepNegotiation
  try:
    let cryptoProvide: uint32 =
      if requireRc4 or peer.encryptionMode == emForceRc4: MseCryptoRc4
      else: MseCryptoRc4 or MseCryptoPlaintext
    let mseRes: MseResult = await withTimeout(
      mseInitiate(peer.stream, peer.infoHash, cryptoProvide), 5000)
    peer.stream = mseRes.stream
    peer.mseEncrypted = mseRes.isEncrypted
    return true
  except CatchableError:
    # Tear down partial/corrupted transport before caller reconnects.
    peer.closeCarrier(aborting = true)
    peer.mseEncrypted = false
    return false

proc run*(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Main peer connection loop. Connects, handshakes, then runs read/write loops.
  ## Prefers uTP transport when a UtpManager is available, falls back to TCP.
  ## Peers known to support uTP (via PEX flags) get a longer uTP timeout
  ## and are retried via uTP before falling back to TCP.
  try:
    peer.checkDialOpen()
    # Try uTP first (BEP 29), fall back to TCP
    var connected: bool = false
    var negotiatedMse = false
    let allowUtp: bool = peer.utpManager != nil and not peer.route.isProxied
    if allowUtp:
      if peer.pexHasUtp and peer.utpConnectTimeoutMs <= UtpFallbackTimeoutMs:
        peer.utpConnectTimeoutMs = UtpPreferredTimeoutMs
      connected = await tryUtpConnect(peer)
    peer.checkDialOpen()
    if not connected:
      # BEP 55: holepunch peers are behind NAT — TCP will never reach them.
      if peer.source == srcHolepunch:
        raise newException(AsyncIoError, "uTP holepunch failed to " & peer.cachedAddr)
      await peer.connectTcp()

    peer.checkDialOpen()
    # A punched uTP stream cannot fall back to a second transport. Keep
    # required encryption intact even when opportunistic MSE is skipped.
    if peer.encryptionMode != emPreferPlaintext and (peer.source != srcHolepunch or
        peer.encryptionMode in {emRequireEncrypted, emForceRc4}):
      var mseOk: bool = await tryMseHandshake(peer)

      peer.checkDialOpen()
      # If encryption is required and uTP MSE failed, retry encrypted over TCP.
      if not mseOk and peer.transport == ptUtp and peer.source != srcHolepunch and
         peer.encryptionMode in {emRequireEncrypted, emForceRc4}:
        await peer.connectTcp()
        mseOk = await tryMseHandshake(peer)

      negotiatedMse = mseOk
      if not mseOk:
        if peer.encryptionMode in {emRequireEncrypted, emForceRc4}:
          raise newException(AsyncIoError, "MSE handshake failed and encryption is required")

        # emPreferEncrypted fallback: reconnect plaintext with fresh transport.
        connected = false
        if allowUtp and peer.transport == ptUtp:
          connected = await tryUtpConnect(peer)
        peer.checkDialOpen()
        if not connected:
          await peer.connectTcp()

    peer.checkDialOpen()
    peer.reader = newBufferedReader(peer.stream, ReadQuantum)
    peer.state = psHandshaking

    let recoverUtp = peer.transport == ptUtp and not peer.matchedConnect and
      peer.source != srcHolepunch and peer.encryptionMode in {emPreferPlaintext, emPreferEncrypted}
    var hsErr: string
    try:
      hsErr = await peer.performHandshake(recoverUtp)
    except AsyncIoError as err:
      # Some peers answer a uTP SYN and even finish MSE, then fail to
      # return a greeting. Keep the same slot, route and generation.
      if not recoverUtp or peer.source == srcHolepunch or peer.matchedConnect: raise err
      peer.checkDialOpen()
      let requireRc4 = peer.mseEncrypted
      peer.closeCarrier(aborting = true)
      peer.reader = nil
      peer.mseEncrypted = false
      peer.state = psConnecting
      await peer.connectTcp()
      peer.checkDialOpen()
      # Repeat successful MSE on the new stream. Never retry as plaintext
      # after negotiation, or let an encrypted carrier become unencrypted.
      # Charge the 5 s negotiation to the existing 15 s TCP greeting budget.
      var timeoutMs = 15000
      if negotiatedMse:
        timeoutMs = 10000
        let ready = await peer.tryMseHandshake(requireRc4)
        peer.checkDialOpen()
        if not ready or (requireRc4 and not peer.mseEncrypted):
          raise newException(AsyncIoError, "MSE negotiation failed on TCP retry")
      peer.reader = newBufferedReader(peer.stream, ReadQuantum)
      peer.state = psHandshaking
      hsErr = await peer.performHandshake(timeoutMs = timeoutMs)
    if hsErr.len > 0:
      raise newException(AsyncIoError, peer.cachedAddr & ": " & hsErr)

    peer.checkDialOpen()
    await peer.emitEvent(PeerEvent(kind: pekConnected))
    await raceCancel(readLoop(peer), writeLoop(peer), keepAliveLoop(peer))

  except CatchableError as e:
    peer.closeStream()
    await peer.emitEvent(PeerEvent(kind: pekError, errMsg: e.msg))

  peer.closeStream()
  await peer.emitEvent(PeerEvent(kind: pekDisconnected))

proc runIncoming*(peer: PeerConn, stream: AsyncStream,
                  negotiatedCrypto: uint32 = 0): CpsVoidFuture {.cps.} =
  ## A shared listener may have negotiated MSE while determining the torrent.
  ## Only unclassified streams still need protocol detection.
  try:
    # Take ownership before testing retirement so even a late handoff
    # closes the accepted stream. The shared events channel can stay open.
    peer.stream = stream
    peer.checkDialOpen()
    peer.state = psHandshaking
    peer.connectionStep = stepHandshake

    var selected = negotiatedCrypto
    var prefix = ""
    if selected == 0:
      # Use the full plaintext signature, as the shared listener does.
      # A valid encrypted handshake can also begin with a byte of 19.
      let header: string = await withTimeout(readExactRaw(stream, ProtocolString.len + 1), 15000)
      await peer.bandwidthLimiter.consume(header.len, Download)
      if header == char(ProtocolString.len) & ProtocolString:
        prefix = header
      else:
        peer.connectionStep = stepNegotiation
        let restOfDh: string = await withTimeout(readExactRaw(stream, DhKeyLen - header.len), 15000)
        await peer.bandwidthLimiter.consume(restOfDh.len, Download)
        var routes = @[peer.infoHash]
        if peer.alternateHash != default(array[20, byte]) and peer.alternateHash != peer.infoHash:
          routes.add(peer.alternateHash)
        let mseRes: MseResult = await withTimeout(
          mseRespondMulti(stream, routes, header & restOfDh), 5000)
        peer.stream = if mseRes.initialPayload.len == 0: mseRes.stream
                      else: newPrefixedStream(mseRes.stream, mseRes.initialPayload).AsyncStream
        selected = mseRes.cryptoSelected

    if selected notin [0'u32, MseCryptoPlaintext, MseCryptoRc4]:
      raise newException(AsyncIoError, peer.cachedAddr & ": invalid MSE mode")
    if selected == MseCryptoRc4:
      # The dispatcher may have restored the initiator's buffered payload.
      # A mode flag alone cannot make an unwrapped socket encrypted.
      let carrier = if peer.stream of PrefixedStream: PrefixedStream(peer.stream).inner
                    else: peer.stream
      if not (carrier of MseStream):
        raise newException(AsyncIoError, peer.cachedAddr & ": missing MSE stream")
    if selected == 0 and peer.encryptionMode in {emRequireEncrypted, emForceRc4}:
      raise newException(AsyncIoError, peer.cachedAddr & ": plaintext rejected by encryption policy")
    if peer.encryptionMode == emForceRc4 and selected != MseCryptoRc4:
      raise newException(AsyncIoError, peer.cachedAddr & ": non-RC4 MSE in force_rc4 mode")
    peer.mseEncrypted = selected == MseCryptoRc4

    peer.checkDialOpen()
    peer.connectionStep = stepHandshake
    peer.reader = newBufferedReader(peer.stream, ReadQuantum)

    let remaining = HandshakeLength - prefix.len
    let rest: string = await withTimeout(peer.reader.readExact(remaining), 15000)
    await peer.bandwidthLimiter.consume(remaining, Download)
    let respData = prefix & rest
    peer.checkDialOpen()
    peer.trackWireDownload(HandshakeLength)
    let hs = decodeHandshake(respData)

    let hasV2 = peer.infoHashV2 != default(Hash256)
    let requestedV2 = hasV2 and hs.infoHash == peer.infoHashV2.truncated
    let alternate = peer.alternateHash != default(array[20, byte]) and
                    hs.infoHash == peer.alternateHash
    if hs.infoHash != peer.infoHash and not requestedV2 and not alternate:
      raise newException(AsyncIoError, peer.cachedAddr & ": info hash mismatch")
    peer.usingV2 = requestedV2 or (hasV2 and hs.supportsUpgrade)

    peer.remotePeerId = hs.peerId
    peer.peerSupportsExtensions = hs.supportsExtensions
    peer.peerSupportsDht = hs.supportsDht
    peer.peerSupportsFastExt = (hs.reserved[7] and 0x04) != 0

    let responseHash = if peer.usingV2: peer.infoHashV2.truncated else: hs.infoHash
    peer.handshakeHash = hs.infoHash
    peer.infoHash = responseHash
    let hsData = encodeHandshake(responseHash, peer.peerId, supportDht = peer.localDhtPort > 0)
    await peer.bandwidthLimiter.consume(hsData.len, Upload)
    peer.checkDialOpen()
    if peer.stream == nil or peer.stream.closed:
      raise newException(AsyncIoError, "peer closed during handshake")
    await peer.stream.write(hsData)
    peer.trackWireUpload(hsData.len)
    peer.checkDialOpen()
    peer.connectionStep = stepExtensions
    await peer.sendExtHandshake()

    peer.checkDialOpen()
    peer.state = psActive
    await peer.emitEvent(PeerEvent(kind: pekHandshake,
                                   hsInfoHash: hs.infoHash, hsPeerId: hs.peerId,
                                   supportsExtensions: hs.supportsExtensions,
                                   supportsFastExt: peer.peerSupportsFastExt))
    peer.checkDialOpen()
    await peer.emitEvent(PeerEvent(kind: pekConnected))
    await raceCancel(readLoop(peer), writeLoop(peer), keepAliveLoop(peer))

  except CatchableError as e:
    peer.closeStream()
    await peer.emitEvent(PeerEvent(kind: pekError, errMsg: e.msg))

  peer.closeStream()
  await peer.emitEvent(PeerEvent(kind: pekDisconnected))

# Command helpers (send via command channel to be processed by write loop)
proc sendChoke*(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send choke through the active transport.
  peer.amChoking = true
  await peer.commands.send(chokeMsg())

proc sendUnchoke*(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send unchoke through the active transport.
  peer.amChoking = false
  await peer.commands.send(unchokeMsg())

proc sendInterested*(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send interested through the active transport.
  peer.amInterested = true
  await peer.commands.send(interestedMsg())

proc sendNotInterested*(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send not interested through the active transport.
  peer.amInterested = false
  await peer.commands.send(notInterestedMsg())

proc sendHave*(peer: PeerConn, index: uint32): CpsVoidFuture {.cps.} =
  ## Send have through the active transport.
  await peer.commands.send(haveMsg(index))

proc sendBitfield*(peer: PeerConn, bf: seq[byte]): CpsVoidFuture {.cps.} =
  ## Send bitfield through the active transport.
  await peer.commands.send(bitfieldMsg(bf))

proc sendRequest*(peer: PeerConn, index, begin, length: uint32): CpsVoidFuture {.cps.} =
  ## Send request through the active transport.
  await peer.commands.send(requestMsg(index, begin, length))

proc sendCancel*(peer: PeerConn, index, begin, length: uint32): CpsVoidFuture {.cps.} =
  ## Send cancel through the active transport.
  await peer.commands.send(cancelMsg(index, begin, length))

proc sendPieceBlock*(peer: PeerConn, index, begin: uint32, data: string): CpsVoidFuture =
  ## Enqueue a payload without letting a slow peer block the client event loop.
  let length = data.len.uint32
  if data.len > 0 and data.len <= MaxBlockSize and peer.reserveUpload(index, begin, length):
    if not peer.commands.trySend(pieceMsg(index, begin, data)):
      # The unbounded command channel can only fail when disconnected.
      peer.discardUploads()
  elif peer.peerSupportsFastExt:
    discard peer.commands.trySend(rejectRequestMsg(index, begin, length))
  completedVoidFuture()

proc sendExtended*(peer: PeerConn, extName: string, payload: string): CpsVoidFuture {.cps.} =
  ## Send an extension message using the remote peer's ID for the extension.
  let remoteExtId: ExtensionId = peer.extensions.remoteId(extName)
  if remoteExtId != 0:
    await peer.commands.send(extendedMsg(remoteExtId, payload))

proc sendRejectRequest*(peer: PeerConn, index, begin, length: uint32): CpsVoidFuture {.cps.} =
  ## Send reject request through the active transport.
  await peer.commands.send(rejectRequestMsg(index, begin, length))

proc sendSuggestPiece*(peer: PeerConn, index: uint32): CpsVoidFuture {.cps.} =
  ## Send suggest piece through the active transport.
  await peer.commands.send(suggestPieceMsg(index))

proc sendAllowedFast*(peer: PeerConn, index: uint32): CpsVoidFuture {.cps.} =
  ## Send allowed fast through the active transport.
  await peer.commands.send(allowedFastMsg(index))

proc sendPort*(peer: PeerConn, port: uint16): CpsVoidFuture {.cps.} =
  ## Send port through the active transport.
  await peer.commands.send(portMsg(port))
