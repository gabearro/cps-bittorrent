## BitTorrent peer connection.
##
## Handles async communication with a single peer using the CPS runtime.
## Each peer runs as an independent CPS task with its own read/write loops.

import std/[times, deques, atomics, options]
from std/math import ceil
import cps/runtime
import cps/transform
import cps/eventloop
import cps/io/streams
import cps/io/tcp
import cps/io/buffered
import cps/io/timeouts
when defined(cpsWebTorrent):
  import cps/http/shared/webrtc
import cps/concurrency/channels
from cps/concurrency/sync import AsyncEvent, set
import cps/private/spinlock
import peer_protocol
from peerid import ClientIdentification
import merkle
import pieces
import extensions
from holepunch import UtHolepunchName, HolepunchRoute
import utp_stream
import network_route
import mse
import ratelimit
import utils

const
  MaxPendingRequests* = 512     ## Max outstanding block requests per peer
  MaxControlFrames = 32
  MaxStartupProbe = 192         # Cap the initial delivery train's probe at 3 MiB.
  MaxQueuedUploads* = 64        ## Advertised BEP 10 request queue per peer
  MaxUploadFrames = 4           # No waiting to coalesce a partially filled burst.
  MaxUploadPayload = MaxUploadFrames * BlockSize
  RecentPeerBlockCount* = 16      ## Block metadata only, never retain a payload for inspection.
  MaxQueuedUploadBytes* = 8 * 1024 * 1024  ## Payload waiting to write across a torrent
  MaxQueuedHashBytes* = 1024 * 1024  ## BEP 52 replies waiting on one socket
  KeepAliveIntervalMs* = 90000  ## Send keep-alive every 90s
  PeerTimeoutMs* = 120000       ## Disconnect after 120s of silence
  MaxMessageSize* = 2 * 1024 * 1024  ## 2 MiB max message size
  UtpFallbackTimeoutMs* = 2000  ## uTP connect timeout before TCP fallback
  StartupUtpLeadMs* = 250       ## Only the first ordinary download dials can overlap TCP
  UtpPreferredTimeoutMs* = 5000 ## uTP connect timeout for peers known to support uTP (from PEX)
  ReadQuantum = BlockSize + 13  ## One normal PIECE frame including its header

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
    ptWebRtc      ## Reliable, ordered WebRTC data channel over DTLS.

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
      blockReceivedAt*: float    ## Wall clock for the inspector. Never feed into rate estimates.
      blockBudgetWait*: float    ## Time waiting for this frame's download grants only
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
      hpLocalId*: ExtensionId ## Local mapping at receipt, only set for negotiated BEP 55 frames
    of pekPort:
      dhtPort*: uint16
    of pekHashRequest, pekHashes, pekHashReject:
      hashRequest*: HashRequest
      hashes*: string

  UploadBudget* = ref object
    ## Shared by a torrent's writers, including choked peers using allowed-fast.
    queued: Atomic[int]
    waiting: Atomic[bool]
    diskWake: AsyncEvent

  UploadHistory* = object
    ## Owned by the torrent under its lock, never touched by the writer.
    offered*, chosen*: uint64
    contributed*: int64
    sentRate*, receivedRate*: float
    dryRounds*: int
    sampled*: bool             ## This stretch of interest has had a chance to request.
    retrying*: bool            ## A legacy request needs a new grant after local overload.
    suggestedAt*: float        ## Last search for an outgoing Fast suggestion.
    suggestedPiece*: int       ## Piece index plus one, zero before the first suggestion.
    suggestionCursor*: int     ## Next bounded range to search on this connection.

  UploadSlot = object
    index, offset, length: uint32
    cancelled: bool
    requestedAt: float

  PeerUploadBlock* = object
    piece*, offset*, length*: int
    stage*: string
    requestedAt*, sentAt*: float

  PeerUploadSnapshot* = object
    ## Pending includes reads, writer queue and the current stream write.
    ## Recent contains only complete PIECE writes, newest first.
    requested*, sent*, declined*, cancelled*: int64
    firstRequestAt*, firstSentAt*: float
    pending*, recent*: seq[PeerUploadBlock]

  BlockReceipt = object
    piece, offset, length: uint32
    requestedAt, finishedAt: float

  BlockReceipts = ref object
    count: int64
    firstAt: float
    recent: array[RecentPeerBlockCount, BlockReceipt]

  PeerTransition* = enum
    ptUploadOpen, ptUploadChoked, ptDownloadOpen, ptDownloadChoked,
    ptInterested, ptNotInterested

  PeerTimeline* = object
    ## Owned by the torrent under its lock. Keep milestones even if a
    ## busy swarm rotates the transfer-wide failure log many times.
    channelAt*, establishedAt*, firstRequestAt*: float
    changes*: Deque[tuple[at: float, state: PeerTransition]]
    requested*, declined*, cancelled*: int64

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
    ahead: int32                # Queue occupancy at submission, bounded by MaxPendingRequests
    length: int32               # Tail blocks may be much shorter than BlockSize
    completed: int              # Matched responses already seen at submission

  PeerConn* = ref object
    route*: NetworkRoute
    ip*: string
    port*: uint16
    cachedAddr*: string       ## Formatted "ip:port" — computed once, reused everywhere
    state*: PeerState
    handshakeComplete*: bool  ## Wire handshake succeeded, even if pekConnected is still queued
    handshakeAt*: float       ## Accepted peer greeting, before any extension or inbox waits
    transportClosedAt*: float ## First close of this transport, even if cleanup repeats
    routeAccounted*: bool     ## Processed pekConnected, including a buffered EOF
    wasConnected*: bool       ## Client moved this slot from half-open to active
    slotRotated*: bool        ## Local replacement of a stale peer is not an IP failure
    slotDraining*: bool       ## Finish outstanding payloads before yielding a reduced connection slot
    silentTurns*: uint8       ## Consecutive silent request windows on the current download grant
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
    peerBitfield*: seq[byte]  ## Call recountPeerPieces after direct edits to a managed peer.
    pieceInventory*: tuple[total, have: int]  ## Zero total means the count is untracked.
    requestCandidates*: PieceCandidates  ## Unclaimed choices for ordinary queue refills
    deferredHaves*: seq[uint32]  ## Verified pieces the remote already has, owned by the client
    pendingHaveAll*: bool  ## Received HAVE_ALL while the magnet piece count was unknown
    requestProgressAt*: float  ## Last progress in this peer's request clock
    inboxBlocks*: int          ## Complete frames awaiting TorrentClient dispatch
    trackInboxBlocks*: bool    ## Only the managed inbox acknowledges each frame
    readWaitAt, readWaited: float
    requestRetryAt*: float     ## Pause refills until this time after a reject or timeout
    requestDepth*: int         ## Learned pipeline depth before reqq and storage caps
    pacedDepth*: int           ## Temporary per-peer ceiling under download contention, 0 if idle
    budgetFrames: int
    budgetSeconds: float
    playbackBurst*: int        ## Consecutive playback requests since background service
    deliveryStart, firstDelivery, lastDelivery, responseDelay, blocksPerSecond: float
    probeUntil: float           # Request clock. At most two flights of startup headroom.
    delivered: int
    deliveredBytes, firstBytes: int
    usefulRate, requestDelay, flightDelay, variation: float
    peakRate, lastUsefulAt: float
    usefulBytes: int64
    unchokedAt*: float          ## Latest transition to unchoked, on this peer's request clock
    pendingBytes: int
    streamProgress: Atomic[bool]
    partialFrame: tuple[index, offset, length, received: int]
    lastMatchedAt: float        # Receipt clock, before the client inbox and disk queue
    responses, rejections, timeouts: int
    recentSuccess: float
    marks: seq[RequestMark]    # Same swap-delete order as activeRequests, bounded by reqq
    lastUploadGrant*: uint64   ## Regular round-robin grant order on this connection
    uploadHistory*: UploadHistory
    pendingRequests*: int
    activeRequests*: seq[tuple[pieceIdx: int, offset: int]]  ## Blocks currently in-flight to this peer
    cancelledDownloads: Deque[tuple[piece, offset, length: uint32]]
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
    handledExtHandshake*: bool    ## Received and processed a BEP 10 handshake
    peerShareMode*: bool          ## A selective uploader is not a potential full download.
    availabilityKnown*: bool     ## Received a bitfield, availability shorthand or HAVE.
    availabilityInherited*: bool ## Reconnect still relies on an earlier transport's inventory.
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
    startupRace*: bool           ## One logical peer, one handshake, bounded TCP fallback
    pendingUtp: CpsFuture[UtpStream]
    pendingTcp: CpsFuture[TcpStream]
    stopHeartbeat: CpsVoidFuture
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
    pendingDhtAlternate*: bool  ## Wire identity inherited by an incoming simultaneous open
    duringRendezvous*: bool  ## Ordinary dial started during a local BEP 55 request
    matchedConnect*: bool    ## The requested relay's CONNECT joined this dial
    pendingIntroductions*: seq[HolepunchRoute] ## At most one per hybrid wire swarm, owned by this connection
    requireIntroduction*: bool ## Only reply to the wire swarm confirmed by a relay.
    relayedConnections*: int ## Successful introductions made on this control connection
    introducedBy*: string   ## Control endpoint for a confirmed BEP 55 connection
    closeReason*: string    ## Bounded diagnostic, set before retiring the connection
    yieldedUtp: bool         ## Crossed SYNs elected the incoming stream (uploadLock)
    # BEP 16: Super Seeding
    isSuperSeeder*: bool   ## Detected super seeder (HAVE without prior BITFIELD)
    # Seeder eviction
    connectedAt*: float    ## Timestamp when connection was established
    incomingSynAt*: float  ## Original uTP SYN arrival, independent of handshake routing time
    reconnectedAt*: float  ## Start of the replacement transport after a TCP upgrade
    markedSeedAt*: float   ## When peer was marked as seeder for eviction (0 = not marked)
    lastUsefulPexAt*: float ## Last accepted referral to a possible downloader from this connection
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
    writingBlocks: array[MaxUploadFrames, UploadSlot]
    writingCount, batchCredit: int
    receipts: BlockReceipts  ## Completed uploads, owned by the writer under uploadLock.
    receivedBlocks: BlockReceipts  ## Matched downloads, owned by the torrent under its lock.
    timeline*: PeerTimeline
    queuedHashBytes: int
    writingPayload: Atomic[bool]  ## The writer has taken a PIECE or HASHES frame out of the queue.
    charge: array[Direction, BandwidthReservation]
    chargingPiece: bool  ## CANCEL only withdraws the matching PIECE, never a control frame

proc countAdvertisedPieces(peer: PeerConn, total: int): int =
  # A manually supplied or early bitfield may have fewer bytes than the
  # final layout. Never count padding or read beyond the available bits.
  if total <= 0 or peer.pendingHaveAll: return 0
  countPieces(peer.peerBitfield, min(total, peer.peerBitfield.len * 8))

proc recountPeerPieces*(peer: PeerConn, total: int): int {.discardable.} =
  ## Refresh after replacing the bitfield or finishing magnet metadata.
  result = peer.countAdvertisedPieces(total)
  peer.pieceInventory = (total, result)

proc peerPieceCount*(peer: PeerConn, total: int): int {.inline.} =
  ## Engine-managed peers maintain a count as announcements arrive.
  ## Directly built bitfields remain readable without a priming call.
  if total > 0 and peer.pieceInventory.total == total and
      peer.peerBitfield.len == (total + 7) shr 3 and not peer.pendingHaveAll:
    return peer.pieceInventory.have
  peer.countAdvertisedPieces(total)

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

proc transportStream(outer: AsyncStream): AsyncStream =
  # A peer can have both a read-ahead prefix and an encryption wrapper.
  var stream = outer
  for i in 0 ..< 6:
    if stream == nil or stream.closed: return nil
    if stream of PrefixedStream: stream = PrefixedStream(stream).inner
    elif stream of MseStream: stream = MseStream(stream).inner
    else: return stream

proc roundTripMs*(peer: PeerConn): float =
  ## Inspect on the socket executor only, outside the transfer hot path.
  ## For a proxied stream this measures only the local leg to the proxy.
  ## Zero represents a missing sample or an unsupported operating system.
  let stream = peer.stream.transportStream()
  if stream == nil: return 0
  if stream of UtpStream: return UtpStream(stream).roundTripMs()
  when defined(cpsWebTorrent):
    when compiles(WebRtcStream(stream).roundTripMs()):
      if stream of WebRtcStream: return WebRtcStream(stream).roundTripMs()
  when defined(macosx) or defined(linux):
    if stream of TcpStream: return socketRttMs(cint(TcpStream(stream).fd))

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

proc noteTransition*(peer: PeerConn, state: PeerTransition) =
  ## Called on real changes only, under the torrent lock.
  if peer.timeline.changes.len >= 12: discard peer.timeline.changes.popFirst()
  peer.timeline.changes.addLast((epochTime(), state))

proc remember(log: var BlockReceipts, item: BlockReceipt) {.inline.} =
  if log == nil: log = BlockReceipts(firstAt: item.finishedAt)
  log.recent[(log.count mod RecentPeerBlockCount).int] = item
  inc log.count

iterator latest(entries: array[RecentPeerBlockCount, BlockReceipt], count: int64): BlockReceipt =
  for i in 0 ..< min(count, RecentPeerBlockCount.int64).int:
    yield entries[((count - 1 - i.int64) mod RecentPeerBlockCount).int]

proc noteReceivedBlock*(peer: PeerConn, piece, offset, length: uint32, at: float) =
  ## Called once per correctly sized, matched block. No payload retained.
  peer.receivedBlocks.remember(BlockReceipt(piece: piece, offset: offset,
    length: length, finishedAt: at))

proc queueDownloadCancel*(peer: PeerConn, piece, offset, length: int): bool =
  ## Called under the client lock. A Fast peer can answer a CANCEL with a
  ## PIECE or a REJECT. Remember the tuple separately from active ownership.
  let key = (piece.uint32, offset.uint32, length.uint32)
  if not peer.commands.trySend(cancelMsg(key[0], key[1], key[2])): return false
  if peer.peerSupportsFastExt:
    # Keep two maximum pipelines, even if a remote never answers cancels.
    if peer.cancelledDownloads.len == 2 * MaxPendingRequests:
      discard peer.cancelledDownloads.popFirst()
    peer.cancelledDownloads.addLast(key)
  true

proc consumeCancelledDownload*(peer: PeerConn, piece, offset, length: uint32): bool =
  ## Consume one response only, including when a seek reissued this tuple.
  for i in 0 ..< peer.cancelledDownloads.len:
    if peer.cancelledDownloads[i] == (piece, offset, length):
      if i > 0: peer.cancelledDownloads[i] = peer.cancelledDownloads[0]
      discard peer.cancelledDownloads.popFirst()
      return true

proc recentDownload*(peer: PeerConn, piece, offset, length: uint32): bool =
  ## A replay of a recent answer is not a never-requested block.
  let log = peer.receivedBlocks
  if log != nil:
    for r in latest(log.recent, log.count):
      if r.piece == piece and r.offset == offset and r.length == length: return true

proc firstReceivedAt*(peer: PeerConn): float =
  ## Receipt time of the first matching block, or zero before one arrives.
  if peer.receivedBlocks != nil: result = peer.receivedBlocks.firstAt

proc recentDownloads*(peer: PeerConn): seq[tuple[piece, offset, length: int, receivedAt: float]] =
  ## Called with the torrent lock held only for the open inspector.
  let log = peer.receivedBlocks
  if log == nil: return
  for item in latest(log.recent, log.count):
    result.add((item.piece.int, item.offset.int, item.length.int, item.finishedAt))

proc uploadStatus*(peer: PeerConn): PeerUploadSnapshot =
  ## Caller holds the torrent lock. Copy scalars under the writer lock,
  ## then allocate the inspector's sequences after releasing it.
  var pending: array[MaxQueuedUploads + MaxUploadFrames, UploadSlot]
  var count = 0
  var writing = 0
  var recent: array[RecentPeerBlockCount, BlockReceipt]
  result.requested = peer.timeline.requested
  result.firstRequestAt = peer.timeline.firstRequestAt
  result.cancelled = peer.timeline.cancelled
  result.declined = peer.timeline.declined
  withSpinLock(peer.uploadLock):
    writing = peer.writingCount
    for i in 0 ..< writing:
      pending[count] = peer.writingBlocks[i]
      inc count
    for slot in peer.uploads:
      if not slot.cancelled:
        pending[count] = slot
        inc count
    if peer.receipts != nil:
      result.sent = peer.receipts.count
      result.firstSentAt = peer.receipts.firstAt
      recent = peer.receipts.recent
  for i in 0 ..< count:
    let slot = pending[i]
    result.pending.add(PeerUploadBlock(piece: slot.index.int, offset: slot.offset.int,
      length: slot.length.int, requestedAt: slot.requestedAt,
      stage: if i < writing: "Writing" else: "Queued"))
  for r in latest(recent, result.sent):
    result.recent.add(PeerUploadBlock(piece: r.piece.int, offset: r.offset.int,
      length: r.length.int, requestedAt: r.requestedAt, stage: "Sent", sentAt: r.finishedAt))

proc waitingForReadCapacity*(peer: PeerConn): bool {.inline.} =
  ## True only while the reader is parked on its budget or a full inbox.
  peer.readWaitAt > 0

proc localReadPaused*(peer: PeerConn): bool {.inline.} =
  ## Budget and inbox waits are local pressure, not evidence of remote delay.
  peer.waitingForReadCapacity or peer.inboxBlocks > 0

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

proc trainLatency(peer: PeerConn): float {.inline.} =
  # With too few requests in flight, time spent waiting for our next
  # refill depresses the rate. Subtracting ahead/rate can then erase
  # nearly the entire RTT. Keep a floor from the head of the train,
  # limited by recent response times in case the path got faster.
  min(peer.responseDelay, peer.requestDelay)

proc deliveryEstimate*(peer: PeerConn): float {.inline.} =
  ## Seconds to receive another queued block, including the estimated time
  ## to drain work ahead of it. Unknown sources get a bounded trial estimate.
  let latency = if peer.flightDelay > 0: peer.flightDelay
                elif peer.responseDelay > 0: peer.responseDelay
                else: 0.15
  let rate = if peer.blocksPerSecond > 0: peer.blocksPerSecond else: 32.0
  let queued = latency + (peer.pendingRequests + 1).float / rate
  # An idle helper still has a round trip to make. With a full queue
  # that round trip overlaps service, so only floor the total estimate.
  (max(queued, peer.trainLatency) + peer.variation) / max(0.2, peer.reliability)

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
    let latency = if peer.flightDelay > 0: max(peer.flightDelay, peer.trainLatency)
                  else: peer.responseDelay
    let responsiveness = 1.0 / (1.0 + 4.0 * latency)
    result.score = int(0.5 + result.reliability * (15.0 + 55.0 * throughput +
                                                  30.0 * responsiveness))

proc trackRequest*(peer: PeerConn, pi, offset: int, sent: float, length = BlockSize) =
  ## Record only a successfully enqueued request and its queue position.
  if peer.marks.len != peer.activeRequests.len:
    peer.marks.setLen(peer.activeRequests.len)
    peer.pendingBytes = 0
    for mark in peer.marks.mitems:
      if mark.length == 0: mark.length = BlockSize
      peer.pendingBytes += mark.length
  peer.marks.add(RequestMark(sent: sent, ahead: peer.activeRequests.len.int32,
    length: length.int32, completed: peer.responses))
  peer.pendingBytes += length
  peer.activeRequests.add((pi, offset))
  peer.pendingRequests = peer.activeRequests.len

proc dropRequestAt*(peer: PeerConn, i: int, received = 0.0) =
  ## Retire one request. Only a matching, correctly sized response supplies
  ## a nonzero request clock. Cancellation never lowers delivery reliability.
  let indexed = peer.marks.len == peer.activeRequests.len
  if received > 0:
    let gap = received - peer.lastMatchedAt
    peer.lastMatchedAt = received
    peer.recentSuccess = 0.875 * peer.reliability + 0.125
    inc peer.responses
    if indexed and peer.marks[i].sent > 0:
      let mark = peer.marks[i]
      let elapsed = clamp(received - mark.sent, 0.001, 30.0)
      if peer.requestDelay == 0: peer.requestDelay = elapsed
      else: peer.requestDelay += (elapsed - peer.requestDelay) * 0.125
      # A path can get slower mid-transfer. Only refresh the first-reply
      # sample on a substantial break between trains. Ordinary queued
      # replies include service time for the blocks ahead of them.
      if mark.ahead > 0 and peer.lastDelivery >= peer.deliveryStart and
          gap >= 0.05 and gap >= elapsed * 0.25 and gap * peer.blocksPerSecond >= 3:
        peer.responseDelay += (min(elapsed, 1.0) - peer.responseDelay) * 0.5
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
  if indexed:
    peer.pendingBytes -= peer.marks[i].length
    peer.marks.del(i)
  else:
    peer.pendingBytes = 0
    peer.marks.setLen(0)
  peer.activeRequests.del(i)
  peer.pendingRequests = peer.activeRequests.len

proc forgetRequests*(peer: PeerConn) =
  ## Invalidate the queue atomically for a disk recheck.
  peer.marks.setLen(0)
  peer.activeRequests.setLen(0)
  peer.pendingRequests = 0
  peer.pendingBytes = 0

proc trackStreamProgress*(peer: PeerConn, active: bool) {.inline.} =
  ## Enable partial PIECE measurements only while a stream needs them.
  peer.streamProgress.store(active, moRelaxed)

proc outstandingBytes*(peer: PeerConn): int =
  ## Bytes not yet delivered. Called by the scheduler on its own executor.
  ## A partial frame only counts if its header matches an outstanding request.
  if peer.marks.len != peer.activeRequests.len: return peer.pendingRequests * BlockSize
  result = peer.pendingBytes
  if result == 0 or not peer.streamProgress.load(moRelaxed): return
  var frame: typeof(peer.partialFrame)
  withSpinLock(peer.uploadLock):
    frame = peer.partialFrame
  if frame.received > 0:
    for i, req in peer.activeRequests:
      if req.pieceIdx == frame.index and req.offset == frame.offset and
          peer.marks[i].length == frame.length:
        result -= frame.received
        break

proc streamRate*(peer: PeerConn, now: float): float =
  ## No current estimate for a newly unchoked source. The scheduler uses
  ## the active swarm's average for these peers, including a new connection.
  let clock = peer.requestClock(now)
  if peer.usefulBytes < 2 * BlockSize and clock - peer.unchokedAt < 5: return 0
  if clock - peer.lastUsefulAt > 30: peer.peakRate else: peer.usefulRate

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
  peer.probeUntil = 0
  peer.firstDelivery = 0
  peer.lastDelivery = 0
  peer.delivered = 0
  peer.deliveredBytes = 0
  peer.firstBytes = 0

proc flightHorizon(peer: PeerConn): float {.inline.} =
  clamp(0.18 + 1.6 * peer.flightDelay + 2.0 * peer.variation, 0.24, 2.5)

proc shortPathDepth(peer: PeerConn, rate, target: float): float {.inline.} =
  # A quarter of a second of buffering can reserve hundreds of blocks on
  # a nearby peer. Allow two flights plus jitter, with at least 64 slots
  # and 64 ms of headroom before trimming an otherwise larger target.
  if target <= 64 or peer.flightDelay <= 0 or peer.trainLatency >= 0.05: return target
  let horizon = max(0.064, 2 * (max(peer.flightDelay, peer.trainLatency) + peer.variation))
  min(target, max(64.0, rate * horizon))

proc finishingDepth*(peer: PeerConn, target: int): int {.inline.} =
  ## Trim refill headroom as a busy swarm runs out of unique work.
  ## Keep the measured flight and jitter allowance. The latency floor
  ## alone still covers a round trip after a quarter of the queue drains.
  if peer.responses < 16 or peer.blocksPerSecond <= 0 or peer.flightDelay <= 0:
    return target
  let horizon = max(peer.flightHorizon(), 1.8 * peer.trainLatency)
  min(target, max(4, int(ceil(peer.blocksPerSecond * horizon))))

proc refillDue*(peer: PeerConn, target: int): bool {.inline.} =
  ## Batch refills unless the bandwidth-delay product consumes most of
  ## the advertised queue. At a hard cap, waiting for a fixed fraction
  ## to drain can idle the sender once per round trip.
  if peer.pendingRequests >= target: return false
  if target >= 16 and (target == MaxPendingRequests or target == peer.extensions.reqq):
    let flight = peer.trainLatency * peer.blocksPerSecond
    if flight >= 0.7 * target.float:
      var batch = target div 8
      if peer.trainLatency >= 0.02 and flight > 0.8 * target.float:
        # Leave room for timing variation. Keep at least a short burst
        # to amortize piece selection and REQUEST framing on fast links.
        let spare = target - int(ceil(flight * 1.1))
        batch = clamp(spare div 2, min(8, target div 16), batch)
      return peer.pendingRequests <= target - batch
  # Avoid a second write for a short tail such as the 33rd REQUEST.
  # Refill a little earlier, preserving both the target and the tight
  # bandwidth-delay rule above.
  let batch = (target + 3) div 4
  let tail = batch mod MaxControlFrames
  if batch > MaxControlFrames and tail <= MaxControlFrames div 4:
    return peer.pendingRequests <= target - (batch - tail)
  peer.pendingRequests <= target - batch

proc recordDownloadWait*(peer: PeerConn, seconds: float) {.inline.} =
  ## Bound requests by the bandwidth this peer actually receives under
  ## contention. The configured shared rate is not the peer's allocation.
  ## The network estimate stays intact when the local budget changes.
  if seconds <= 0 and peer.pacedDepth == 0 and peer.budgetFrames == 0: return
  peer.budgetSeconds += max(0.0, seconds)
  inc peer.budgetFrames
  if peer.budgetFrames < 8 and peer.budgetSeconds < 0.5: return
  # Count frames since each consumes one request, including short tails.
  # Waiting alone underestimates service time, giving the peer room to
  # ramp up. A batch of freely served frames lifts the ceiling entirely.
  let span = max(1.5, peer.flightHorizon()) * peer.budgetFrames.float
  peer.pacedDepth = if peer.budgetSeconds * MaxPendingRequests.float <= span: 0
                    else: max(8, int(ceil(span / peer.budgetSeconds)))
  peer.budgetFrames = 0
  peer.budgetSeconds = 0

proc recordDelivery*(peer: PeerConn, now: float, payloadBytes = BlockSize) =
  ## Estimate useful throughput, including short tails. Size the queue from
  ## measured flight time and jitter once matched request samples exist.
  peer.lastUsefulAt = now
  peer.usefulBytes += payloadBytes
  if peer.deliveryStart <= 0 or now < peer.deliveryStart:
    peer.startDeliveryWindow(now)
  let previous = peer.lastDelivery
  peer.lastDelivery = now
  if peer.firstDelivery == 0:
    let response = min(1.0, now - peer.deliveryStart)
    if peer.responseDelay == 0: peer.responseDelay = response
    else: peer.responseDelay += (response - peer.responseDelay) * 0.25
    peer.firstDelivery = now
    peer.firstBytes = payloadBytes
  inc peer.delivered
  peer.deliveredBytes += payloadBytes
  # A fast, distant sender can drain the entire initial train in a tiny
  # fraction of one RTT. Its measured throughput still includes the refill
  # gap. Probe from the actual train once, without boosting its score or
  # extrapolating a single coalesced read. Local pacing and reqq still win.
  if peer.delivered == 16 and peer.blocksPerSecond == 0 and
      peer.pendingRequests > 0 and peer.pacedDepth == 0 and
      peer.flightDelay > 0 and peer.trainLatency >= 0.05 and
      peer.deliveredBytes >= 15 * BlockSize and peer.reliability >= 0.9:
    let train = now - peer.firstDelivery
    if train >= 0.004 and train < peer.trainLatency * 0.5:
      let probe = min(MaxStartupProbe, int(ceil(1.25 * peer.trainLatency * 15 / max(train, 0.012))))
      peer.requestDepth = max(peer.requestDepth, probe)
      peer.probeUntil = now + min(1.5, 2 * peer.trainLatency)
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
      var next = 2 * peer.delivered
      let train = now - peer.firstDelivery
      if next > 64 and train >= 0.02:
        next = int(ceil(peer.shortPathDepth((peer.delivered - 1).float / train, next.float)))
      peer.requestDepth = max(peer.requestDepth, next)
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
  peer.peakRate = max(peer.peakRate, peer.usefulRate)
  let horizon = if peer.flightDelay > 0:
      max(peer.flightHorizon(), 0.18 + 1.6 * peer.trainLatency) *
        (0.5 + 0.5 * peer.reliability)
    else:
      0.5 + 2.0 * peer.responseDelay
  var slots = peer.blocksPerSecond * horizon
  # A burst followed by a refill gap can take many RTTs to ramp up.
  # Probe with at most twice the measured depth, only after eight useful
  # replies. Keep the gap in the reported rate and bound coalesced reads.
  if peer.delivered >= 9 and now - previous >= 0.05 and
      now - previous > 0.25 * peer.responseDelay and peer.flightDelay > 0 and
      peer.reliability >= 0.9:
    let probe = (peer.delivered - 2).float / max(0.05, previous - peer.firstDelivery)
    slots = max(slots, min(2.0 * slots, probe * horizon))
  slots = peer.shortPathDepth(peer.blocksPerSecond, slots)
  if now < peer.probeUntil and peer.reliability >= 0.9:
    slots = max(slots, min(MaxStartupProbe, peer.requestDepth).float)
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
  peer.probeUntil = 0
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

proc contributedBytes*(peer: PeerConn): int64 {.inline.} =
  ## Matched deliveries, excluding duplicate endgame blocks and unsolicited data.
  peer.usefulBytes

proc newUploadBudget*(diskWake: AsyncEvent = nil): UploadBudget =
  ## Wake a parked disk worker when a writer returns payload capacity.
  UploadBudget(diskWake: diskWake)

proc queuedBytes*(budget: UploadBudget): int {.inline.} =
  ## Snapshot the bytes reserved for queued piece and hash replies across a torrent.
  if budget == nil: 0 else: budget.queued.load(moRelaxed)

proc canAcceptUploadRequest*(peer: PeerConn, diskReads: int): bool =
  ## Count outstanding descriptors and queued replies against one BEP 10 window.
  if diskReads notin 0 ..< MaxQueuedUploads or peer.commands.isClosed: return false
  withSpinLock(peer.uploadLock):
    result = peer.state == psActive and peer.uploads.len < MaxQueuedUploads - diskReads

proc canQueueUpload*(peer: PeerConn, length: int): bool =
  ## Check both the per-peer window and the shared payload budget.
  length > 0 and length <= MaxBlockSize and peer.canAcceptUploadRequest(0) and
    peer.uploadBudget.queuedBytes <= MaxQueuedUploadBytes - length

proc canReadUpload*(budget: UploadBudget, length: int): bool =
  ## Check the payload budget before reading queued metadata. The disk
  ## worker is the sole waiter. Publish interest before rechecking so a
  ## concurrent refund can neither be missed nor require periodic polling.
  if length notin 1 .. MaxBlockSize: return false
  if budget.queuedBytes <= MaxQueuedUploadBytes - length: return true
  if budget.diskWake == nil: return false
  budget.waiting.store(true)
  result = budget.queued.load() <= MaxQueuedUploadBytes - length
  if result: budget.waiting.store(false)

proc releaseBytes(budget: UploadBudget, bytes: int) =
  # Waking the worker can run code immediately. Never hold a peer lock.
  if budget == nil or bytes <= 0: return
  let prior = budget.queued.fetchSub(bytes)
  if prior > MaxQueuedUploadBytes - MaxBlockSize and budget.waiting.exchange(false):
    budget.diskWake.set()

proc hasPendingUpload*(peer: PeerConn): bool =
  ## A choked connection can still have outstanding allowed-fast or hash
  ## replies while the writer waits for the transfer's upload budget.
  withSpinLock(peer.uploadLock):
    result = peer.uploads.len != 0 or peer.writingCount > 0 or peer.queuedHashBytes > 0 or
      peer.charge[Upload] != nil or peer.writingPayload.load(moRelaxed)

proc uploadDemand*(peer: PeerConn): tuple[queued, delivered: int, sentAt: float, paced: bool] =
  ## Live PIECE requests only. Negative indices mean no such block. Unlike
  ## uploadStatus, this snapshot is suitable for the regular swarm sample.
  ## Control messages, hash replies and cancelled blocks never create demand.
  result.queued = -1
  result.delivered = -1
  withSpinLock(peer.uploadLock):
    if peer.writingCount > 0:
      result.queued = peer.writingBlocks[0].index.int
    else:
      for slot in peer.uploads:
        if not slot.cancelled:
          result.queued = slot.index.int
          break
      result.paced = peer.charge[Upload] != nil and peer.chargingPiece and
        peer.uploads.len > 0 and not peer.uploads.peekFirst().cancelled
    let log {.cursor.} = peer.receipts
    if log != nil and log.count > 0:
      let last = log.recent[((log.count - 1) mod RecentPeerBlockCount).int]
      result.delivered = last.piece.int
      result.sentAt = last.finishedAt

proc reserveBytes(peer: PeerConn, length: int): bool =
  # Both piece and BEP 52 responses count against the torrent-wide bound.
  # Called with the per-peer upload lock held.
  if peer.uploadBudget != nil:
    let prior = peer.uploadBudget.queued.fetchAdd(length, moRelaxed)
    if prior > MaxQueuedUploadBytes - length:
      discard peer.uploadBudget.queued.fetchSub(length, moRelaxed)
      return false
  true

proc reserveUpload(peer: PeerConn, index, offset, length: uint32, requestedAt: float): bool =
  # The client serializes producers, but any peer's writer can free space.
  withSpinLock(peer.uploadLock):
    if peer.state != psActive or peer.uploads.len >= MaxQueuedUploads: return false
    if not peer.reserveBytes(length.int): return false
    peer.uploads.addLast(UploadSlot(index: index, offset: offset, length: length,
                                    requestedAt: requestedAt))
    result = true

proc canQueueHashes*(peer: PeerConn, length: int): bool =
  ## Check response capacity before reading any leaf hashes from storage.
  if length <= 0 or length > (MaxHashRange + 32) * 32 or peer.commands.isClosed:
    return false
  withSpinLock(peer.uploadLock):
    result = peer.state == psActive and peer.queuedHashBytes <= MaxQueuedHashBytes - length and
      (peer.uploadBudget == nil or peer.uploadBudget.queued.load(moRelaxed) <= MaxQueuedUploadBytes - length)

proc releaseHashBytes(peer: PeerConn, length: int) =
  var refund: int
  withSpinLock(peer.uploadLock):
    # A simultaneous disconnect may have refunded the entire queue.
    refund = min(peer.queuedHashBytes, length)
    peer.queuedHashBytes -= refund
  peer.uploadBudget.releaseBytes(refund)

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

proc cancelUpload*(peer: PeerConn, index, offset, length: uint32): bool {.discardable.} =
  ## Cancel one matching request. Its writer owns the sole BEP 6 response.
  var refund: BandwidthReservation
  withSpinLock(peer.uploadLock):
    for i in 0 ..< peer.uploads.len:
      let slot = peer.uploads[i]
      if not slot.cancelled and slot.index == index and slot.offset == offset and slot.length == length:
        peer.uploads[i].cancelled = true
        result = true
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
  var released: int
  withSpinLock(peer.uploadLock):
    peer.chargingPiece = false
    if peer.uploads.len == 0: return false
    let slot = peer.uploads.popFirst()
    released = slot.length.int
    result = not slot.cancelled
    if slot.cancelled: refund = move(peer.charge[Upload])
    else:
      peer.charge[Upload] = nil
      peer.writingBlocks[0] = slot
      peer.writingCount = 1
  peer.uploadBudget.releaseBytes(released)
  refund.refund()

proc finishUpload(peer: PeerConn, complete: bool) =
  # A stream write has one completion. Never claim any part of an
  # interrupted write as a delivered block.
  let now = if complete: epochTime() else: 0.0
  var credit: int
  withSpinLock(peer.uploadLock):
    if complete:
      for i in 0 ..< peer.writingCount:
        let slot = peer.writingBlocks[i]
        peer.receipts.remember(BlockReceipt(piece: slot.index, offset: slot.offset,
          length: slot.length, requestedAt: slot.requestedAt, finishedAt: now))
    peer.writingCount = 0
    credit = peer.batchCredit
    peer.batchCredit = 0
  peer.uploadBudget.releaseBytes(credit)

proc lastSentBlockAt*(peer: PeerConn): float =
  ## A slow receiver can still be draining a large queue without sending
  ## another message. Count only complete frames as forward progress.
  withSpinLock(peer.uploadLock):
    let log {.cursor.} = peer.receipts
    if log != nil and log.count > 0:
      result = log.recent[((log.count - 1) mod RecentPeerBlockCount).int].finishedAt

proc stopPeerWork(peer: PeerConn) =
  var bytes = 0
  var stop: CpsVoidFuture
  var charges: array[Direction, BandwidthReservation]
  withSpinLock(peer.uploadLock):
    if peer.transportClosedAt == 0: peer.transportClosedAt = epochTime()
    peer.state = psDisconnected
    stop = move(peer.stopHeartbeat)
    charges = move(peer.charge)
    peer.chargingPiece = false
    bytes += peer.queuedHashBytes + peer.batchCredit
    peer.batchCredit = 0
    peer.queuedHashBytes = 0
    while peer.uploads.len > 0: bytes += peer.uploads.popFirst().length.int
  for ticket in charges: ticket.refund()
  peer.uploadBudget.releaseBytes(bytes)
  # Cancelling the loop wrappers does not wake the pending channel receive
  # or timer. An idle writer would retain the entire peer through its own
  # command channel. Complete both waits outside the lock, even with no uploads.
  if peer.commands != nil:
    if not peer.commands.isClosed: peer.commands.close()
    while peer.commands.tryRecv().isSome: discard
  if stop != nil: stop.complete()

when defined(macosx):
  include "private/darwin_peer_close.nim.inc"

proc closeCarrier(peer: PeerConn, aborting: bool) =
  # A failed negotiation owns only its current transport. Detach it before
  # close can wake a pending read or hand off to a replacement stream.
  let stream = move(peer.stream)
  if stream == nil: return
  let carrier = stream.transportStream()
  if aborting and peer.transport == ptUtp and carrier != nil and carrier of UtpStream:
    # A retired transfer on a shared manager must not keep retransmitting.
    UtpStream(carrier).abort()
  when defined(cpsWebTorrent):
    if aborting and carrier != nil and carrier of WebRtcStream:
      WebRtcStream(carrier).abort()
  when defined(macosx):
    # Even on nonblocking TCP sockets the final close can wait in the kernel.
    # Release the extra reference only after the runtime has closed the stream.
    let held = if carrier != nil and carrier of TcpStream and
        not TcpStream(carrier).defersSocketRelease:
        holdSocket(cint(TcpStream(carrier).fd))
      else: -1.cint
    defer:
      if held >= 0: releaseSocket(held)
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
  peer.stopPeerWork()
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

proc accountUpload(peer: PeerConn, bytes: int) {.inline.} =
  peer.bytesUploaded += bytes
  if peer.uploadAccount != nil:
    peer.uploadAccount.uploaded += bytes

proc sendMessage(peer: PeerConn, msg: sink PeerMessage): CpsVoidFuture {.cps.} =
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
  let payload = sendingBlock or msg.id == msgHashes
  var complete = false
  if payload: peer.writingPayload.store(true, moRelaxed)
  try:
    peer.checkWritable()
    await peer.stream.write(data)
    complete = true
  finally:
    if sendingBlock: peer.finishUpload(complete)
    if payload: peer.writingPayload.store(false, moRelaxed)
  peer.trackWireUpload(data.len)
  # Count only complete stream writes. An extension ID can be reassigned
  # while queued, so use the local marker instead of consulting the new ID.
  if msg.id == msgExtended and msg.texUrlCount > 0 and peer.texTraffic != nil:
    peer.texTraffic.didSend(peer, msg.texUrlCount.int, epochTime())
  if sendingBlock: peer.accountUpload(msg.blockData.len)

proc readFramePrefix(peer: PeerConn): CpsFuture[string] {.inline.} =
  when declared(readExactOrEof): peer.reader.readExactOrEof(4)
  else: peer.reader.readExact(4)

proc peekFrameWord(reader: BufferedReader, offset: int): uint32 {.inline.} =
  (reader.bufferedChar(offset).uint32 shl 24) or (reader.bufferedChar(offset+1).uint32 shl 16) or
    (reader.bufferedChar(offset+2).uint32 shl 8) or reader.bufferedChar(offset+3).uint32

proc publishPartial(peer: PeerConn, length: int) =
  # Publish a scalar snapshot only. The reader may compact between fills.
  let reader = peer.reader
  if reader.available <= 9 or reader.bufferedChar(0).byte != msgPiece.byte: return
  withSpinLock(peer.uploadLock):
    peer.partialFrame = (reader.peekFrameWord(1).int, reader.peekFrameWord(5).int,
                         length - 9, reader.available - 9)

type ReceivedFrame = ref object
  isKeepAlive, atEnd: bool
  msg: PeerMessage

proc takeFrame(reader: BufferedReader, size: int): PeerMessage =
  # The entire body is buffered. Only the payload outlives this read.
  assert size > 0 and size <= reader.available
  if size >= 9 and reader.bufferedChar(0).byte == msgPiece.byte:
    let length = size - 9
    when declared(newStringUninit):
      var payload = newStringUninit(length)
    else:
      var payload = newString(length)
    if length > 0:
      copyMem(addr payload[0], addr reader.bufferData()[9], length)
    result = PeerMessage(id: msgPiece, blockIndex: reader.peekFrameWord(1),
      blockBegin: reader.peekFrameWord(5), blockData: move(payload))
    reader.consumeBuffered(size)
  else:
    let body = reader.readExact(size)
    result = decodeMessage(body.readBorrowed())

proc receiveStreamingFrame(peer: PeerConn, size: int): CpsFuture[bool] {.cps.} =
  try:
    while peer.reader.available < size:
      peer.publishPartial(size)
      let filled = await peer.reader.fillBuffer()
      if not filled: break
  finally:
    withSpinLock(peer.uploadLock):
      peer.partialFrame.received = 0
  return peer.reader.available >= size

proc readMessage(peer: PeerConn, frame: ReceivedFrame = nil): CpsFuture[ReceivedFrame] {.cps.} =
  # A value returned through a future would copy each PIECE again. The
  # reader owns one slot and moves the message out before the next fill.
  let current = if frame == nil: ReceivedFrame() else: frame
  current.isKeepAlive = false
  current.atEnd = false
  var msgLen: uint32
  if peer.reader.available >= 4:
    msgLen = peer.reader.peekFrameWord(0)
    peer.reader.consumeBuffered(4)
  else:
    let lenData = await peer.readFramePrefix()
    if lenData.len == 0:
      current.atEnd = true
      return current
    msgLen = readUint32BE(lenData, 0)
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
    current.isKeepAlive = true
    current.msg = keepAliveMsg()
    return current

  if msgLen > MaxMessageSize.uint32:
    raise newException(AsyncIoError, "message too large: " & $msgLen)

  # Normal PIECE and control frames need just one charge and one fill.
  let length = msgLen.int
  if length <= ReadQuantum:
    let ticket = if limited: peer.beginCharge(length, Download) else: nil
    if ticket != nil: await peer.localReadWait(ticket.waitForBudget())
    if limited and peer.state == psDisconnected:
      raise newException(AsyncIoError, "peer closed during throttled read")
    if peer.reader.available < length:
      let filling = if length in 10..(BlockSize+9) and peer.streamProgress.load(moRelaxed):
                      peer.receiveStreamingFrame(length)
                    else: peer.reader.ensureBuffered(length)
      let enough = await filling
      if not enough:
        raise newException(ConnectionClosedError, "Connection closed before receiving all data (got " &
          $peer.reader.available & " of " & $length & " bytes)")
    if ticket != nil: peer.finishCharge(Download)
    peer.trackWireDownload(4 + length)
    current.msg = peer.reader.takeFrame(length)
    return current

  # Large bitfields and extension frames must not monopolize a limiter.
  var payload = ""
  if not limited:
    payload = await peer.reader.readExact(length)
  else:
    payload = newStringOfCap(length)
    while payload.len < length:
      let amount = min(ReadQuantum, length - payload.len)
      let ticket = peer.beginCharge(amount, Download)
      if ticket != nil: await peer.localReadWait(ticket.waitForBudget())
      if peer.state == psDisconnected:
        raise newException(AsyncIoError, "peer closed during throttled read")
      let chunk = await peer.reader.readExact(amount)
      if ticket != nil: peer.finishCharge(Download)
      payload.add(chunk)
  peer.trackWireDownload(4 + length)
  current.msg = decodeMessage(payload)
  return current

proc checkDialOpen(peer: PeerConn) {.inline.} =
  # A simultaneous-open replacement retires just this dial. The shared
  # events channel stays open for the inbound winner and other peers.
  if peer.state == psDisconnected or peer.events.isClosed or peer.commands.isClosed:
    raise newException(ChannelClosed, "peer dial canceled")

proc writeHandshake(peer: PeerConn, data: string): CpsVoidFuture {.cps.} =
  # A retired dial must release its unsent greeting even while it waits
  # behind another transfer. Once writing starts a partial send is possible.
  let ticket = peer.beginCharge(data.len, Upload)
  var writable = false
  try:
    if ticket != nil: await ticket.waitForBudget()
    peer.checkDialOpen()
    if peer.stream == nil or peer.stream.closed:
      raise newException(AsyncIoError, "peer closed during handshake")
    writable = true
  finally:
    if ticket != nil:
      peer.finishCharge(Upload)
      if not writable: ticket.refund()
  await peer.stream.write(data)
  peer.trackWireUpload(data.len)

proc sendExtHandshake(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## Send BEP 10 extension handshake if peer supports it.
  if peer.peerSupportsExtensions:
    let extPayload: string = encodeExtHandshake(
      peer.extensions, peer.localMetadataSize, peer.localUtpPort, MaxQueuedUploads, ClientIdentification)
    await peer.sendMessage(extendedMsg(ExtHandshakeId, extPayload))

proc performHandshake(peer: PeerConn, retryTransport: bool = false,
                      timeoutMs: int = 15000,
                      expectedPeerId: array[20, byte] = default(array[20, byte])): CpsFuture[string] {.cps.} =
  ## Perform BitTorrent handshake. Returns "" on success, error message on failure.
  peer.connectionStep = stepHandshake
  try:
    let canUpgrade = peer.infoHashV2 != default(Hash256) and
                     peer.infoHash != peer.infoHashV2.truncated
    let hsData = encodeHandshake(peer.infoHash, peer.peerId, upgradeV2 = canUpgrade,
                                 supportDht = peer.localDhtPort > 0)
    await peer.writeHandshake(hsData)

    let respData = await withTimeout(peer.reader.readExact(HandshakeLength), timeoutMs)
    # A local download grant can wait behind many transfers. Once this
    # socket has a valid greeting, a later relay frame cannot win the
    # race. Invalid greetings are still charged before reporting an error.
    let received = epochTime()
    var hs: Handshake
    var malformed = ""
    try:
      hs = decodeHandshake(respData)
    except PeerHandshakeError as err:
      malformed = err.msg
    let useV2 = peer.infoHashV2 != default(Hash256) and hs.infoHash == peer.infoHashV2.truncated
    let matches = hs.infoHash == peer.infoHash or useV2
    if malformed.len == 0 and matches and hs.peerId != peer.peerId:
      peer.handshakeAt = received
    await peer.bandwidthLimiter.consume(HandshakeLength, Download)
    peer.checkDialOpen()
    peer.trackWireDownload(HandshakeLength)
    if malformed.len > 0: raise newException(PeerHandshakeError, malformed)
    if not matches: return "info hash mismatch"
    if peer.transport == ptWebRtc and hs.peerId != expectedPeerId:
      return "WebTorrent peer ID differs from tracker signaling"
    peer.usingV2 = useV2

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
  let slot = ReceivedFrame()
  while peer.state == psActive:
    # readWaited also tracks inbox stalls. Only grants for the frame being
    # decoded can contribute between here and the next emitEvent.
    let beforeFrame = peer.readWaited
    let readResult = await peer.readMessage(slot)
    if readResult.atEnd:
      if peer.state == psActive and peer.closeReason.len == 0 and
          not peer.closedByPolicy and not peer.slotRotated:
        peer.closeReason = "Peer ended the connection"
      break
    peer.lastActivity = peer.requestClock(epochTime())

    if readResult.isKeepAlive: continue

    var msg: PeerMessage = move(readResult.msg)
    if not peer.peerSupportsFastExt and msg.id in
        {msgHaveAll, msgHaveNone, msgSuggestPiece, msgRejectRequest, msgAllowedFast}:
      raise newException(AsyncIoError, "Fast extension message without negotiation")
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
                                     blockReceivedAt: peer.lastPieceTime,
                                     blockBudgetWait: peer.readWaited - beforeFrame,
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
        if peer.transport != ptWebRtc:
          peer.remoteListenPort = peer.extensions.remoteListenPort
        await peer.emitEvent(PeerEvent(kind: pekExtHandshake,
                                       extRegistry: peer.extensions))
      else:
        let extName: string = peer.extensions.lookupLocalName(msg.extId)
        if extName.len > 0:
          var hpReceivedAt = 0.0
          var hpLocalId: ExtensionId
          if extName == UtHolepunchName:
            # A later handshake can reach the reader before this event
            # is consumed. It cannot retroactively authorize a CONNECT.
            if not peer.peerSupportsExtensions or not peer.extensions.supportsExtension(extName):
              continue
            hpReceivedAt = epochTime()
            hpLocalId = msg.extId
          # A subsequent partial handshake may be decoded before the
          # client has handled this message. Preserve wire ordering.
          if extName == ExtUploadOnly and msg.extPayload.len == 1:
            peer.extensions.uploadOnly = msg.extPayload[0] != '\0'
          if extName == ExtShareMode and msg.extPayload.len == 1:
            peer.extensions.shareMode = msg.extPayload[0] != '\0'
          await peer.emitEvent(PeerEvent(kind: pekExtMessage,
                                         extName: extName,
                                         hpReceivedAt: hpReceivedAt,
                                         hpLocalId: hpLocalId,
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

const
  MaxControlFrameBytes = 17
  MaxControlBytes = MaxControlFrames * MaxControlFrameBytes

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
  if not first.smallControl: return
  # Reserve at most 10 ms of the tighter upload limit in a single batch.
  # If even two requests would exceed it, keep the individual write path.
  let rate = peer.bandwidthLimiter.effectiveRate(Upload)
  let limit = if rate > 0: min(MaxControlBytes.float, rate / 100).int else: MaxControlBytes
  if limit < 2 * MaxControlFrameBytes: return
  for i in 1 ..< MaxControlFrames:
    var next = peer.commands.tryRecv()
    if next.isNone: break
    if not next.unsafeGet.smallControl or
        (limit < MaxControlBytes and result.len + next.unsafeGet.wireSize > limit):
      pending = move(next)
      break
    if i == 1:
      result = newStringOfCap(limit)
      result.appendMessage(first)
    result.appendMessage(next.unsafeGet)
  if result.len == 0: result = encodeMessage(first)

proc takePending(pending: var Option[PeerMessage]): PeerMessage =
  result = move(pending.get)
  pending.reset()

proc collectRequests(peer: PeerConn, uploads: var Deque[PeerMessage],
                     pending: var Option[PeerMessage]): string =
  # A capped stream can spend minutes draining its upload slots. Let one
  # short burst of download requests and cancels pass queued PIECEs. HAVE
  # often precedes a refill. Keep its position relative to those requests.
  # Interest changes, handshakes and other protocol frames stay barriers.
  if pending.isSome: return
  var frames = 0
  while frames < MaxControlFrames and uploads.len < MaxQueuedUploads:
    var next = peer.commands.tryRecv()
    if next.isNone: break
    case next.unsafeGet.id
    of msgPiece:
      # Move the payload, keeping its original slot, budget and position
      # relative to every other upload until sendMessage checks for CANCEL.
      uploads.addLast(move(next.get))
    of msgHave, msgRequest, msgCancel:
      if frames == 0: result = newStringOfCap(MaxControlFrames * 17)
      result.appendMessage(next.unsafeGet)
      inc frames
    else:
      pending = move(next)
      break

proc collectUploads(peer: PeerConn, first: PeerMessage, uploads: var Deque[PeerMessage],
                    pending: var Option[PeerMessage], payload: var int): string =
  # Only consecutive, already available PIECEs. Never wait for more data
  # or cross another command, even a keep-alive. A cap change or a CANCEL
  # during lookahead leaves the original commands in FIFO order.
  while pending.isNone and uploads.len < MaxUploadFrames - 1:
    var next = peer.commands.tryRecv()
    if next.isNone: break
    if next.unsafeGet.id != msgPiece:
      pending = move(next)
      break
    uploads.addLast(move(next.get))
  if uploads.len == 0 or peer.bandwidthLimiter.isLimited(Upload): return
  var frames = 0
  var size = 0
  withSpinLock(peer.uploadLock):
    let limit = min(min(uploads.len + 1, MaxUploadFrames), peer.uploads.len)
    while frames < limit:
      let slot = peer.uploads[frames]
      if slot.cancelled or size + slot.length.int > MaxUploadPayload: break
      size += slot.length.int
      inc frames
    if frames < 2: return
    for i in 0 ..< frames:
      peer.writingBlocks[i] = peer.uploads.popFirst()
    peer.writingCount = frames
    # Keep the entire batch charged until completion or disconnect.
    # Slow readers cannot each add a free 64 KiB to the torrent budget.
    peer.batchCredit = size
  payload = size
  result = newStringOfCap(size + 13 * frames)
  result.appendMessage(first)
  for i in 1 ..< frames:
    result.appendMessage(uploads.peekFirst())
    discard uploads.popFirst()

proc takeBuffered(peer: PeerConn, msg: var PeerMessage): bool {.inline.} =
  # A buffered command can transfer its payload directly. Awaiting a recv
  # future copies the payload to preserve it for other readers.
  var item = peer.commands.tryRecv()
  if item.isNone: return false
  msg = move(item.get)
  true

proc writeLoop(peer: PeerConn): CpsVoidFuture {.cps.} =
  ## One stream writer. Preserve the order of both directions' requests.
  var pending: Option[PeerMessage]
  var uploads: Deque[PeerMessage]
  while peer.state == psActive:
    var msg: PeerMessage
    if uploads.len > 0:
      msg = uploads.popFirst()
    elif pending.isSome:
      msg = takePending(pending)
    else:
      if not peer.takeBuffered(msg):
        try:
          msg = await peer.commands.recv()
        except ChannelClosed:
          break
      # On the single-threaded executor a channel handoff can run the
      # writer inline, before the producer enqueues the rest of the batch.
      # Yield once only for a known burst with no buffered successor.
      if msg.id == msgHave and msg.startsHaveBatch and peer.commands.isEmpty:
        await cpsYield()
    if peer.state != psActive:
      break
    var payload = 0
    let burst: string =
      if msg.id != msgPiece: peer.collectControls(msg, pending)
      elif peer.bandwidthLimiter.isLimited(Upload): peer.collectRequests(uploads, pending)
      # uTP already splits writes into small datagrams. Keep the next
      # block cancellable while a congested uTP window drains.
      elif peer.transport == ptUtp: ""
      else: peer.collectUploads(msg, uploads, pending, payload)
    if payload > 0:
      var complete = false
      peer.writingPayload.store(true, moRelaxed)
      try:
        peer.checkWritable()
        await peer.stream.write(burst)
        complete = true
      finally:
        peer.finishUpload(complete)
        peer.writingPayload.store(false, moRelaxed)
      peer.trackWireUpload(burst.len)
      peer.accountUpload(payload)
      continue
    if burst.len > 0:
      # Fixed-size controls need no separate sendMessage coroutine. The
      # user may have enabled a limit while we were collecting frames.
      let ticket = peer.beginCharge(burst.len, Upload)
      if ticket != nil:
        await ticket.waitForBudget()
        peer.finishCharge(Upload)
      peer.checkWritable()
      await peer.stream.write(burst)
      peer.trackWireUpload(burst.len)
    # Never take another burst before servicing the head upload.
    if burst.len == 0 or (msg.id == msgPiece and peer.state == psActive):
      await peer.sendMessage(move(msg))

proc heartbeatSignal(peer: PeerConn): CpsVoidFuture =
  result = newCpsVoidFuture()
  result.ensureShared()
  withSpinLock(peer.uploadLock):
    if peer.state == psActive: peer.stopHeartbeat = result
    else: result = nil

proc keepAliveLoop(peer: PeerConn, intervalMs: int = KeepAliveIntervalMs): CpsVoidFuture {.cps.} =
  ## Keep one stream writer even if a large frame is partially written.
  let stop = peer.heartbeatSignal()
  while stop != nil and peer.state == psActive:
    await sleepOrSignal(intervalMs, stop)
    if peer.state != psActive:
      break
    let now = epochTime()
    let idle = peer.requestClock(now) - peer.lastActivity
    if idle > PeerTimeoutMs.float / 1000.0 and
        now - peer.lastSentBlockAt > PeerTimeoutMs.float / 1000.0:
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

proc yieldedToIncoming*(peer: PeerConn): bool =
  ## True only after uTP selected an inbound stream in a simultaneous open.
  withSpinLock(peer.uploadLock):
    result = peer.yieldedUtp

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

proc finishUtpDial(peer: PeerConn, dial: CpsFuture[UtpStream]): CpsFuture[bool] {.cps.} =
  try:
    let utpStream: UtpStream = await dial
    peer.stream = utpStream.AsyncStream
    peer.transport = ptUtp
  except CatchableError as err:
    if err of UtpIncomingWins and (peer.duringRendezvous or peer.source == srcHolepunch):
      # The matching inbound uTP stream is already being accepted. Starting
      # a TCP fallback here could take its slot before the listener runs.
      withSpinLock(peer.uploadLock):
        peer.yieldedUtp = true
      peer.clearDial(dial)
      raise err
    peer.clearDial(dial)
    if dial.isCancelled:
      raise newException(ChannelClosed, "peer dial canceled")
    # An explicit BEP 55 dial has no TCP fallback to report. Preserve the
    # specific failure for the inspector instead of hiding it behind a
    # generic hole-punch error.
    if peer.source == srcHolepunch: raise err
    return false
  peer.clearDial(dial)
  return true

proc discardDial[T](dial: CpsFuture[T]) =
  # Completion can beat cancellation, including an in-progress handoff
  # on another worker. Dispose its stream even if the callback runs late.
  dial.cancel()
  if dial.isCancelled: return
  dial.addCallback(proc() =
    if dial.hasError or dial.isCancelled: return
    try:
      let stream = dial.read()
      when T is UtpStream: stream.abort()
      else: stream.close()
    except CatchableError: discard
  )

proc raceStartupTcp(peer: PeerConn, udp: CpsFuture[UtpStream]): CpsVoidFuture {.cps.} =
  # One peer slot and one BitTorrent handshake. Never let a quick TCP
  # refusal defeat a slow uTP success, or vice versa.
  peer.checkDialOpen()
  let tcp = peer.route.routedTcpConnect(peer.ip, peer.port.int)
  peer.trackDial(tcp)
  var tookTcp = false
  var tookUtp = false
  try:
    let deadline = withTimeout(tcp, 5000)
    await waitAllOrSignal([udp], 5000, waitAll([deadline]))
    if udp.finished or not deadline.finished or deadline.hasError or
        peer.duringRendezvous or peer.matchedConnect:
      tookUtp = await peer.finishUtpDial(udp)
    if not tookUtp:
      peer.connectionStep = stepTcpConnect
      let stream = await deadline
      peer.stream = stream.AsyncStream
      peer.transport = ptTcp
      tookTcp = true
  finally:
    peer.clearDial(tcp)
    peer.clearDial(udp)
    if not tookUtp: discardDial(udp)
    if not tookTcp: discardDial(tcp)

proc tryUtpConnect(peer: PeerConn, startup = false): CpsFuture[bool] {.cps.} =
  peer.checkDialOpen()
  peer.connectionStep = stepUtpConnect
  let dial = utpConnect(peer.utpManager, peer.ip, peer.port.int, peer.utpConnectTimeoutMs,
                        preferIncoming = peer.source == srcHolepunch)
  peer.trackDial(dial)
  if startup and not dial.finished:
    await waitAllOrTimeout([dial], StartupUtpLeadMs)
    if not dial.finished and not peer.duringRendezvous and not peer.matchedConnect:
      await peer.raceStartupTcp(dial)
      return true
  return await peer.finishUtpDial(dial)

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
      connected = await tryUtpConnect(peer, peer.startupRace)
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
    if not peer.yieldedToIncoming:
      await peer.emitEvent(PeerEvent(kind: pekError, errMsg: e.msg))

  peer.closeStream()
  await peer.emitEvent(PeerEvent(kind: pekDisconnected))

proc runWebTorrent*(peer: PeerConn, stream: AsyncStream,
                    expectedPeerId: array[20, byte]): CpsVoidFuture {.cps.} =
  ## Both WebTorrent roles can greet immediately. The data channel has
  ## already authenticated the DTLS fingerprint and provides encryption.
  ## Never redial its ephemeral ICE endpoint over TCP or uTP.
  try:
    peer.stream = stream
    peer.checkDialOpen()
    peer.transport = ptWebRtc
    peer.reader = newBufferedReader(stream, ReadQuantum)
    peer.state = psHandshaking
    let reason = await peer.performHandshake(expectedPeerId = expectedPeerId)
    if reason.len > 0: raise newException(AsyncIoError, reason)
    peer.checkDialOpen()
    await peer.emitEvent(PeerEvent(kind: pekConnected))
    await raceCancel(readLoop(peer), writeLoop(peer), keepAliveLoop(peer))
  except CatchableError as err:
    peer.closeStream()
    await peer.emitEvent(PeerEvent(kind: pekError, errMsg: err.msg))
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
        var routes: seq[array[20, byte]]
        if peer.requireIntroduction:
          for intro in peer.pendingIntroductions: routes.add(intro.swarm)
        else:
          routes.add(peer.infoHash)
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
    let received = epochTime()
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
    if peer.requireIntroduction:
      var authorized = false
      for intro in peer.pendingIntroductions:
        if intro.swarm == hs.infoHash and intro.via.key.len > 0: authorized = true
      if not authorized:
        raise newException(AsyncIoError, "No relay introduction for this swarm")
    peer.usingV2 = requestedV2 or (hasV2 and hs.supportsUpgrade)
    peer.handshakeAt = received

    peer.remotePeerId = hs.peerId
    peer.peerSupportsExtensions = hs.supportsExtensions
    peer.peerSupportsDht = hs.supportsDht
    peer.peerSupportsFastExt = (hs.reserved[7] and 0x04) != 0

    let responseHash = if peer.usingV2: peer.infoHashV2.truncated else: hs.infoHash
    peer.handshakeHash = hs.infoHash
    peer.infoHash = responseHash
    let hsData = encodeHandshake(responseHash, peer.peerId, supportDht = peer.localDhtPort > 0)
    await peer.writeHandshake(hsData)
    peer.checkDialOpen()
    peer.connectionStep = stepExtensions
    await peer.sendExtHandshake()

    peer.checkDialOpen()
    await peer.emitEvent(PeerEvent(kind: pekHandshake,
                                   hsInfoHash: hs.infoHash, hsPeerId: hs.peerId,
                                   supportsExtensions: hs.supportsExtensions,
                                   supportsFastExt: peer.peerSupportsFastExt))
    peer.checkDialOpen()
    # A full client inbox can delay this transition. Until the greeting
    # has been delivered the inbound stream is still handshaking.
    peer.state = psActive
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

proc sendPieceBlock*(peer: PeerConn, index, begin: uint32, data: sink string,
                     requestedAt = 0.0): CpsVoidFuture =
  ## Enqueue a payload without letting a slow peer block the client event loop.
  let length = data.len.uint32
  if data.len > 0 and data.len <= MaxBlockSize and peer.reserveUpload(index, begin, length, requestedAt):
    if not peer.commands.trySend(PeerMessage(id: msgPiece, blockIndex: index,
                                           blockBegin: begin, blockData: move(data))):
      # The unbounded command channel can only fail when disconnected.
      peer.stopPeerWork()
  elif peer.peerSupportsFastExt:
    discard peer.commands.trySend(rejectRequestMsg(index, begin, length))
  cachedCompletedVoidFuture()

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
