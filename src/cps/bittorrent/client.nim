## BitTorrent client orchestrator.
##
## Manages tracker communication, peer connections, piece downloading,
## and disk I/O. This is the top-level API for the BitTorrent client.
##
## The following distribution policies are independent and off by default.
## * Super-seeding starts on connections made after full verification.
##   Each recipient waits for a second peer to report its offered piece,
##   so a single downloader may stall. Use it for initial distribution.
## * Share mode acquires one rare, selected piece with sufficient peer demand
##   and earns further pieces through uploaded bytes. It bypasses web seeds,
##   racing and playback order, and does not guarantee a complete download.
## * Tracker exchange negotiates BEP 28 only on confirmed public torrents.
##   Peer suggestions stay in memory, require public routes and a successful
##   announce before forwarding. Explicit tracker lists disallow additions.

import std/[tables, sets, times, os, nativesockets, strutils, math, atomics, deques]
import std/heapqueue
from std/lists import DoublyLinkedList, DoublyLinkedNode, add, remove, newDoublyLinkedNode
import std/monotimes
from std/options import isSome, unsafeGet, get
from std/algorithm import lowerBound, rotateLeft, sort
from std/sequtils import keepItIf, delete
from std/posix import InAddr, inet_pton, IPV6_V6ONLY, setsockopt
import cps/private/spinlock
import cps/runtime
import cps/transform
import cps/eventloop
import cps/mt/mtruntime
import cps/io/streams
import cps/io/tcp
import cps/io/udp
import cps/io/dns
import cps/io/timeouts
import cps/io/nat
import cps/concurrency/channels
import cps/concurrency/sync
import bencode
import metainfo
import tracker
import tracker_exchange
export normalizedTrackerUrl
import peer_protocol
import pieces
import peer
export PeerSchedulingStats, PeerTrackerExchangeStats
import storage
import utp_stream
import extensions
import metadata
import magnet_fetch
import magnet_sources
when defined(cpsWebTorrent):
  import std/uri as web_uri
  import cps/http/client/webrtc as rtc_client
  import cps/http/server/webrtc as rtc_server
  import ./[webtorrent, websocket_tracker]
import hash_exchange
import pex
import peerid
import dht
import dht_cache
import holepunch
export HolepunchExchange
import fast_extension
import webseed
import lsd
import utils
import mse
import peer_priority
import peer_filter
export peer_filter
import peer_cache
import ratelimit
import network_route
import private/datagram_bind
export network_route

const MaxUploadSlots* = 64  ## Per-torrent bound, independent of download requests

include "./private/disk.nim.inc"

template btDebug(args: varargs[string, `$`]) =
  ## Debug logging for BitTorrent client. No-op unless compiled with -d:btDebug.
  when defined(btDebug):
    var msg = ""
    for a in args:
      msg.add(a)
    stderr.writeLine(msg)
    stderr.flushFile()

# Bounded raw datagrams for reactor → CPS message handoff.
type
  DatagramRecvNode = object
    next: ptr DatagramRecvNode
    dataLen: int
    srcAddr: Sockaddr_storage
    addrLen: SockLen

  DatagramInbox = object
    head: Atomic[pointer]
    count: Atomic[int]
    limit: int
    ready: AsyncEvent

const
  MaxDiscoveryDatagram = 1500
  DhtInboxLimit = 128
  DhtBatchSize = 32
  DhtConcurrentRounds = 4
  # Reserve room for ordinary peer discovery, previews and maintenance
  # even when an index is chasing many unrelated hashes.
  DhtMetadataRounds = DhtConcurrentRounds div 2
  DhtBucketRefreshSec = BucketRefreshInterval.float
  DhtRecentLimit = 4096
  LsdInboxLimit = 16
  LsdDispatcherLimit = 128
  # 512 normal 16 KiB block replies buffer 8 MiB of payload per torrent.
  # On a slow commit each peer can park one more frame before it stops reading.
  PeerEventCapacity = 512
  MaxAllowedFastPieces = 256
  RequestRetrySec = 5.0
  MetadataRequestLimit = 16
  MetadataPerPeer = 4
  MetadataTimeoutSec = 10.0
  MetadataAlternateSec = 1.25
  MetadataAlternateLimit = 4  # At most 64 KiB of extra requests per magnet.
  # Include the in-flight hash in both bounds. Big pieces fall back to the
  # ordinary commit path instead of retaining multiple large buffers.
  MaxOptimisticPieces = 4
  MaxEndgameBackups = 16
  RescueQueueSeconds = 0.35
  SlowQueueSeconds = 1.0
  MaxOptimisticBytes = 16 * 1024 * 1024
  SampleHintLimit = 8
  SampleSpacing = 32  # At most one extra request per 32 useful requests
  MaxSampleBlocks = 8
  MaxSampleSpacing = 256
  DefaultPlaybackRate = 1024 * 1024'i64
  MaxPeers* = 200              ## Maximum simultaneous active peer connections
  MinPeers* = 20              ## Try to maintain at least this many peers
  MaxHalfOpen* = 50           ## Maximum concurrent connection attempts
  MaxPerIp* = 1               ## Max connections to the same IP (prevent DHT spam)
  ReannounceIntervalMs* = 20000  ## Initial retry delay after tracker failure
  UnchokeIntervalMs* = 10000    ## Normal upload ranking and rotation interval
  UploadProbeMs = 1000          # Batch new demand before reconsidering upload slots
  ReciprocalCooldownSec = 5.0  # Bound extra ranking rounds on busy downloads
  MaxUnchokedPeers* = 4        ## Classic count and automatic starting point
  OptimisticUnchokeSec = 30.0
  StaleRequestTimeoutSec* = 30.0  ## Reclaim requests from peers silent for >30s
  SilentTurnLimit = 2'u8
  StallDrainWindow = initDuration(seconds = 45)  # Timeout plus refresh and UI scheduling slack.
  UtpReconnectCooldownSec* = 300.0  ## 5-minute cooldown between uTP reconnect attempts per peer
  MaxPendingPeers* = 200          ## Maximum queued peers waiting to connect
  PeerBackoffSec* = 60.0          ## Backoff for peers that failed (connect or handshake)

type
  OptimisticCandidate = ref object
    pieceIndex: int
    expected: PieceCheck
    data: string
    abandoned: bool  ## Owning executor only. Worker reads the immutable data and hash.

  ClientState* = enum
    csIdle
    csStarting
    csDownloading
    csSeeding
    csStopping
    csStopped

  SwarmRoute = enum
    srPrimary, srAlternate

  PexTransportReports = object
    direct: uint8
    sources: seq[tuple[via: string, flags: uint8]]

  PexRoster = ref object
    swarm: SwarmRoute
    entries: Table[CompactPeer, uint8]

  PexHistory = object
    roster: PexRoster          # Shared across recipients once caught up.
    excluded: CompactPeer      # Never advertise a recipient to itself.
    nextSend: MonoTime         # Cooldown starts only on a queued message.

  PeerRoute = object
    swarm: SwarmRoute
    source: PeerSource
    flags: uint8

  UtpReconnectSnapshot* = object
    ## Transferable peer state saved before uTP reconnection.
    ## Restored on successful reconnect to avoid re-exchanging
    ## bitfield, extensions, and interest state.
    peerBitfield*: seq[byte]
    pendingHaveAll: bool
    extensions*: ExtensionRegistry
    remotePeerId*: array[20, byte]
    peerInterested*: bool
    amInterested*: bool
    peerUploadOnly*: bool
    isSuperSeeder*: bool
    source*: PeerSource
    bytesDownloaded*: int64
    bytesUploaded*: int64
    connectedAt*: float
    priority*: uint32
    pexFlags*: uint8
    swarm: SwarmRoute

  DownloadDestinations* = ref object
    ## Active download folders for clients sharing one CPS executor.
    roots: seq[string]

  DownloadReservation* = ref object
    ## An executor-owned claim on a payload directory during transfer or relocation.
    registry: DownloadDestinations
    key: string

  DhtFeatures* = object
    ## Optional protocol restrictions for one DHT service. Zero enables
    ## all supported extensions. Read-only mode still suppresses all replies.
    disableScrape*: bool         ## BEP 33 scrape filters and seed flags, in both directions.
    disableItems*: bool          ## BEP 44 item storage, retrieval and publication.
    disableSampleReplies*: bool  ## BEP 51 replies only. Explicit outbound sampling stays available.

  DhtHealth* = object
    ## Local DHT activity. The response timestamp is Unix time, zero until confirmed.
    nodes4*, nodes6*, pending*, storedItems*, storedSwarms*: int
    bootstrapAttempts*, bootstrapFailures*: int
    recentContacts*: int  ## Distinct confirmed endpoints in the last 15 min, up to 4096.
    sampleReplies*, sampleFailures*: int  ## Completed BEP 51 requests, including valid empty replies.
    readOnly*, ready*: bool
    lastResponse*: float

  DhtPortHint = object
    node: DhtNode
    peer: PeerConn
    stopped: CpsVoidFuture

  DhtSampleCall = ref object
    owner, cancel, drained: CpsVoidFuture
    referrals: seq[CompactNodeInfo]

  DhtSampleLease* = ref object
    ## An explicit subscription for occasional BEP 51 samples on the
    ## service's CPS executor. Close it when discovery is no longer wanted.
    service: DhtService
    stopped, released: CpsVoidFuture
    joined: CpsFuture[bool]
    recent: Deque[tuple[hash: NodeId, at: MonoTime]]
    recentHashes: HashSet[NodeId]
    remainder: Deque[NodeId]  ## Unconsumed hashes from at most one network reply.
    remainderAt: MonoTime
    referrals: seq[DhtNode]  ## Unconfirmed, lease-local, never exported or saved.
    preferReferral: bool

  DhtService* = ref object
    ## One routing identity and UDP socket per group on a CPS executor.
    ## Torrent hashes and peer selection stay with the individual clients.
    statePath, bindAddress: string
    route: NetworkRoute
    bootstrapNodes: seq[DhtNode]
    dhtNodeId: NodeId
    dhtRoutingTable, dhtRoutingTable6: RoutingTable
    dhtSock: UdpSocket
    dhtPendingQueries: Table[string, CpsFuture[DhtMessage]]
    dhtTransIdCounter: uint32
    dhtSecret, dhtPrevSecret: string
    dhtPeerStore: DhtPeerStore
    dhtItems: DhtItemStore
    recentOrder: DoublyLinkedList[DhtNode]
    recentByEndpoint: Table[string, DoublyLinkedNode[DhtNode]]
    sampleReplies, sampleFailures: int
    sampleCooldown: Table[string, float]
    samplePruneAt: float
    sampleCall: DhtSampleCall
    sampleRefill: CpsVoidFuture  ## Owner of an exhausted sampling lease, consumed by maintenance.
    nextSample: MonoTime
    preferSample6: bool
    portCooldown: Table[string, float]
    portHints: AsyncChannel[DhtPortHint]
    portWorker: CpsVoidFuture
    boundPort: uint16
    readOnly: bool
    features: DhtFeatures
    bootstrapAttempts, bootstrapFailures: int
    bootstrapped: bool
    lastResponse, lastCrossProbe: float
    dhtSpinLock: SpinLock
    inbox: ref DatagramInbox
    lifecycle, persistence: AsyncMutex
    slots, metadataSlots: AsyncSemaphore
    stopSignal, ready, receiver, maintenance, idle: CpsVoidFuture
    subscribers: seq[CpsVoidFuture]
    closed, loaded: bool
    publicIp: string
    revision, savedRevision: uint64
    saveError*: string              ## Last cache failure, cleared by a successful save

  UploadSlotPolicy* = enum
    uspReciprocal   ## Reward recent downloads while downloading, uploads when seeding
    uspRoundRobin   ## Favor interested peers least recently given a regular slot
    uspFastest      ## Favor peers receiving the most payload from us

  UploadControl = object
    target, baselineSlots, baselineSending, lastSending, settle, backoff, quiet: int
    lastSample, baselineRate, lastRate, lastLimit: float
    lastUploaded: int64
    seeding, narrowing, stalledProbe: bool

  UploadSchedulingStats* = object
    ## Last completed decision for this torrent. Counts cover eligible
    ## interested peers before the decision. Grants include the optimistic
    ## recipient. Deferred peers are waiting for queue space. Payload also
    ## includes completed uploads to peers that have since left.
    interested*, granted*, sending*, pending*, idle*: int
    waiting*, untried*, returning*, deferred*: int
    payloadBytes*: int64
    intervalSeconds*: float
    rateLimited*, queuePressure*: bool
    target*, chokes*, unchokes*: int
    probing*: bool

  ClientConfig* = object
    route*: NetworkRoute
    downloadDir*: string
    metadataOnly*: bool         ## Publish verified metainfo and stop before opening storage
    publicTrackersOnly*: bool   ## Require public tracker endpoints for unconfirmed inputs.
    disableMagnetSources*: bool ## Skip automatic public HTTPS xs lookups, retaining BEP 9.
    enableWebTorrent*: bool     ## WebSocket tracker signaling and WebRTC DataChannels
    webTorrentIceServers*: seq[string] ## STUN URIs used only for active WebTorrent trackers.
    allowLocalWebTorrent*: bool ## Explicit local WS trackers for isolated loopback swarms.
    allowLocalMagnetPeers*: bool ## Permit explicit x.pe peers on loopback or LANs
    disableMagnetPeers*: bool   ## BEP 9: ignore x.pe hints, including hostnames
    disableHttpSeeds*: bool     ## BEP 17: ignore httpseeds scripts
    disableUrlSeeds*: bool      ## BEP 19: ignore url-list mirrors
    disableTrackerIpHints*: bool ## BEP 24: ignore tracker-reported external IPs
    disableTrackerUrlData*: bool ## BEP 41: skip UDP trackers requiring a path or query
    resumeDir*: string          ## Optional private checkpoint folder. Empty always hashes on startup.
    expectedVolumeId*: string   ## Saved storageVolumeId for a macOS /Volumes download
    seedSource*: SeedSourceKind ## Verify and share originals read-only, or use ordinary download storage
    fileCacheBudget*: FileCacheBudget ## Optional process-wide limit for cached payload handles, shared by reference
    sharedDestinations*: DownloadDestinations  ## Optional group for excluding overlapping writers
    listenPort*: uint16
    maxPeers*: int
    peerFilter*: PeerIpFilter    ## Immutable, optional local peer blocklist
    peerLocations*: PeerLocations ## Optional local country and provider table
    peerBans: HashSet[string]
    uploadPolicy*: UploadSlotPolicy ## Regular upload slots. Keep one optimistic slot in all modes.
    uploadSlots*: int          ## 0 = adaptive. 1..MaxUploadSlots = fixed per torrent.
    uploadBandwidth*: int      ## Total upload bandwidth in bytes/sec (0 = auto-detect)
    downloadBandwidth*: int    ## Total download bandwidth in bytes/sec (0 = auto-detect)
    bandwidthPercent*: int     ## Percentage of bandwidth to use (1-100, default 80)
    enableDht*: bool
    enablePex*: bool
    enableLsd*: bool
    enableUtp*: bool
    enableWebSeed*: bool
    enableTrackerScrape*: bool
    enableTrackerExchange*: bool ## BEP 28. Only after verifying public torrent metadata.
    superSeeding*: bool          ## BEP 16. Offer one piece per peer when fully verified.
    shareMode*: bool             ## Acquire rare pieces only when there is upload demand.
    shareModeTarget*: int        ## Target upload ratio. Zero uses 3, minimum 2.
    shareModeDownloaded*, shareModeUploaded*: int64 ## Prior payload counts when resuming.
    overrideTrackers*: bool      ## Replace public metainfo trackers, even with an empty list.
    trackerTiers*: seq[seq[string]] ## Ordered tracker tiers used when overrideTrackers is set.
    enableHolepunch*: bool
    encryptionMode*: EncryptionMode
    disableIncomingPeers*: bool      ## No TCP listener. Incoming uTP requires a matching BEP 55 CONNECT.
    sharedListener*: TcpListener    ## Shared TCP listener (nil = create own unless disabled)
    sharedUtpMgr*: UtpManager       ## Shared uTP manager (nil = create own)
    sharedLsdSock*: UdpSocket       ## Borrow LsdDispatcher.socket or use nil for a dedicated receiver
    sharedLsd*: LsdDispatcher       ## Index active hashes and batch announcements across transfers
    sharedNatMgr*: NatManager       ## Shared NAT manager (nil = create own)
    sharedDht*: DhtService          ## Optional shared routing and UDP transport
    dhtReadOnly*: bool             ## Standalone lookup-only DHT. A shared service owns its mode.
    dhtFeatures*: DhtFeatures      ## Standalone DHT restrictions. A shared service owns its features.
    enableRacing*: bool              ## Enable block racing (request from multiple peers)
    maxRacersPerBlock*: int          ## Max concurrent requesters per block (default 3)
    raceSlowPeerSec*: float          ## Race blocks from peers silent > N seconds (default 5.0)
    enableDiskPipeline*: bool     ## Hash in parallel with serialized payload I/O
    diskQueueBytes*: int          ## Includes active writes. Allow at least one piece.
    partialBytes*: int            ## Active multi-block budget. Zero or negative uses 32 MiB.
                                  ## Also retain half for idle work, at least one piece in
                                  ## each pool, plus one slot shared by seeks and large pieces.
    diskHashWorkers*: int         ## Concurrent hash jobs on the blocking pool (1..8)
    sharedDisk*: DiskResources    ## Optional session cache and FIFO limits. Enables the disk pipeline.
    peerCacheDir*: string         ## Optional private directory for public-swarm contacts. Empty disables it.
    enableOptimisticVerification*: bool  ## Queue agreed pieces for background hashing
    optimisticMinAgreePeers*: int        ## Min total peers that must agree (default 2)
    optimisticMinAgreeBlocks*: int       ## Min absolute number of agreed blocks needed (default 3)

  SeedDialKind = enum sdkExplore, sdkReferral, sdkSeed
  SeedExploration = object
    probes: int  ## Unclassified dials since the last new interested peer.
    last: MonoTime
  PexProbe = enum prNone, prBacklog, prSample

  PendingPeer = object
    ip, key: string
    port: uint16
    source: PeerSource
    pexFlags: uint8
    downloaderHint: bool # Explicit non-seed report, independent of the authorizing source.
    recentReferral: bool # Small PEX delta, including one without added.f.
    roster: PexProbe # A newly advertised, unclassified list behind a backlog.
    swarm: SwarmRoute
    tcpOnly: bool # Restore a previously working TCP route after a failed uTP upgrade.
    priority: uint32
    order: uint64

  TrackerExchangeActivity* = object
    ## A fixed explanation, with no raw messages or rejected URLs.
    time*: float                       ## Unix seconds
    action*: string                    ## sent, received, accepted, rejected, announced, failed
    peer*, url*, reason*: string       ## Only eligible, public additions can have a URL
    count*: int                        ## Number of URLs, zero if undecodable

  TrackerExchangeStats* = object
    ## Totals for this client session and current connection/list gauges.
    enabled*, available*: bool
    advertisedPeers*, negotiatedPeers*: int
    shareableUrls*, activeUrls*, successfulUrls*: int
    messagesSent*, messagesReceived*, invalidMessages*: int
    urlsSent*, urlsReceived*, urlsAccepted*, urlsRejected*: int
    lastActivity*: float               ## Unix seconds, zero until the first event
    lastPeer*: string
    recent*: seq[TrackerExchangeActivity]  ## Newest first

  TrackerExchangeLog = ref object
    totals: TrackerExchangeStats
    recent: Deque[TrackerExchangeActivity]
    # Keep retired suggestions in the bounded ledger. A repeated URL must
    # not reset its failure budget or free room for unlimited new probes.
    sources: Table[string, tuple[peer: string, verified: bool]]

  TrackerRuntime* = object
    url*: string
    status*: string        ## working | updating | error | disabled
    seeders*: int
    leechers*: int
    completed*: int
    lastAnnounce*: float
    nextAnnounce*: float
    lastScrape*: float
    nextScrape*: float
    errorText*: string
    scrapeError*: string   ## Last scrape failure, independent of announce status
    externalIp*: string    ## Last address reported by this tracker (BEP 24)
    announced: bool        ## Tracker accepted a started announce
    completionSent: bool
    trackerId: string
    seedersAnnouncedAt, leechersAnnouncedAt: float
    infoHash: array[20, byte]
    exchanged, exhausted: bool

  TrackerRoute = ref object
    url: string
    swarm: SwarmRoute
    exchanged, forced: bool
    awaitingOffer: bool
    interrupted, delay, announce, scrape, closing, queued: CpsVoidFuture

  TrackerGroup = ref object
    changed: AsyncEvent
    task: CpsVoidFuture
    routes: array[SwarmRoute, Table[string, TrackerRoute]]
    announcing, scraping: bool
    announceSlots, scrapeSlots: AsyncSemaphore
    announceTurns: array[bool, AsyncSemaphore]
    ipv6: string
    urls: seq[string]
    scrapeDelay, privateIndex, privateAttempts: int
    switchPrivate: bool
    privateMinimums: Table[string, tuple[received: MonoTime, seconds: int]]

  MetadataSource = ref object
    key: string
    extensionId: ExtensionId
    size, inFlight: int
    retryAt: float
    contributed: bool

  MetadataRequest = object
    source, alternate: MetadataSource
    piece: int
    sentAt, alternateAt: float

  MetadataWindow = ref object
    sources: seq[MetadataSource]
    pending: seq[MetadataRequest]
    probeRetry: CpsVoidFuture  # Resume a deferred index lookup on reject or disconnect.
    alternatesSent, alternatesActive: int
    wakeAt: float
    nextSource, nextPiece: int
    isolate: bool
    hasExplicitPeers: bool
    # Keep tracker evidence separate from how a pending or live peer was
    # discovered. A magnet's privacy is unknown until metadata arrives.
    confirmedRoutes: Table[string, SwarmRoute]
    preferred: MetadataSource

  WebTorrentStats* = object
    ## Session totals for signaling and connection setup. No SDP, addresses
    ## or peer IDs. Pending includes channels waiting for a wire handshake.
    announces*, offersSent*, offersReceived*, answersSent*, answersReceived*: int
    channelsOpened*, handshakes*, failed*, skipped*, pending*: int

  RequestStats* = object
    ## Instantaneous queue totals and cumulative accepted racing payload.
    targetRequests*, pendingRequests*: int
    sampleRequests*, sampledPieces*, sampleSpacing*: int
    duplicateBytes*, sampledBytes*: int64

  PieceRequests* = object
    requestCount*, receivedBlocks*, totalBlocks*: int
    peers*: seq[string]

  PlaybackPendingError* = object of StorageError
    ## Verification or a storage transition temporarily delayed this range.
    ## Retry the same range while the transfer and file remain selected.

  PlaybackWindow* = object
    ## File-relative bytes. readyBytes counts only the contiguous verified
    ## prefix starting exactly at offset, clipped at the window boundary.
    active*: bool
    streaming*: bool             ## Assign time-critical blocks across the entire swarm
    automatic*: bool             ## Rolling window from the file's stream priority
    fileIndex*: int
    offset*, length*, bytesPerSecond*, readyBytes*: int64

  PlaybackSchedule = object
    window: PlaybackWindow
    first, past, webBurst: int
    fileFirst, filePast: int  ## First background pass prefers a different file
    startByte: int64
    started: float

  StreamHistory = object
    # Keep one timestamp per in-flight piece, never an array sized to
    # the whole torrent. Learned service time persists across seeks.
    starts: Table[int, float]
    mean, deviation: float
    dispatching: bool
    idleCursor: int

  StreamFile = object
    index, past: int
    startByte: int64

  StreamPriority = object
    files: seq[StreamFile]       ## Only selected, nonempty files, in metainfo order
    cursor, first: int           ## Current file and lowest missing piece
    seek, adopt: bool

  PeerRecord* = object
    ## Recent activity on this transfer only. Never persisted or sent to peers.
    timestamp*: float
    endpoint*, detail*, via*: string
    source*, transport*, phase*: string
    generation*: uint32

  DhtPeerDials* = object
    ## Dial attempts per transfer, separate from nodes and swarm estimates.
    ## One uTP attempt and its TCP fallback share the same peer generation.
    attempts*, handshakes*: int

  TorrentClient* = ref object
    config*: ClientConfig
    metainfo*: TorrentMetainfo
    state*: ClientState
    peerId*: array[20, byte]
    pieceMgr*: PieceManager
    storageMgr*: StorageManager
    initialCheckComplete*: bool  ## The piece map reflects disk, even after stop.
    destination: DownloadReservation
    storageFailure: ref StorageError
    disk: DiskQueue
    events*: AsyncChannel[ClientEvent]
    peers: Table[string, PeerConn]  ## addr -> PeerConn
    peerKeysCached: seq[string]    ## Shadow list of peers keys (avoids table iterator assertion in MT)
    peerHistory: Deque[PeerRecord]
    olderWebEvents: Deque[PeerRecord]  ## Small overflow for quiet WebRTC sessions amid DHT churn.
    dhtDials*: DhtPeerDials
    disconnectedUntil: Table[string, float] ## Short cooldown after an explicit disconnect
    peerEvents: AsyncChannel[PeerEvent]
    availability*: seq[int]    ## Per-piece availability. Read only while holding mtx.
    connectedPeerCount*: int   ## Active (handshaked) peers
    halfOpenCount*: int         ## Connection attempts in progress
    drainingForLimit: bool      ## Revisit unfinished work after a live limit reduction
    pendingPeers: HeapQueue[PendingPeer]  ## Next connection attempts, in priority order
    pendingPeerKeys: Table[string, SwarmRoute]
    otherPeerRoutes: Table[string, PeerRoute]  ## One retry when both swarms advertised an endpoint
    nextMetadataSwarm: SwarmRoute  ## Alternate attempts until a usable BEP 9 source appears
    nextPendingOrder: uint64
    uniquePendingOrder: uint64     ## Last insertion at which a full heap had distinct IPs
    startTime: float
    listener: TcpListener
    # BEP 10/9: Extension protocol & metadata exchange
    localExtensions: ExtensionRegistry
    rawInfoDict*: string       ## Raw bencoded info dict (for serving metadata)
    metadataExchange*: MetadataExchange  ## For magnet link downloads
    metadataProbe: bool       ## Outbound-only, unannounced DHT metadata lookup.
    metadataWindow: MetadataWindow
    magnetPeers: seq[MagnetPeer]
    magnetSource: ref MagnetLink ## Only present until the initial exact-source attempt.
    exactSourceResolved*: bool ## Started with a new hash-checked HTTPS response this session.
    webTorrentPending: int     ## Bounded ICE/DTLS handshakes across tracker routes.
    when defined(cpsWebTorrent):
      webCounters: WebTorrentStats
      # Once ICE hands off a channel, reserve the expected ID across tracker
      # routes until the wire handshake succeeds or the slot is released.
      webHandshakes: Table[string, tuple[id: WebTorrentId, generation: uint32]]
    layerExchange: LayerExchange
    routesKnown: CpsVoidFuture  ## A single-topic magnet can reveal a second swarm
    isPrivate*: bool           ## BEP 27: private torrent flag
    peerHints: Table[CompactPeer, PeerHint]
    excludedHistory: HashSet[CompactPeer]
    historyDirty: bool
    # BEP 11: PEX
    lastPex: array[SwarmRoute, PexRoster]
    sentPex: Table[string, PexHistory]
    pexWake: CpsVoidFuture      # Published and consumed under mtx.
    # BEP 55: cached peer hints from inbound PEX
    pexPeerFlags: Table[string, uint8]  ## canonical peer key -> added.f flags
    pexReports: Table[string, PexTransportReports]
    pexTargets: Table[string, HashSet[string]]
    hp*: HolepunchState              ## BEP 55: consolidated holepunch bookkeeping
    rendezvousSlots: seq[tuple[key, ip: string, via: RelayRef, sent: float, accepting: bool]]
    raceWindow, lastDhtProbe: float
    races, relayCursor: int
    nextConnGeneration: uint32                    ## monotonic counter for peer connection identity
    # BEP 5: DHT
    dht: DhtService
    dhtFilters: array[SwarmRoute, DhtFilters]
    dhtFilterReplies: array[SwarmRoute, int]
    dhtFilterTimes: array[SwarmRoute, float]
    dhtStop, dhtWorker: CpsVoidFuture
    dhtEnabled*: bool
    # Choking algorithm state
    optimisticSince: float
    optimisticPeerKey: string  ## Current optimistic unchoke peer
    uploadRound: uint64
    uploadControl: UploadControl
    uploadDecision: UploadSchedulingStats
    uploadWake: CpsVoidFuture   # One wake per batch of missed grants, under mtx.
    dialWake: CpsVoidFuture     # Arm after draining a slice under mtx. Coalesce arrivals.
    startupRaces: int
    nextSeedDial: array[SeedDialKind, MonoTime]
    seedExploration: array[SwarmRoute, SeedExploration]
    seedExploredThrough: uint64
    lastExploredFresh: bool
    lastSeedRotation: float
    emptyReplacements: int
    lastEmptyScan, emptyScanUntil: float
    uploadCheckSoon: bool
    nextReciprocalCheck: float
    lastPeerRotation: float
    lastRotationScan: float
    rotationCursor: int
    # BEP 29: uTP transport
    utpMgr*: UtpManager
    # BEP 19: Web seeds
    webSeeds*: seq[WebSeed]
    # BEP 14: LSD
    lsdSock: UdpSocket
    lsdCookie: string
    lsdDue: int64                   # Monotonic milliseconds
    lsdRetryMs: int
    lsdRegistered: bool
    lsdHashes: array[2, NodeId]
    lsdLoopback: bool
    lsdLocal: seq[string]
    # NAT port forwarding
    natMgr*: NatManager
    natDiscovery: CpsVoidFuture   ## Owned gateway discovery and initial mappings
    localIpv6: string  ## IPv6 source address for announces and peer ranking.
    # Connection backoff: track recently-failed peers to avoid hammering
    failedPeers: Table[string, float]  ## addr -> last failure time
    alternateFailures: Table[string, float]
    failedIps: Table[string, tuple[count: int, lastFail: float]]  ## IP-level failure tracking
    # Seeder eviction: addresses of peers evicted as seeders (prevents reconnection)
    knownSeeders: Table[string, tuple[time: float, swarm: SwarmRoute]]
    dhtRefresh: array[SwarmRoute, CpsVoidFuture]
    nextSeedRefill: array[SwarmRoute, MonoTime]  # Shared across trackers for one info hash
    # PEX peer discovery counter: total unique peers received via PEX (monotonically increasing)
    pexPeersReceived*: int
    # Internal stop signal used to interrupt sleeps promptly during shutdown.
    stopSignal: CpsVoidFuture
    shutdownSignal: CpsVoidFuture  ## Escalate a pause to application shutdown.
    # Runtime protocol stats (surfaced by GUI bridge)
    lsdAnnounceCount*: int
    lsdPeersDiscovered*: int
    lsdLastError*: string
    trackerRuntime*: Table[string, TrackerRuntime]  ## One aggregate row per URL
    hasTrackerOriginal: bool
    originalAnnounce: string
    originalAnnounceList: seq[seq[string]]
    trackerSwarms: array[SwarmRoute, Table[string, TrackerRuntime]]
    trackerCompleted: CpsVoidFuture
    trackers: TrackerGroup
    texCandidates: seq[string]  ## Untrusted URLs never enter persisted metainfo.
    texVerified: HashSet[string]
    texPublic: seq[string]
    texLog: TrackerExchangeLog
    seedClaims: Table[int, PeerConn]
    seedOffered: seq[byte]
    seedCursor: int
    suggestionCursor, suggestionBudget: int
    suggestionWindow: float
    suggestionCooldown: int  ## Ordinary starts before the next BEP 6 tie-break
    sharePiece: int  ## Piece index plus one. Zero when no piece is authorized.
    shareNextPick: float
    shareLastPeers: int
    webSeedBytes*: int64
    webSeedFailures*: int
    webSeedActiveUrl*: string
    discoveryStandby: bool   ## Keep discovery and upload alive without issuing payload requests.
    stallUntil: MonoTime     # Non-extending deadline while silent request queues drain.
    stallReceived: int64
    # BEP 53 file selection state
    selectedFiles*: HashSet[int]
    selectedPiecesMask*: seq[bool]   ## true = piece selected for download
    highPriorityPiecesMask*: seq[bool] ## true = piece should be prioritized
    sequentialPiecesMask*: seq[bool] ## Prefer file order when streaming
    filePriorities*: Table[int, string]  ## index -> stream | sequential | high | normal | skip
    skippedPieceCount: int
    selectedBytes: int64  ## Piece-aligned size of the selected file set
    selectedVerifiedBytes: int64
    storageGeneration: int
    webSeedPiece: int  ## Reserved piece index plus one, or zero when idle
    webSeedCharge: BandwidthReservation  ## Current HTTP range, until received
    webSeedOpening: CpsFuture[WebSeedConn]
    webSeedConn: WebSeedConn
    webSeedOwner: WebSeed
    webSeedInterrupted: bool
    webSeedWake: AsyncEvent
    webSearchStart: array[3, int]  ## First possible normal, high and sequential pieces
    # Global bandwidth limiter (may be shared across torrents)
    bandwidthLimiter*: BandwidthLimiter
    uploadBudget: UploadBudget
    # Per-torrent wire byte counters (for accurate per-torrent rate display)
    wireDownloaded*: int64
    wireUploaded*: int64
    peerBlockBytes: int64  ## Cumulative payload, independent of disk rechecks
    havesPending: bool    ## Flush short uTP HAVE batches on the next progress tick
    # Optimistic verification: background SHA1 queue
    optimisticVerifyQueue*: Deque[int]  ## Piece indices awaiting background SHA1 confirmation
    verifying: OptimisticCandidate  ## Identity invalidated by skip, stop and recheck
    sampleHints: Deque[int]  ## Recent piece starts with outstanding peer requests
    sampleCredit: int          ## Unique requests available for the next sample
    sampleAdvance: int         ## Useful replies still owed for speculative samples
    sampleGroup: int           ## One-based piece awaiting an additional voter
    partialWaiters: bool  ## Refill deferred peers when another piece can be opened
    extraWaiters: bool
    refillCursor: int     ## Rotate ties when a freed piece has fewer blocks than peers
    requestMetrics: RequestStats
    sampleBaseline: RequestStats
    sampleBaselineBytes: int64
    playback: PlaybackSchedule
    streamHistory: StreamHistory
    streamPriority: StreamPriority
    requestWake: CpsVoidFuture
    requestWakeLock: SpinLock
    verifyReady: AsyncEvent
    # MT synchronization
    mtx*: AsyncMutex              ## Protects shared mutable state across CPS tasks
    trackerLock*: SpinLock        ## Protects trackerRuntime table (non-suspending reads/writes)
    lsdInbox: DatagramInbox
    # uTP reconnection state
    utpReconnectCooldown: Table[string, float]        ## peer key → last uTP reconnect attempt time
    utpReconnectInProgress: HashSet[string]            ## peer keys currently being reconnected via uTP
    utpReconnectState: Table[string, UtpReconnectSnapshot] ## peer key → saved state for restoration

  LsdClientLookup* = proc(infoHash: array[20, byte]): TorrentClient {.closure.}
    ## Look up one active torrent by its binary info hash, or return nil.

  LsdDispatcher* = ref object
    ## A single multicast receiver shared by multiple torrents.
    socket*: UdpSocket  ## Borrow this socket when configuring each client.
    inbox: DatagramInbox
    lookup: LsdClientLookup
    worker: CpsVoidFuture
    announcer, wake: CpsVoidFuture
    byHash: Table[NodeId, TorrentClient]
    cookie: string
    groupPort: int
    nextSend: int64
    loopback: bool
    localIps: seq[string]

  ClientEventKind* = enum
    cekStarted
    cekPieceVerified
    cekProgress
    cekPeerConnected
    cekPeerDisconnected
    cekCompleted
    cekError
    cekInfo              ## Informational status messages (DHT, etc.)
    cekStopped
    cekTrackerResponse
    cekPieceStateChanged ## Entering or discarding a candidate without verified progress
    cekMetadataReady     ## Metadata-only preview is ready in client.metainfo

  ClientEvent* = object
    case kind*: ClientEventKind
    of cekStarted, cekCompleted, cekStopped, cekMetadataReady:
      discard
    of cekPieceVerified:
      pieceIndex*: int
      pieceState*: PieceState  ## psVerified, emitted only after the hash and disk write succeed
    of cekProgress:
      progressSampledAt*: MonoTime  ## Capture time of these rates, before event delivery or UI batching.
      progressDueAt*: MonoTime     ## Scheduled heartbeat. Zero for intervening changes and metadata.
      completedPieces*: int
      totalPieces*: int
      downloadRate*: float  ## Wire bytes/sec, including protocol overhead
      uploadRate*: float    ## Wire bytes/sec, including protocol overhead
      payloadDownloadRate*: float  ## Piece and web seed data bytes/sec
      payloadUploadRate*: float    ## Successfully written piece bytes/sec
      peerCount*: int
    of cekPeerConnected, cekPeerDisconnected:
      peerAddr*: string
    of cekError, cekInfo:
      errMsg*: string
      retrying*: bool     ## A transient operation failed and will be retried.
    of cekTrackerResponse:
      newPeers*: int
      seeders*: int
      leechers*: int
    of cekPieceStateChanged:
      changedPieceIndex*: int
      changedPieceState*: PieceState

proc newDownloadDestinations*(): DownloadDestinations =
  ## Give clients on the same CPS executor this registry in sharedDestinations.
  ## A transfer reserves its resolved folder and descendants before opening
  ## files, including when a magnet supplies its name later. The reservation
  ## lasts until files close. Checks are lexical and use lowercase on macOS.
  ## Symlinks and other processes are outside this registry's scope.
  DownloadDestinations()

proc defaultConfig*(): ClientConfig =
  ## Return the default config.
  ClientConfig(
    downloadDir: getCurrentDir(),
    listenPort: 6881,
    maxPeers: MaxPeers,
    uploadBandwidth: 0,
    downloadBandwidth: 0,
    bandwidthPercent: 80,
    enableDht: true,
    enablePex: true,
    enableLsd: true,
    enableUtp: true,
    enableWebTorrent: true,
    webTorrentIceServers: @["stun:stun.l.google.com:19302"],
    enableWebSeed: true,
    enableTrackerScrape: true,
    shareModeTarget: 3,
    enableHolepunch: true,
    encryptionMode: emPreferEncrypted,
    enableRacing: true,
    maxRacersPerBlock: 3,
    raceSlowPeerSec: 5.0,
    diskQueueBytes: DefaultDiskQueueBytes,
    partialBytes: DefaultPartialBytes,
    diskHashWorkers: 2,
    enableOptimisticVerification: false,
    optimisticMinAgreePeers: 2,
    optimisticMinAgreeBlocks: 3
  )

proc buildSelectedPiecesMask(client: TorrentClient)
proc resetStream(client: TorrentClient)
proc advanceStreamPriority(client: TorrentClient, restart = false, reopened = -1)
proc applyPrivateProtocolGating(client: TorrentClient)
proc initClientCommon(client: TorrentClient, config: ClientConfig)

proc clientExtensions(config: ClientConfig, private: bool): ExtensionRegistry =
  # Files and magnets must negotiate the same capabilities. A magnet can
  # withdraw discovery extensions after its verified metadata arrives.
  result = newExtensionRegistry()
  discard result.registerExtension(UtMetadataName)
  if config.enablePex and not private:
    discard result.registerExtension(UtPexName)
  if config.enableHolepunch and config.enableUtp and not private and not config.route.isProxied:
    discard result.registerExtension(UtHolepunchName)
  discard result.registerExtension(ExtUploadOnly)
  discard result.registerExtension(ExtLtDontHave)
  if config.shareMode:
    discard result.registerExtension(ExtShareMode)

proc webTorrentStats*(client: TorrentClient): WebTorrentStats =
  ## Read WebRTC setup totals on the client's executor. Callers taking a
  ## snapshot with activePeers can hold the same lock for both reads.
  when defined(cpsWebTorrent):
    if client != nil:
      result = client.webCounters
      result.pending = client.webTorrentPending + client.webHandshakes.len

proc webTorrentAvailable*(): bool {.inline.} =
  ## Whether this build includes the optional CPS WebRTC stack.
  defined(cpsWebTorrent)

proc webTorrentEnabled*(client: TorrentClient): bool =
  ## ICE cannot silently bypass a proxy, IP filter or interface binding.
  ## WebTorrent uses v1 swarm identities and DTLS instead of MSE/RC4.
  webTorrentAvailable() and client != nil and client.config.enableWebTorrent and
    not client.isPrivate and not client.metadataProbe and not client.config.route.constrained and
    client.config.peerFilter.rangeCount == 0 and client.config.encryptionMode != emForceRc4 and
    client.metainfo.info.infoHashV1 != default(array[20, byte])

include "./private/tracker_lists.nim.inc"

proc seedKinds(config: ClientConfig): set[WebSeedKind] {.inline.} =
  if not config.disableUrlSeeds: result.incl(wskUrlList)
  if not config.disableHttpSeeds: result.incl(wskHttpSeed)

proc canUseSeed(config: ClientConfig, seed: WebSeed): bool {.inline.} =
  config.enableWebSeed and seed != nil and seed.kind in config.seedKinds

proc newTorrentClient*(metainfo: TorrentMetainfo,
                       config: ClientConfig = defaultConfig()): TorrentClient =
  ## Create a new torrent client.
  if not metainfo.info.layersComplete and not metainfo.info.usesV1Fallback:
    raise newException(MetainfoError, "torrent requires authenticated piece layers")
  let pm = newPieceManager(metainfo.info, config.maxRacersPerBlock,
                           config.enableOptimisticVerification, config.partialBytes)
  let extReg = clientExtensions(config, metainfo.info.isPrivate)

  result = TorrentClient(
    config: config,
    metainfo: metainfo,
    state: csIdle,
    peerId: generatePeerId(),
    pieceMgr: pm,
    events: newAsyncChannel[ClientEvent](),  # Unbounded — must never block handlePeerEvent
    peerEvents: newAsyncChannel[PeerEvent](PeerEventCapacity),
    availability: newSeq[int](metainfo.info.pieceCount),
    localExtensions: extReg,
    isPrivate: metainfo.info.isPrivate,
    dhtEnabled: not metainfo.info.isPrivate and config.enableDht,
    webSeeds: webSeedSources(metainfo, config.seedKinds),
    pexPeerFlags: initTable[string, uint8](),
    hp: initHolepunchState(),
    trackerRuntime: initTable[string, TrackerRuntime](),
    selectedFiles: initHashSet[int](),
    filePriorities: initTable[int, string](),
    utpReconnectCooldown: initTable[string, float](),
    utpReconnectInProgress: initHashSet[string](),
    utpReconnectState: initTable[string, UtpReconnectSnapshot]()
  )
  initClientCommon(result, config)
  # Extract raw info dict for BEP 9 metadata serving
  result.rawInfoDict = metainfo.rawInfoDict
  result.configureTrackerList()
  result.applyPrivateProtocolGating()
  result.buildSelectedPiecesMask()

proc initMagnetClient(infoHash: array[20, byte], trackers: seq[string],
                      displayName: string, config: ClientConfig,
                      selectedFiles: seq[int], probe: bool): TorrentClient =
  if config.overrideTrackers and not validateTrackerTiers(config.trackerTiers):
    raise newException(ValueError, "Invalid tracker list")
  var extReg = if probe: newExtensionRegistry() else: clientExtensions(config, false)
  if probe: discard extReg.registerExtension(UtMetadataName)
  # A probe never switches to payload traffic. Reserve a bounded queue
  # for its metadata window and control messages instead of 512 events.
  let capacity = if probe: 2 * MetadataRequestLimit else: PeerEventCapacity

  result = TorrentClient(
    config: config,
    state: csIdle,
    peerId: generatePeerId(),
    events: newAsyncChannel[ClientEvent](),  # Unbounded — must never block handlePeerEvent
    peerEvents: newAsyncChannel[PeerEvent](capacity),
    localExtensions: extReg,
    metadataProbe: probe,
    metadataExchange: newMetadataExchange(infoHash),
    metadataWindow: MetadataWindow(),
    dhtEnabled: config.enableDht,
    pexPeerFlags: initTable[string, uint8](),
    hp: initHolepunchState(),
    trackerRuntime: initTable[string, TrackerRuntime](),
    selectedFiles: initHashSet[int](),
    filePriorities: initTable[int, string](),
    utpReconnectCooldown: initTable[string, float](),
    utpReconnectInProgress: initHashSet[string](),
    utpReconnectState: initTable[string, UtpReconnectSnapshot]()
  )
  initClientCommon(result, config)
  # For magnet links, privacy is unknown until metadata arrives.
  result.routesKnown = newCpsVoidFuture()
  result.routesKnown.ensureShared()
  # Set up a minimal metainfo with just the info hash and trackers
  result.metainfo.trackersFromMagnet = true
  result.metainfo.info.infoHash = infoHash
  result.metainfo.info.infoHashV1 = infoHash
  result.metainfo.info.name = if displayName.len > 0: displayName else: "unknown"
  for idx in selectedFiles:
    result.selectedFiles.incl(idx)
  if trackers.len > 0:
    result.metainfo.announce = trackers[0]
    for url in trackers:
      result.metainfo.announceList.add(@[url])

proc newMagnetClient*(infoHash: array[20, byte],
                      trackers: seq[string],
                      displayName: string = "",
                      config: ClientConfig = defaultConfig(),
                      selectedFiles: seq[int] = @[]): TorrentClient =
  ## Create a client from a magnet link (no metadata yet).
  initMagnetClient(infoHash, trackers, displayName, config, selectedFiles, false)

proc newDhtMetadataClient*(target: array[20, byte], cfg: ClientConfig): TorrentClient =
  ## Construct a short-lived, outbound-only BEP 9 lookup on an existing
  ## DHT service. Call start and enforce a deadline with stop. A nil client
  ## means the selected route or connection budget rules out a lookup.
  ## No listener, tracker, announce_peer, NAT, peer cache or payload access.
  ## Only a public v1 info dictionary or the v1 side of a hybrid is returned.
  let service = cfg.sharedDht
  if not cfg.enableDht or cfg.maxPeers <= 0 or cfg.route.isProxied or
      service == nil or service.closed: return nil
  let route = cfg.route.prepareRoute()
  if service.route != route or (service.bindAddress notin ["", "127.0.0.1", "::1"] and
      service.bindAddress != route.bindAddress): return nil
  # Whitelist the inherited settings. In particular a user's custom tracker
  # tiers and destination must never turn a search into an ordinary transfer.
  # Opportunistic MSE can reconnect once on a fresh TCP stream. Reserve
  # room for that fallback so one lookup opens at most four sockets.
  let endpoints = if cfg.encryptionMode == emPreferEncrypted: 2 else: 4
  let config = ClientConfig(metadataOnly: true, enableDht: true, sharedDht: service,
    maxPeers: min(cfg.maxPeers, endpoints), route: route, encryptionMode: cfg.encryptionMode,
    peerFilter: cfg.peerFilter, peerBans: cfg.peerBans,
    downloadBandwidth: cfg.downloadBandwidth, uploadBandwidth: cfg.uploadBandwidth,
    bandwidthPercent: cfg.bandwidthPercent)
  result = initMagnetClient(target, @[], "", config, @[], true)

proc setMagnetPeers*(client: TorrentClient, hints: openArray[MagnetPeer]) =
  ## Restore x.pe hints when a magnet starts with cached, authenticated metadata.
  ## Never dial them for private torrents, including ones known from the cache.
  if client.state != csIdle or client.isPrivate or client.config.disableMagnetPeers: return
  client.magnetPeers.setLen(0)
  for hint in hints:
    if client.magnetPeers.len == MaxMagnetPeers: break
    if hint.port > 0 and hint.host.len in 1..254 and hint notin client.magnetPeers:
      client.magnetPeers.add(hint)
  if client.metadataWindow != nil:
    client.metadataWindow.hasExplicitPeers = client.magnetPeers.len > 0

proc setMagnetSources*(client: TorrentClient, magnet: MagnetLink) =
  ## Refresh legacy cached metadata once, at start rather than on a passive
  ## cache read. Never fetch for a different identity or a known private swarm.
  if client.state != csIdle or client.isPrivate or client.metadataProbe or
      not client.metainfo.trackersFromMagnet or
      client.metainfo.info.infoHash != magnet.infoHash or
      client.metainfo.magnetHints.sourceKey.len > 0: return
  if client.pieceMgr != nil and magnet.infoHashV2 != default(Hash256) and
      client.metainfo.info.infoHashV2 != magnet.infoHashV2: return
  if client.pieceMgr == nil:
    client.metainfo.applyMagnetHints(magnet)
  if client.config.disableMagnetSources or client.config.route.isProxied: return
  for url in magnet.exactSources:
    if not validMagnetSourceUrl(url): continue
    if client.magnetSource == nil:
      new(client.magnetSource)
      client.magnetSource[] = MagnetLink(infoHash: magnet.infoHash,
        infoHashV2: magnet.infoHashV2, hasV1: magnet.hasV1, trackers: magnet.trackers,
        webSeeds: magnet.webSeeds)
    if client.magnetSource.exactSources.len >= MaxMagnetSources: break
    client.magnetSource.exactSources.add(url)

proc newMagnetClient*(magnet: MagnetLink,
                      config: ClientConfig = defaultConfig()): TorrentClient =
  ## Start from the complete BEP 9 identity, including any full SHA-256 hash.
  if not magnet.hasV1 and (magnet.infoHashV2 == default(Hash256) or
                           magnet.infoHash != magnet.infoHashV2.truncated):
    raise newException(ValueError, "invalid v2 magnet identity")
  result = newMagnetClient(magnet.infoHash, magnet.trackers, magnet.displayName,
                           config, magnet.selectedFiles)
  result.metainfo.info.infoHashV2 = magnet.infoHashV2
  if not magnet.hasV1: result.metainfo.info.infoHashV1 = default(array[20, byte])
  result.metadataExchange.infoHashV2 = magnet.infoHashV2
  result.metadataExchange.hasV1 = magnet.hasV1
  result.setMagnetPeers(magnet.peerHints)
  result.setMagnetSources(magnet)

proc peerKey(ip: string, port: uint16): string =
  formatPeerAddr(ip, port)

proc swarmHash(client: TorrentClient, swarm: SwarmRoute): array[20, byte] {.inline.} =
  # A route selects a wire identity only. It never changes the transfer's
  # primary key, metadata digests, storage, selection or piece manager.
  if swarm == srAlternate: client.metainfo.info.alternateInfoHash
  else: client.metainfo.info.infoHash

proc otherSwarm(swarm: SwarmRoute): SwarmRoute {.inline.} =
  if swarm == srPrimary: srAlternate else: srPrimary

proc hasAlternate(client: TorrentClient): bool {.inline.} =
  client.metainfo.info.alternateInfoHash != client.metainfo.info.infoHash

proc swarmFor(client: TorrentClient, hash: array[20, byte]): SwarmRoute {.inline.} =
  if hash != client.metainfo.info.infoHash and hash == client.metainfo.info.alternateInfoHash:
    srAlternate
  else: srPrimary

proc routesResolved(client: TorrentClient) =
  if client.routesKnown != nil and not client.routesKnown.finished:
    client.routesKnown.complete()
    if client.trackers != nil: client.trackers.changed.set()

# The reactor publishes only shared POD nodes. A manual-reset event wakes
# the single consumer on the empty -> nonempty transition, once per burst.
# A non-aligned sentinel permanently seals a queue, including against a
# receive callback that was already running when the socket closed.
template closedDatagramHead: pointer = cast[pointer](1)

proc initInbox(inbox: var DatagramInbox, limit: int) =
  inbox.limit = limit
  inbox.ready = newAsyncEvent()

proc isClosed(inbox: var DatagramInbox): bool {.inline.} =
  inbox.head.load(moAcquire) == closedDatagramHead

proc nodeData(node: ptr DatagramRecvNode): pointer {.inline.} =
  cast[pointer](cast[uint](node) + uint(sizeof(DatagramRecvNode)))

proc pushDatagram(inbox: var DatagramInbox, data: openArray[byte],
                  srcAddr: Sockaddr_storage, addrLen: SockLen): bool =
  # Reserve capacity before allocating. Drop excess UDP packets rather than
  # letting a burst grow the queue without bound or block the reactor.
  if data.len == 0 or data.len > MaxDiscoveryDatagram or inbox.isClosed:
    return false
  if inbox.count.fetchAdd(1, moAcquireRelease) >= inbox.limit:
    discard inbox.count.fetchSub(1, moRelease)
    return false
  let node = cast[ptr DatagramRecvNode](
    allocShared(sizeof(DatagramRecvNode) + data.len))
  node.dataLen = data.len
  node.srcAddr = srcAddr
  node.addrLen = addrLen
  copyMem(node.nodeData(), unsafeAddr data[0], data.len)
  var head = inbox.head.load(moRelaxed)
  while head != closedDatagramHead:
    node.next = cast[ptr DatagramRecvNode](head)
    if inbox.head.compareExchangeWeak(head, cast[pointer](node), moRelease, moRelaxed):
      if head == nil: inbox.ready.set()
      return true
  deallocShared(node)
  discard inbox.count.fetchSub(1, moRelease)
  false

proc closeInbox(inbox: var DatagramInbox) =
  let head = inbox.head.exchange(closedDatagramHead, moAcquireRelease)
  if head == closedDatagramHead: return
  var node = cast[ptr DatagramRecvNode](head)
  var released = 0
  while node != nil:
    let next = node.next
    deallocShared(node)
    node = next
    inc released
  if released > 0: discard inbox.count.fetchSub(released, moRelease)
  inbox.ready.set()

proc drainDatagrams(inbox: var DatagramInbox): seq[RawDatagram] =
  # Reset BEFORE detaching. A push before the detach joins this batch.
  # A push after it sees an empty queue and signals the next wait.
  inbox.ready.clear()
  var head = inbox.head.load(moAcquire)
  while true:
    if head == nil or head == closedDatagramHead: return
    if inbox.head.compareExchangeWeak(head, nil, moAcquireRelease, moAcquire): break
  var node = cast[ptr DatagramRecvNode](head)
  var n = 0
  while node != nil:
    inc n
    node = node.next
  result = newSeq[RawDatagram](n)
  node = cast[ptr DatagramRecvNode](head)
  # Reverse the stack into arrival order on the consumer's heap.
  for i in countdown(n - 1, 0):
    let next = node.next
    result[i].data = newString(node.dataLen)
    copyMem(addr result[i].data[0], node.nodeData(), node.dataLen)
    result[i].srcAddr = node.srcAddr
    result[i].addrLen = node.addrLen
    deallocShared(node)
    node = next
  discard inbox.count.fetchSub(n, moRelease)

template dhtInbox(service: DhtService): untyped = service.inbox[]
template dhtInbox(client: TorrentClient): untyped = client.dht.dhtInbox
template dhtRoutingTable(client: TorrentClient): untyped = client.dht.dhtRoutingTable
template dhtRoutingTable6(client: TorrentClient): untyped = client.dht.dhtRoutingTable6
template dhtPendingQueries(client: TorrentClient): untyped = client.dht.dhtPendingQueries
template dhtSock(client: TorrentClient): untyped = client.dht.dhtSock

proc dhtIdentity(service: DhtService): NodeId =
  withSpinLock(service.dhtSpinLock):
    result = service.dhtNodeId

proc dhtNodeId(client: TorrentClient): NodeId = client.dht.dhtIdentity()

proc resetDhtTransport(service: DhtService) =
  # A late callback on the old socket must only see its own sealed inbox.
  new(service.inbox)
  service.dhtInbox.initInbox(DhtInboxLimit)
  service.stopSignal = newCpsVoidFuture()
  service.stopSignal.ensureShared()
  service.ready = newCpsVoidFuture()
  service.ready.ensureShared()

proc newDhtService*(statePath = "", bootstrapNodes: seq[DhtNode] = @[],
                    bindAddress = "", route = NetworkRoute(), readOnly = false,
                    features = DhtFeatures()): DhtService =
  ## Construct on the clients' CPS executor without disk or network I/O.
  ## Assign this service to ClientConfig.sharedDht on each participating
  ## torrent. The first public torrent or sampling lease starts discovery, the last departure
  ## saves confirmed routes and releases the socket. An empty statePath
  ## keeps all state in memory. Explicit roots replace public DNS bootstrap.
  ## A loopback bind restricts discovery to matching loopback addresses.
  ## Read-only services mark all requests, skip writes and ignore inbound queries.
  ## Feature choices apply to every subscriber, including sampling leases.
  let id = generateNodeId()
  let selected = route.prepareRoute()
  if selected.isBound and bindAddress.len > 0 and bindAddress != selected.bindAddress:
    raise newException(RouteError, "Conflicting DHT bind addresses")
  result = DhtService(statePath: statePath, route: selected, readOnly: readOnly, features: features,
    bindAddress: (if selected.isBound: selected.bindAddress else: bindAddress),
    bootstrapNodes: bootstrapNodes, dhtNodeId: id,
    dhtRoutingTable: newRoutingTable(id), dhtRoutingTable6: newRoutingTable(id),
    lifecycle: newAsyncMutex(), persistence: newAsyncMutex(),
    slots: newAsyncSemaphore(DhtConcurrentRounds),
    metadataSlots: newAsyncSemaphore(DhtMetadataRounds))
  initSpinLock(result.dhtSpinLock)
  result.resetDhtTransport()

proc signalDiscoveryStop(client: TorrentClient) =
  if client.dhtStop != nil and not client.dhtStop.finished:
    client.dhtStop.complete()
  if client.config.sharedDht == nil and client.dht != nil:
    client.dhtInbox.closeInbox()
    if not client.dht.stopSignal.finished: client.dht.stopSignal.complete()

proc closeDiscoveryInboxes(client: TorrentClient) =
  client.signalDiscoveryStop()
  client.lsdInbox.closeInbox()

proc wakeScheduler(client: TorrentClient) {.inline.} =
  # A seek runs under mtx, stop may arrive independently. Transfer the
  # published signal exactly once and complete it outside the spin lock.
  var wake: CpsVoidFuture
  withSpinLock(client.requestWakeLock):
    wake = move(client.requestWake)
  if wake != nil: wake.complete()

proc signalStop(client: TorrentClient) {.inline.} =
  client.closeDiscoveryInboxes()
  client.routesResolved()
  if client.disk != nil:
    client.disk.dropTicket(false)
    client.disk.dropTicket(true)
    client.disk.wake.set()
    client.disk.space.set()
  if client.webSeedWake != nil: client.webSeedWake.set()
  client.wakeScheduler()
  if client.verifyReady != nil: client.verifyReady.set()
  if client.stopSignal != nil and not client.stopSignal.finished:
    client.stopSignal.complete()
  if client.trackers != nil: client.trackers.changed.set()

proc sleepOrStop(client: TorrentClient, ms: int): CpsVoidFuture {.inline.} =
  ## Sleep for `ms` unless the client stop signal fires first.
  sleepOrSignal(ms, client.stopSignal)

# ---------------------------------------------------------------------------
# Extracted helpers — reduce duplication across the 4800+ line orchestrator.
# ---------------------------------------------------------------------------

proc exhaustedProbe(client: TorrentClient): bool {.inline.} =
  # A metadata probe receives exactly one finite set of DHT referrals.
  # An empty peer set can still be temporary while those replies arrive.
  client.metadataProbe and client.dhtStop != nil and client.dhtStop.finished and
    client.pendingPeers.len == 0 and client.peers.len == 0

proc wakeDials(client: TorrentClient) {.inline.} =
  if client.dialWake != nil and (client.exhaustedProbe or (client.pendingPeers.len > 0 and
      client.halfOpenCount < MaxHalfOpen and
      client.connectedPeerCount + client.halfOpenCount < client.config.maxPeers)):
    let wake = move(client.dialWake)
    if not wake.finished: wake.complete()

proc releaseRendezvous(client: TorrentClient, key: string) =
  for i in countdown(client.rendezvousSlots.high, 0):
    if client.rendezvousSlots[i].key == key:
      client.rendezvousSlots.del(i)
      client.wakeDials()
      break

include "./private/pex_transport.nim.inc"

proc setPeer(client: TorrentClient, key: string, peer: PeerConn) =
  ## Insert or replace a peer, keeping the cached key list in sync.
  # A real dial or inbound handshake now accounts for this slot, even
  # when the exact endpoint was independently discovered before CONNECT.
  client.releaseRendezvous(key)
  client.hp.dropDeferredConnect(key)
  if key notin client.peers:
    client.peerKeysCached.add(key)
  else:
    let replaced = client.peers[key]
    if replaced != peer:
      client.forgetPexTransport(key)
      client.disk.discardReads(replaced)
    client.sentPex.del(key)
    when defined(cpsWebTorrent):
      if client.webHandshakes.len != 0: client.webHandshakes.del(key)
  peer.uploadBudget = client.uploadBudget
  peer.trackInboxBlocks = true
  client.peers[key] = peer

proc refillUploads(client: TorrentClient, decision: ptr UploadSchedulingStats = nil)

proc forgetPeerRoutes(client: TorrentClient, key: string) {.inline.} =
  client.otherPeerRoutes.del(key)
  if client.metadataWindow != nil: client.metadataWindow.confirmedRoutes.del(key)

proc delPeer(client: TorrentClient, key: string) =
  ## Remove a peer, keeping the cached key list in sync.
  let removed = client.peers.getOrDefault(key)
  if removed != nil: client.disk.discardReads(removed)
  if removed != nil and removed.superSeedOffer > 0:
    client.seedClaims.del(removed.superSeedOffer - 1)
    removed.superSeedOffer = 0
  when defined(cpsWebTorrent):
    if client.webHandshakes.len != 0: client.webHandshakes.del(key)
  client.peers.del(key)
  client.forgetPexTransport(key)
  client.pexReports.withValue(key, reports):
    reports[].direct = 0
    client.refreshPexTransport(key)
  client.sentPex.del(key)
  client.forgetPeerRoutes(key)
  let idx = client.peerKeysCached.find(key)
  if idx >= 0:
    client.peerKeysCached.del(idx)  # O(1) swap-delete
  if key == client.optimisticPeerKey: client.optimisticPeerKey = ""
  if removed != nil and not removed.amChoking: client.refillUploads()

proc releasePeerSlot(client: TorrentClient, key: string) =
  let peer = client.peers.getOrDefault(key)
  if peer == nil: return
  # Include owners retired synchronously during self checks or transport
  # changes. Their eventual disconnect will already be stale.
  if client.config.enableHolepunch and client.config.enableUtp and not client.isPrivate:
    client.hp.retireTransport(key, peer.connGeneration, closedAt = peer.transportClosedAt)
  client.delPeer(key)
  # Only the connected event moves a dial out of the half-open count.
  if peer.wasConnected:
    client.connectedPeerCount = max(0, client.connectedPeerCount - 1)
  else:
    client.halfOpenCount = max(0, client.halfOpenCount - 1)
  client.wakeDials()

proc snapshotPeerKeys(client: TorrentClient): seq[string] =
  ## Snapshot peer keys without iterating the hash table (MT-safe).
  result = client.peerKeysCached  # value copy

proc safeTableKeys[K, V](t: Table[K, V]): seq[K] =
  ## Collect table keys tolerating concurrent modification in MT mode.
  ## Falls back to a partial snapshot if the table changes mid-iteration.
  result = newSeqOfCap[K](t.len)
  try:
    for k in t.keys:
      result.add(k)
  except Exception:
    discard  # partial snapshot

proc removeActiveRequest(peer: PeerConn, pieceIdx: int, offset: int, received = 0.0): bool =
  ## Remove a block from activeRequests and decrement pendingRequests.
  ## Returns true if found and removed.
  var i = 0
  while i < peer.activeRequests.len:
    if peer.activeRequests[i].pieceIdx == pieceIdx and
       peer.activeRequests[i].offset == offset:
      peer.dropRequestAt(i, received)
      return true
    i += 1
  false

proc unregisterRacer(client: TorrentClient, pi, offset: int, key: string) =
  # The race's age is measured on its first owner's request clock. Preserve
  # that age when swap-deleting the first of several surviving racers.
  let pm = client.pieceMgr
  let promoted = pm.withdrawRacer(pi, offset, key)
  if promoted.len > 0:
    let prior = client.peers.getOrDefault(key)
    let next = client.peers.getOrDefault(promoted)
    if prior != nil and next != nil:
      let now = epochTime()
      pm.raceTracker.raced[(pi, offset)].firstRequestTime +=
        next.requestClock(now) - prior.requestClock(now)

proc withdrawRequest(client: TorrentClient, peer: PeerConn, key: string,
                     index: int, cancel: bool) =
  # The caller releases the piece-manager reservation after withdrawing
  # this owner, so any surviving racer keeps the block in flight.
  let req = peer.activeRequests[index]
  if cancel:
    let length = client.pieceMgr.blockLength(req.pieceIdx, req.offset)
    discard peer.queueDownloadCancel(req.pieceIdx, req.offset, length)
  client.unregisterRacer(req.pieceIdx, req.offset, key)
  peer.dropRequestAt(index)

proc releaseRequests(client: TorrentClient, peer: PeerConn, key: string,
                     cancel = false, piece = -1, keepAllowed = false,
                     keepAvailable = false): bool =
  # Always update the peer queue, race owners and piece state together.
  let pm = client.pieceMgr
  if pm == nil: return false
  for i in countdown(peer.activeRequests.high, 0):
    let req = peer.activeRequests[i]
    if (piece >= 0 and req.pieceIdx != piece) or
       (keepAllowed and req.pieceIdx.uint32 in peer.allowedFastSet) or
       (keepAvailable and hasPiece(peer.peerBitfield, req.pieceIdx)):
      continue
    client.withdrawRequest(peer, key, i, cancel)
    pm.cancelBlockRequest(req.pieceIdx, req.offset)
    result = true
  peer.pendingRequests = peer.activeRequests.len

proc collectTrackerUrls(metainfo: TorrentMetainfo): seq[string] =
  ## Retain tier order for private failover. Public routes still run concurrently.
  for tier in effectiveTrackerTiers(metainfo.announce, metainfo.announceList):
    for url in tier:
      if url.len > 0 and url notin result:
        result.add(url)

proc restoreVerifiedPieces(client: TorrentClient, verified: seq[bool]) =
  ## Bulk-restore verified piece state from on-disk verification results.
  client.webSearchStart = default(array[3, int])
  client.selectedVerifiedBytes = 0
  var vi = 0
  while vi < verified.len:
    if verified[vi]:
      client.pieceMgr.restoreVerifiedPiece(vi)
      if client.skippedPieceCount > 0 and client.selectedPiecesMask[vi]:
        client.selectedVerifiedBytes += client.pieceMgr.pieces[vi].totalLength
    vi += 1
  # A cancelled startup never commits its partial scan. Consumers can
  # distinguish that case from a completed check that found no valid data.
  client.initialCheckComplete = true
  if client.streamPriority.files.len > 0: client.advanceStreamPriority(restart = true)

proc initClientCommon(client: TorrentClient, config: ClientConfig) =
  ## Shared initialization for torrent file and magnet link clients.
  if config.uploadSlots notin 0 .. MaxUploadSlots:
    raise newException(ValueError, "Upload slots must be 0 (automatic) or 1.." & $MaxUploadSlots)
  let route = config.route.prepareRoute()
  client.config.route = route
  if route.constrained:
    # Neither multicast discovery nor gateway discovery uses our routed
    # transports. Never borrow an unscoped service from the application.
    client.config.enableLsd = false
    client.config.sharedLsdSock = nil
    client.config.sharedLsd = nil
    client.config.sharedNatMgr = nil
    if route.isProxied:
      client.config.listenPort = 0
      client.config.enableDht = false
      client.dhtEnabled = false
      client.config.enableUtp = false
      client.config.enableHolepunch = false
      client.config.sharedListener = nil
      client.config.sharedUtpMgr = nil
      client.config.sharedDht = nil
    else:
      route.checkListener(config.sharedListener)
      if config.sharedUtpMgr != nil and config.sharedUtpMgr.route != route:
        raise newException(RouteError, "Shared uTP socket does not use the selected route")
      if config.sharedDht != nil and config.sharedDht.route != route:
        raise newException(RouteError, "Shared DHT does not use the selected route")
  if client.config.sharedLsd != nil:
    if client.config.sharedLsdSock != nil and client.config.sharedLsdSock != client.config.sharedLsd.socket:
      raise newException(ValueError, "Local discovery dispatcher and socket do not match")
    client.config.sharedLsdSock = client.config.sharedLsd.socket
  if client.config.partialBytes <= 0: client.config.partialBytes = DefaultPartialBytes
  if config.enableDiskPipeline or config.sharedDisk != nil:
    client.disk = newDiskQueue(config.diskQueueBytes, config.diskHashWorkers, config.sharedDisk)
  client.uploadBudget = newUploadBudget(if client.disk == nil: nil else: client.disk.wake)
  client.bandwidthLimiter = newBandwidthLimiter(
    uploadBps = config.uploadBandwidth,
    downloadBps = config.downloadBandwidth,
    percent = config.bandwidthPercent
  )
  btDebug "[RATELIMIT] Created limiter: upload=", config.uploadBandwidth,
    " B/s download=", config.downloadBandwidth, " B/s percent=",
    config.bandwidthPercent, " effectiveDown=",
    int(client.bandwidthLimiter.effectiveRate(Download)), " B/s"
  client.mtx = newAsyncMutex()
  # A blocking storage worker checks the same stop signal between files
  # and pieces. Publish it in shared form before scans can begin.
  client.stopSignal = newCpsVoidFuture()
  client.stopSignal.ensureShared()
  client.shutdownSignal = newCpsVoidFuture()
  client.shutdownSignal.ensureShared()
  initSpinLock(client.requestWakeLock)
  initSpinLock(client.trackerLock)
  client.dht = if client.config.sharedDht != nil: client.config.sharedDht
               else: newDhtService(route = route, readOnly = config.dhtReadOnly,
                                   features = config.dhtFeatures)
  client.dhtStop = newCpsVoidFuture()
  client.dhtStop.ensureShared()
  client.lsdInbox.initInbox(LsdInboxLimit)

proc peerIpFromKey(key: string): string =
  if key.len == 0:
    return ""
  if key[0] == '[':
    let rb = key.find(']')
    if rb > 1:
      return key[1 ..< rb]
    return key
  let c = key.rfind(':')
  if c > 0:
    return key[0 ..< c]
  key

proc peerPortFromKey(key: string): uint16 =
  if key.len == 0:
    return 0
  if key[0] == '[':
    let rb = key.find(']')
    if rb >= 0 and rb + 2 < key.len and key[rb + 1] == ':':
      return uint16(safeParseInt(key[rb + 2 .. ^1], 0))
    return 0
  let c = key.rfind(':')
  if c > 0 and c + 1 < key.len:
    return uint16(safeParseInt(key[c + 1 .. ^1], 0))
  0

proc isPublicIpv4(ip: string): bool =
  ## True only for globally routable IPv4 addresses.
  ## Rejects: empty, IPv6, private (RFC 1918), CGNAT, link-local,
  ## loopback (127.x), 0.0.0.0/8, multicast (224+), broadcast.
  # Invalid addresses parse to zero. Check all four octets, even when
  # only the first two are needed to classify the network.
  let a = parseIpv4(ip)[0]
  # 0.0.0.0/8 (current network)
  if a == 0: return false
  # 127.0.0.0/8 (loopback)
  if a == 127: return false
  # 224.0.0.0/4 (multicast) and 240.0.0.0/4 (reserved/broadcast)
  if a >= 224: return false
  not isPrivateIp(ip)

proc isPublicIpv6(ip: string): bool =
  ## True only for globally routable IPv6 addresses.
  ## Rejects: loopback (::1), link-local (fe80::/10), multicast (ff00::/8),
  ## unique-local (fc00::/7), unspecified (::), and non-IPv6.
  if ip.len == 0 or ':' notin ip:
    return false
  try:
    let words = parseIpv6Words(ip)
    # Unspecified (::)
    var allZero = true
    for w in words:
      if w != 0: allZero = false
    if allZero: return false
    # Loopback (::1)
    var isLoopback = true
    for i in 0 ..< 7:
      if words[i] != 0: isLoopback = false
    if isLoopback and words[7] == 1: return false
    # Link-local (fe80::/10)
    if (words[0] and 0xFFC0'u16) == 0xFE80'u16: return false
    # Unique-local (fc00::/7)
    if (words[0] and 0xFE00'u16) == 0xFC00'u16: return false
    # Multicast (ff00::/8)
    if (words[0] and 0xFF00'u16) == 0xFF00'u16: return false
    return true
  except CatchableError:
    return false

proc isRoutableIp(ip: string): bool =
  ## True for globally routable IPv4 or IPv6 addresses.
  if ':' in ip:
    isPublicIpv6(ip)
  else:
    isPublicIpv4(ip)

proc grantedPort(mgr: NatManager, proto: MappingProto, internal: uint16): uint16 =
  if mgr == nil or internal == 0: return
  for i in countdown(mgr.mappings.high, 0):
    let mapping = mgr.mappings[i]
    if mapping == nil or mapping.proto != proto or mapping.internalPort != internal or
       mapping.externalPort == 0: continue
    when compiles(mapping.isActive):
      if not mapping.isActive: continue
    else:
      if mapping.createdAt <= 0 or mapping.natProto == npNone or
          (if mapping.lifetime == 0: mapping.natProto != npUpnpIgd
           else: epochTime() >= mapping.createdAt + mapping.lifetime.float): continue
    return mapping.externalPort

proc forwardedPort(mgr: NatManager, proto: MappingProto, bound: uint16): uint16 =
  result = mgr.grantedPort(proto, bound)
  if result != 0 and (mgr.doubleNat or mgr.outerMgr != nil):
    # Both leases must form a continuous path through the two gateways.
    result = mgr.outerMgr.grantedPort(proto, result)

proc publicListenPort(mgr: NatManager, bound: uint16, proto = mpTcp): uint16 =
  let port = mgr.forwardedPort(proto, bound)
  if port != 0: port else: bound

proc publicListenPort(client: TorrentClient): uint16 =
  client.natMgr.publicListenPort(client.config.listenPort,
    if client.config.disableIncomingPeers: mpUdp else: mpTcp)

proc advertisedPort(mgr: NatManager, bound: uint16, address: string, proto = mpTcp): uint16 =
  # A gateway's public IPv4 mapping does not change LAN or native IPv6 ports.
  if mgr != nil and isPublicIpv4(unmapIpv4(address)): mgr.publicListenPort(bound, proto)
  else: bound

proc advertisedPort(client: TorrentClient, address: string): uint16 =
  client.natMgr.advertisedPort(client.config.listenPort, address,
    if client.config.disableIncomingPeers: mpUdp else: mpTcp)

proc trackerParams(client: TorrentClient, swarm = srPrimary): AnnounceParams =
  let bound = client.config.listenPort
  let mgr = client.natMgr
  result = defaultAnnounceParams(client.metainfo.info, client.peerId, bound)
  result.route = client.config.route
  result.disableTrackerIpHints = client.config.disableTrackerIpHints
  result.disableTrackerUrlData = client.config.disableTrackerUrlData
  result.infoHash = client.swarmHash(swarm)
  if mgr != nil:
    # Discovery or renewal may finish while DNS or a connection is pending.
    # Observe the current lease at send time without polling the tracker early.
    let proto = if client.config.disableIncomingPeers: mpUdp else: mpTcp
    result.resolvePort = proc(ip: string): uint16 {.gcsafe.} =
      mgr.advertisedPort(bound, ip, proto)

proc ownTransports(client: TorrentClient, address: string, port: uint16): set[TransportKind] =
  ## TCP and UDP can have independent bindings and router leases. A peer
  ## behind the same gateway may legitimately use our UDP number for TCP.
  if port == 0: return
  let ip = unmapIpv4(address)
  if ip.len == 0: return
  let udp = if client.config.enableUtp and client.utpMgr != nil and not client.utpMgr.closed:
              client.utpMgr.port.uint16
            else: 0'u16
  if client.natMgr != nil and ip == client.natMgr.externalIp:
    if not client.config.disableIncomingPeers and port == client.publicListenPort(): result.incl(ptTcp)
    if client.config.disableIncomingPeers and udp != 0 and port == client.publicListenPort():
      result.incl(ptUtp)
    if udp != 0 and port == client.natMgr.forwardedPort(mpUdp, udp): result.incl(ptUtp)
    if ip != client.natMgr.localIp: return
  if port != client.config.listenPort and port != udp: return
  var local = ip in ["127.0.0.1", "::1"] or ip == client.config.route.bindAddress or
    (client.natMgr != nil and client.natMgr.localIp == ip)
  if not local and isIpv6(ip):
    try:
      let host = canonicalizeIpv6(ip)
      local = host == "::1" or host == client.config.route.bindAddress or
        (client.localIpv6.len > 0 and host == canonicalizeIpv6(client.localIpv6))
    except ValueError:
      return
  if local:
    if not client.config.disableIncomingPeers and port == client.config.listenPort: result.incl(ptTcp)
    if port == udp: result.incl(ptUtp)

proc isOwnAddress(client: TorrentClient, address: string, port: uint16): bool =
  client.ownTransports(address, port) != {}

proc selfDial(own: set[TransportKind], source: PeerSource, flags: uint8): bool =
  # A BEP 55 dial is uTP-only. Ordinary candidates can fall back to TCP.
  if source == srcHolepunch: return ptUtp in own
  ptTcp in own or (ptUtp in own and
    (flags and (uint8(pexUtp) or uint8(pexHolepunch))) != 0)

proc queuedSelfDial(client: TorrentClient, own: set[TransportKind], key: string,
                    source: PeerSource, flags: uint8, tcpOnly: bool): bool {.inline.} =
  # A gateway lease can change while the referral waits. Only a PEX dial
  # should inherit its current transport report for the self check.
  if source == srcPex and not tcpOnly and ptUtp in own:
    return own.selfDial(source, flags or client.pexPeerFlags.getOrDefault(key))
  own.selfDial(source, flags)

proc closePeerStream(client: TorrentClient, key: string) =
  ## Close a peer's stream safely (non-CPS helper to avoid field access in CPS env).
  if key in client.peers:
    client.peers[key].closeStream()

proc shouldAcceptDhtAddress(client: DhtService, ip: string): bool =
  let endpoint = unmapIpv4(ip)
  if client.bindAddress in ["127.0.0.1", "::1"]: return endpoint == client.bindAddress
  if client.bindAddress.len > 0 and client.bindAddress.isIpv6 != endpoint.isIpv6:
    return false
  isRoutableIp(endpoint)

proc shouldAcceptDhtNode(client: DhtService, nodeId: NodeId, ip: string): bool =
  ## Accept DHT nodes permissively. BEP 42 secure node IDs are optional;
  ## most real DHT nodes don't implement BEP 42, so strict enforcement
  ## starves the routing table and prevents finding the swarm.
  ## We still generate BEP 42-compliant IDs for ourselves.
  if not client.shouldAcceptDhtAddress(ip): return false
  # Reject zero/all-ones node IDs (clearly invalid)
  var allZero = true
  var allOnes = true
  for b in nodeId:
    if b != 0: allZero = false
    if b != 0xFF: allOnes = false
  if allZero or allOnes:
    return false
  return true

proc encodeLtDonthave(pieceIdx: int): string =
  ## libtorrent lt_donthave payload: 4-byte piece index (big-endian).
  var payload = ""
  payload.writeUint32BE(uint32(pieceIdx))
  payload

proc decodeLtDonthave(payload: string): int =
  if payload.len < 4:
    return -1
  int(readUint32BE(payload, 0))

proc `<`(a, b: PendingPeer): bool {.inline.} =
  if a.priority == b.priority: a.order < b.order
  else: a.priority < b.priority

proc popPendingPeer(client: TorrentClient, index = 0): PendingPeer =
  if index == 0:
    result = client.pendingPeers.pop()
  else:
    result = client.pendingPeers[index]
    client.pendingPeers.del(index)
  client.pendingPeerKeys.del(result.key)

proc removePendingPeer(client: TorrentClient, key: string) =
  # Explicit rendezvous is rare. Normal queue pops need no linear search.
  if key notin client.pendingPeerKeys: return
  for i in 0 ..< client.pendingPeers.len:
    if client.pendingPeers[i].key == key:
      client.pendingPeers.del(i)
      client.pendingPeerKeys.del(key)
      client.forgetPeerRoutes(key)
      return

proc endpointPriority(client: TorrentClient, ip: string, port: uint16,
                      source: PeerSource): uint32 =
  # Use the address visible to this peer. The IPv4 address supplied by
  # the NAT manager cannot be paired with an IPv6 endpoint.
  var local = ""
  var listen = client.config.listenPort
  if isIpv6(ip):
    local = client.localIpv6
  elif client.natMgr != nil:
    let nat = client.natMgr
    if source != srcLsd and isPublicIpv4(nat.externalIp):
      local = nat.externalIp
      if ip == local: listen = client.publicListenPort()
    else:
      local = nat.localIp
  if local.len == 0: return UnknownPeerPriority
  try:
    return peerPriority(local, ip, listen, port)
  except ValueError:
    return UnknownPeerPriority

const DiscoverySources = {srcDht, srcPex, srcLsd, srcHolepunch, srcManual, srcMagnet}

proc peerSourceAllowed(client: TorrentClient, source: PeerSource): bool {.inline.} =
  not (client.isPrivate and source in DiscoverySources) and
    not (source == srcMagnet and client.config.disableMagnetPeers)

proc freePeerSlots(client: TorrentClient): int {.inline.} =
  min(MaxHalfOpen - client.halfOpenCount,
      client.config.maxPeers - client.connectedPeerCount - client.halfOpenCount)

proc fitsRendezvous(client: TorrentClient, key, ip: string, tcpOnly: bool, incoming = false): bool {.inline.} =
  # Call only after checking physical capacity. Protect both the pending
  # handshake and its one-per-IP allowance, including when slots are spare.
  for slot in client.rendezvousSlots:
    if key == slot.key: return not tcpOnly and (incoming or not slot.accepting)
    if ip == slot.ip: return false
  client.freePeerSlots > client.rendezvousSlots.len

include "./private/peer_policy.nim.inc"
include "./private/seed_discovery.nim.inc"

proc localMagnetIp(ip: string): bool =
  # Never admit link-local, multicast, unspecified or broadcast endpoints.
  if ':' in ip:
    try:
      let words = parseIpv6Words(ip)
      return canonicalizeIpv6(ip) == "::1" or (words[0] and 0xfe00'u16) == 0xfc00'u16
    except ValueError:
      return false
  let v4 = parseIpv4(ip)
  v4[0] in [10'u8, 127'u8] or (v4[0] == 172 and int(v4[1]) in 16..31) or
    (v4[0] == 192 and v4[1] == 168)

proc failedOn(client: TorrentClient, swarm: SwarmRoute): var Table[string, float] =
  if swarm == srAlternate: return client.alternateFailures
  return client.failedPeers

proc supportsPeerFamily(client: TorrentClient, ip: string): bool {.inline.} =
  # A directly bound TCP/uTP pair only serves its selected family. A proxy
  # can still connect to a different family on the far side of the tunnel.
  client.config.route.bindAddress.len == 0 or client.config.route.isProxied or
    client.config.route.bindAddress.isIpv6 == ip.isIpv6

proc probeEndpoint(client: TorrentClient, ip: string): bool =
  # A service explicitly scoped to a loopback fixture must stay there,
  # even if a referral advertises an otherwise valid public endpoint.
  let address = client.dht.bindAddress
  if address in ["127.0.0.1", "::1"]: return ip == address
  publicTrackerAddress(ip)

proc changingOwner(p: PeerConn): bool {.inline.} =
  p != nil and (p.state in {psConnecting, psHandshaking, psDisconnected} or p.commands.isClosed)

proc redundantBusyPort(client: TorrentClient, ip: string, swarm: SwarmRoute): int =
  # When a full queue would reject a free host, prefer the best automatic
  # fallback on each transient IP. Keep manual, retry and multi-route hints.
  result = -1
  if client.metadataWindow != nil or client.layerExchange != nil or
      client.peerKeysCached.len == 0 or client.uniquePendingOrder == client.nextPendingOrder: return
  # Most full heaps have no repeated IP. Remember only that negative
  # result. Every insertion of a new endpoint advances nextPendingOrder.
  var seen: HashSet[string]
  for i in 0 ..< client.pendingPeers.len:
    if seen.containsOrIncl(client.pendingPeers[i].ip): break
  if seen.len == client.pendingPeers.len:
    client.uniquePendingOrder = client.nextPendingOrder
    return
  var keep: Table[string, int]
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if p == nil: continue
    if p.ip == ip: return
    if p.changingOwner: keep[p.ip] = -1
  if keep.len == 0: return
  for i in 0 ..< client.pendingPeers.len:
    let p {.cursor.} = client.pendingPeers[i]
    if p.swarm != swarm or p.ip notin keep or p.tcpOnly or
        p.source notin {srcTracker, srcDht, srcPex, srcLsd} or
        p.dialKind == sdkReferral or p.key in client.otherPeerRoutes or
        (p.ip, p.port) in client.peerHints: continue
    var discardablePort = i
    let best = keep[p.ip]
    if best < 0 or p < client.pendingPeers[best]:
      keep[p.ip] = i
      discardablePort = best
    if discardablePort >= 0 and
        (result < 0 or client.pendingPeers[result] < client.pendingPeers[discardablePort]):
      result = discardablePort

proc replaceableSeedProbe(client: TorrentClient, p: PendingPeer): bool =
  if not p.speculative or p.key in client.otherPeerRoutes or (p.ip, p.port) in client.peerHints:
    return false
  for slot in client.rendezvousSlots:
    if slot.key == p.key: return false
  true

proc queuePeerIfNeeded(client: TorrentClient, address: string, port: uint16,
                       source: PeerSource, pexFlags: uint8 = 0'u8,
                       swarm = srPrimary, tcpOnly = false, flagsPresent = false,
                       smallUpdate = false, roster = prNone): bool =
  ## Queue a peer for connection. Rejects invalid ports, non-routable IPs
  ## (except LSD which discovers local peers), and enforces MaxPendingPeers cap.
  if port == 0:
    return false  # Invalid port
  if swarm == srAlternate and not client.hasAlternate: return false
  if not client.peerSourceAllowed(source): return false
  let ip = unmapIpv4(address)
  if not client.supportsPeerFamily(ip): return false
  if client.peerIpBlocked(ip): return false
  if client.ownTransports(ip, port).selfDial(source, pexFlags):
    return false  # Self-connection — our own listen address
  if client.metadataProbe:
    if source != srcDht or not client.probeEndpoint(ip): return false
  elif source == srcDht and client.config.route.bindAddress in ["127.0.0.1", "::1"]:
    # A local-only peer route can use a matching local-only DHT. Binding
    # just the DHT socket never grants access to loopback peer endpoints.
    if client.dht == nil or ip != client.config.route.bindAddress or
        ip != client.dht.bindAddress: return false
  elif source notin {srcLsd, srcManual} and not isRoutableIp(ip) and
      not (source == srcMagnet and client.config.allowLocalMagnetPeers and localMagnetIp(ip)):
    return false  # Non-routable IP — would fail to connect
  let endpoint = canonicalPeerAddress(ip, port)
  let pKey = endpoint.key
  let hasReport = source == srcPex and (flagsPresent or pexFlags != 0)
  let downloaderHint = hasReport and (pexFlags and uint8(pexSeedOnly)) == 0
  # Skip known seeders when seeding — prevents re-queuing evicted seeders
  # that tracker/DHT/PEX keep rediscovering (the main source of churn).
  if source != srcManual and client.deferKnownSeed(pKey, freshHint = downloaderHint):
    return false
  if pKey in client.failedOn(swarm) and epochTime() - client.failedOn(swarm)[pKey] < PeerBackoffSec:
    return false
  let live = client.peers.getOrDefault(pKey)
  if live != nil or pKey in client.pendingPeerKeys:
    let existing = if live != nil: client.swarmFor(live.infoHash)
                   else: client.pendingPeerKeys[pKey]
    if live == nil and source == srcPex and (hasReport or smallUpdate) and
        swarm == existing and client.state == csSeeding:
      # A tracker or DHT can get there first. Keep its authorization,
      # priority and FIFO position while updating the referral evidence.
      for i in 0 ..< client.pendingPeers.len:
        if client.pendingPeers[i].key == pKey:
          var entry = client.pendingPeers[i]
          let previousKind = entry.dialKind
          if hasReport:
            let recent = downloaderHint and (smallUpdate or entry.recentReferral)
            if entry.downloaderHint == downloaderHint and entry.pexFlags == pexFlags and
                entry.recentReferral == recent: break
            entry.downloaderHint = downloaderHint
            entry.pexFlags = pexFlags
            entry.recentReferral = recent
          elif not entry.seedOnlyHint and not entry.recentReferral:
            # A newly reported contact can already be deep in a DHT or
            # tracker roster. Missing flags never erase explicit evidence.
            entry.recentReferral = true
          else:
            break
          entry.roster = prNone
          client.pendingPeers.del(i)
          client.pendingPeers.push(entry)
          if entry.dialKind != previousKind or entry.dialKind == sdkReferral:
            client.wakeDials()
          break
    if source == srcTracker and swarm == existing and client.metadataWindow != nil:
      client.metadataWindow.confirmedRoutes[pKey] = swarm
    if source == srcTracker and swarm == existing and
        ((client.metadataWindow != nil and client.metadataWindow.hasExplicitPeers) or
         (client.peerHints.len != 0 and (ip, port) in client.peerHints)):
      # A tracker can independently confirm an earlier explicit or cached
      # contact. Its authorization survives a private metadata transition
      # or cache expiry only for this exact endpoint and swarm.
      if live != nil:
        if live.source in {srcMagnet, srcManual, srcUnknown}: live.source = srcTracker
      else:
        for i in 0 ..< client.pendingPeers.len:
          if client.pendingPeers[i].key == pKey:
            if client.pendingPeers[i].source in {srcMagnet, srcManual, srcUnknown}:
              var pending = client.pendingPeers[i]
              client.pendingPeers.del(i)
              pending.source = srcTracker
              client.pendingPeers.push(pending)
            break
    # One connection per endpoint. If a tracker returned a stale route,
    # retain a separately advertised alternative until the first dial ends.
    if client.hasAlternate and swarm != existing and
        (pKey notin client.otherPeerRoutes or source == srcTracker):
      client.otherPeerRoutes[pKey] = PeerRoute(swarm: swarm, source: source, flags: pexFlags)
    return false
  let recentReferral = smallUpdate and (not hasReport or downloaderHint)
  if client.pendingPeers.len >= MaxPendingPeers:
    # A single tracker reply can fill the entire heap. Keep one place for
    # the first endpoint in the other swarm without increasing the bound.
    let favorReferral = client.state == csSeeding and downloaderHint and not client.isPrivate
    let liveDelta = client.state == csSeeding and source == srcPex and recentReferral and
      client.config.enablePex and client.metadataWindow == nil and client.layerExchange == nil
    var worst = -1
    var blind = -1
    var recent = 0
    if client.hasAlternate or favorReferral or liveDelta:
      var sameRoute = false
      var fallback = -1
      for i in 0 ..< client.pendingPeers.len:
        let candidate {.cursor.} = client.pendingPeers[i]
        if candidate.swarm == swarm:
          sameRoute = true
          if not favorReferral and not liveDelta: break
          if favorReferral and candidate.seedOnlyHint and candidate.source != srcManual and
              not candidate.tcpOnly and (worst < 0 or client.pendingPeers[worst] < candidate): worst = i
          # Let at most one burst of small PEX updates displace blind probes
          # in this swarm. Keep explicit hints and introductions intact.
          if liveDelta:
            if candidate.recentReferral: inc recent
            elif (blind < 0 or client.pendingPeers[blind] < candidate) and
                client.replaceableSeedProbe(candidate): blind = i
        elif candidate.source != srcManual and
            (fallback < 0 or client.pendingPeers[fallback] < candidate): fallback = i
      if not sameRoute and client.hasAlternate: worst = fallback
    if worst < 0: worst = client.redundantBusyPort(endpoint.host, swarm)
    if worst < 0 and recent < SeedBurst[sdkReferral]: worst = blind
    if worst < 0: return false
    let replaced = client.pendingPeers[worst].key
    client.removePendingPeer(replaced)
  # Compute once per endpoint. Equal priorities retain discovery order.
  let priority = if source == srcManual: 0'u32 else: client.endpointPriority(ip, port, source)
  inc client.nextPendingOrder
  client.pendingPeers.push(PendingPeer(ip: endpoint.host, port: port, source: source,
    pexFlags: pexFlags, swarm: swarm, tcpOnly: tcpOnly, key: pKey,
    downloaderHint: downloaderHint, recentReferral: recentReferral, roster: roster,
    priority: priority, order: client.nextPendingOrder))
  client.pendingPeerKeys[pKey] = swarm
  client.wakeDials()
  true

include "./private/client_peer_cache.nim.inc"

proc holepunchEnabled(client: TorrentClient): bool =
  not client.isPrivate and client.config.enableHolepunch and client.config.enableUtp

proc validRelayEndpoint(ip: string, port: uint16, relay: PeerConn): bool =
  # Apply the same reachability rules to advertisements and invitations.
  port != 0 and (isRoutableIp(ip) or (ip in ["127.0.0.1", "::1"] and relay != nil and
    (relay.ip.startsWith("127.") or relay.ip == "::1")))

proc acceptsFinalExtension(client: TorrentClient, peer: PeerConn, name: string,
                           hpLocalId: ExtensionId = 0): bool =
  # The reader can reach EOF before the client consumes pekConnected or
  # the extension handshake. Only use contacts from a negotiated session
  # whose mapping, swarm and authorization are still current.
  let local = peer.extensions.localId(name)
  client.state in {csDownloading, csSeeding} and not client.metadataProbe and
    (peer.wasConnected or peer.handshakeComplete) and peer.peerSupportsExtensions and
    not peer.closedByPolicy and not peer.slotRotated and not client.peerIpBlocked(peer.ip) and
    local != 0 and client.localExtensions.localId(name) == local and
    (if hpLocalId != 0: name == UtHolepunchName and local == hpLocalId
     else: peer.extensions.supportsExtension(name)) and
    client.swarmHash(client.swarmFor(peer.infoHash)) == peer.infoHash

proc processPexPeers(client: TorrentClient, peers: seq[CompactPeer],
                     flags: seq[uint8], relayKey: string, nowTs = epochTime()) =
  ## Process PEX added peers — shared logic for IPv4 and IPv6 (BEP 11).
  let relay = client.peers.getOrDefault(relayKey)
  let swarm = if relay != nil: client.swarmFor(relay.infoHash) else: srPrimary
  let canRelay = client.holepunchEnabled and relay != nil and relay.state == psActive and
    relay.extensions.supportsExtension(UtHolepunchName)
  # A second large roster can sit behind minutes of speculative dials.
  # Probe both ends and the middle within the existing referral budget.
  # Do not let a repeated bulk list promote all its previous endpoints.
  let sampleRoster = client.state == csSeeding and flags.len == 0 and
    peers.len > 4 and client.pendingPeers.len >= SeedHalfOpen
  var pidx = 0
  while pidx < peers.len:
    let added = peers[pidx]
    let pFlags = if pidx < flags.len: flags[pidx] else: 0'u8
    pidx += 1
    let ip = unmapIpv4(added.ip)
    if not client.supportsPeerFamily(ip) or client.peerIpBlocked(ip) or
        not validRelayEndpoint(ip, added.port, relay) or
        client.ownTransports(ip, added.port).selfDial(srcPex, pFlags): continue
    let pk = peerKey(ip, added.port)
    if pidx <= flags.len and relay != nil and relay.state == psActive:
      client.updatePexTransport(pk, relayKey, pFlags)
    if canRelay and (pFlags and uint8(pexHolepunch)) != 0:
      client.hp.recordRelay(pk, relayKey, nowTs)
    elif pidx <= flags.len and client.hp.hasRelay(pk):
      client.hp.removeRelay(pk, relayKey)
    # A dial can be in flight on the other hash. Let the queue remember
    # its alternative without counting a duplicate endpoint as a new peer.
    let roster = if not sampleRoster: prNone
                 elif pidx == 1 or pidx == (peers.len + 1) div 2 or pidx == peers.len: prSample
                 else: prBacklog
    # Resolve transport hints at dial time. A queued copy could survive
    # a flag withdrawal, a PEX drop or the reporting peer's disconnect.
    if client.queuePeerIfNeeded(ip, added.port, srcPex, pFlags and not PexTransportMask, swarm,
        flagsPresent = pidx <= flags.len, smallUpdate = peers.len <= 4, roster = roster):
      client.pexPeersReceived += 1
      if relay != nil and (pFlags and uint8(pexSeedOnly)) == 0:
        relay.lastUsefulPexAt = nowTs

proc canUseTransportPort(peer: PeerConn): bool =
  # Incoming TCP uses a temporary source port. Only BEP 10's p tells us
  # where that peer listens, and a later zero withdraws that information.
  peer.port != 0 and (peer.transport == ptUtp or (peer.transport == ptTcp and not peer.inbound))

proc holepunchPort(peer: PeerConn): uint16 =
  if peer.transport == ptWebRtc: return 0
  if peer.transport == ptUtp: return peer.port
  if peer.remoteListenPort != 0: return peer.remoteListenPort
  if peer.canUseTransportPort: return peer.port

proc matchesEndpoint(peer: PeerConn, port: uint16): bool =
  peer.transport != ptWebRtc and
    (peer.remoteListenPort == port or (peer.canUseTransportPort and peer.port == port))

proc findConnectedPeerByEndpoint(client: TorrentClient, ip: string, port: uint16): PeerConn =
  ## Find an active peer using either transport port or advertised ext-handshake port.
  ## Only returns peers in psActive state to avoid stale/connecting entries blocking lookups.
  if ip.len == 0 or port == 0:
    return nil
  let endpoint = canonicalPeerAddress(ip, port)
  let direct = endpoint.key
  if direct in client.peers:
    let p = client.peers[direct]
    if p.state == psActive and p.matchesEndpoint(port):
      return p
  let fpKeys = client.snapshotPeerKeys()
  var fpi = 0
  while fpi < fpKeys.len:
    let fk = fpKeys[fpi]
    fpi += 1
    if fk notin client.peers:
      continue
    let p = client.peers[fk]
    if p.state == psActive and p.ip == endpoint.host:
      if p.matchesEndpoint(port):
        return p
  nil

proc isPeerQueued(client: TorrentClient, ip: string, port: uint16): bool =
  peerKey(ip, port) in client.pendingPeerKeys

proc isSelectedPiece(client: TorrentClient, pieceIdx: int): bool =
  if pieceIdx < 0:
    return false
  if client.selectedPiecesMask.len == 0:
    return true
  if pieceIdx >= client.selectedPiecesMask.len:
    return false
  client.selectedPiecesMask[pieceIdx]

proc selectedFile(client: TorrentClient, index: int, priority: string): bool {.inline.} =
  priority != "skip" and (client.selectedFiles.len == 0 or index in client.selectedFiles)

proc initialFileSelection(client: TorrentClient): seq[bool] =
  if client.selectedFiles.len == 0 and client.filePriorities.len == 0: return
  result = newSeq[bool](client.metainfo.info.files.len)
  for i in 0 ..< result.len:
    result[i] = client.selectedFile(i, client.filePriorities.getOrDefault(i, "normal"))

proc buildSelectedPiecesMask(client: TorrentClient) =
  # File selection can change before workers start as well as during a
  # transfer. An adjacent file may still need the same boundary piece.
  if client.playback.window.active:
    let fi = client.playback.window.fileIndex
    if not client.selectedFile(fi, client.filePriorities.getOrDefault(fi, "normal")):
      client.resetStream()
      client.playback = PlaybackSchedule()
  client.streamPriority.files.setLen(0)
  defer:
    if client.streamPriority.files.len > 0 or client.playback.window.automatic:
      client.advanceStreamPriority(restart = true)
  client.webSearchStart = default(array[3, int])
  client.skippedPieceCount = 0
  client.selectedBytes = 0
  client.selectedVerifiedBytes = 0
  client.sequentialPiecesMask.setLen(0)
  if client.pieceMgr == nil:
    client.selectedPiecesMask.setLen(0)
    client.highPriorityPiecesMask.setLen(0)
    return
  client.selectedPiecesMask = newSeq[bool](client.pieceMgr.totalPieces)
  client.highPriorityPiecesMask = newSeq[bool](client.pieceMgr.totalPieces)
  # Default: select all pieces when no file filter is active.
  if client.selectedFiles.len == 0 and client.filePriorities.len == 0:
    for i in 0 ..< client.selectedPiecesMask.len:
      client.selectedPiecesMask[i] = true
      client.highPriorityPiecesMask[i] = false
    return

  let pieceLen = client.metainfo.info.pieceLength
  client.skippedPieceCount = client.pieceMgr.totalPieces
  var fileStart: int64 = 0
  for fi in 0 ..< client.metainfo.info.files.len:
    let f = client.metainfo.info.files[fi]
    let priority = client.filePriorities.getOrDefault(fi, "normal")
    let selected = client.selectedFile(fi, priority)
    if selected and priority == "sequential" and client.sequentialPiecesMask.len == 0:
      client.sequentialPiecesMask.setLen(client.pieceMgr.totalPieces)
    if selected:
      let startPiece = int(fileStart div int64(pieceLen))
      let endOff = fileStart + f.length - 1
      if endOff >= fileStart:
        let endPiece = int(endOff div int64(pieceLen))
        if priority == "stream" and not client.config.shareMode:
          client.streamPriority.files.add(StreamFile(index: fi, startByte: fileStart,
            past: min(endPiece + 1, client.pieceMgr.totalPieces)))
        for pi in startPiece .. min(endPiece, client.selectedPiecesMask.len - 1):
          if not client.selectedPiecesMask[pi]:
            # Adjacent selected files share their boundary piece.
            client.selectedPiecesMask[pi] = true
            dec client.skippedPieceCount
            let length = client.pieceMgr.pieces[pi].totalLength
            client.selectedBytes += length
            if client.pieceMgr.pieces[pi].state == psVerified:
              client.selectedVerifiedBytes += length
          if priority == "sequential":
            client.sequentialPiecesMask[pi] = true
          elif priority == "high":
            client.highPriorityPiecesMask[pi] = true
    fileStart += f.length + f.padLength

proc hasSkippedPieces(client: TorrentClient): bool {.inline.} =
  client.skippedPieceCount > 0

proc payloadBytesReceived*(client: TorrentClient): int64 =
  ## Piece payload received in this session, including web seeds and retries.
  ## Independent of local data found at startup or during disk checks.
  client.peerBlockBytes + client.webSeedBytes

proc wantedBytes*(client: TorrentClient): int64 =
  ## Piece bytes needed by selected files, including shared boundary pieces
  ## once. No metadata or no selected data yields zero.
  if client.pieceMgr == nil: 0'i64
  elif client.hasSkippedPieces: client.selectedBytes
  else: client.pieceMgr.info.totalLength

proc wantedBytesRemaining*(client: TorrentClient): int64 =
  ## Unverified bytes in the selected pieces. Updated at commit and recheck.
  if client.pieceMgr == nil: 0'i64
  elif client.hasSkippedPieces: client.selectedBytes - client.selectedVerifiedBytes
  else: client.pieceMgr.bytesRemaining

proc needsBlocks(client: TorrentClient): bool {.inline.} =
  # Scheduler only, under mtx. refreshSelection drops deselected candidates
  # before any refill, so every pending byte is part of the current selection.
  # They remain unverified in public progress and tracker "left" until committed.
  let pending = if client.disk == nil: 0 else: client.disk.ordinaryBytes
  let remaining = client.wantedBytesRemaining - pending
  remaining > 0 and (client.pieceMgr.optimisticCount == 0 or
                     remaining > client.pieceMgr.optimisticBytes)

proc wantedComplete*(client: TorrentClient): bool =
  ## True for a nonempty selection with all required pieces verified.
  ## This can be true before the entire torrent is ready to seed.
  client.wantedBytes > 0 and client.wantedBytesRemaining == 0

proc wantedProgress*(client: TorrentClient): float =
  ## Verified fraction of selected piece bytes, or zero for an empty selection.
  let size = client.wantedBytes
  if size == 0: 0.0
  else: (size - client.wantedBytesRemaining).float / size.float

proc unregisterLsd(client: TorrentClient) =
  let dispatcher = client.config.sharedLsd
  if dispatcher == nil or not client.lsdRegistered: return
  for hash in client.lsdHashes:
    if dispatcher.byHash.getOrDefault(hash) == client: dispatcher.byHash.del(hash)
  client.lsdRegistered = false

proc releaseLsdSocket(client: TorrentClient) =
  client.unregisterLsd()
  if client.lsdSock != nil and client.config.sharedLsdSock == nil:
    client.lsdSock.close()

proc retirePeer(peer: PeerConn) =
  ## Detach borrowed wire counters and stop any in-flight dial or handshake.
  peer.torrentWireDownloaded = nil
  peer.torrentWireUploaded = nil
  peer.commands.close()
  peer.closeStream()

include "./private/peer_controls.nim.inc"

proc wakePex(client: TorrentClient) =
  # One signal per batch. Until the next sweep, further changes are
  # automatically included, even if they arrive before the worker sleeps.
  let wake = move(client.pexWake)
  if wake != nil: wake.complete()

proc applyPrivateProtocolGating(client: TorrentClient) =
  ## BEP 27: private torrents must disable decentralized/discovery extensions.
  if not client.isPrivate:
    return
  client.magnetPeers.setLen(0)
  client.closeDiscoveryInboxes()
  client.magnetSource = nil
  if client.metainfo.trackersFromMagnet:
    client.metainfo.urlList.setLen(0)
    client.webSeeds.setLen(0)
  client.releaseLsdSocket()
  client.dhtEnabled = false
  client.config.enableDht = false
  client.config.enablePex = false
  client.config.enableLsd = false
  client.config.enableHolepunch = false
  client.config.enableTrackerExchange = false
  client.localExtensions.unregisterExtension(ExtLtTrackers)
  client.localExtensions.localTrackerHash = ""
  client.texCandidates.setLen(0)
  client.texPublic.setLen(0)
  client.texVerified.clear()
  client.texLog = nil
  client.localExtensions.unregisterExtension(UtPexName)
  client.localExtensions.unregisterExtension(UtHolepunchName)
  client.hp = initHolepunchState()
  client.rendezvousSlots.setLen(0)
  client.pexPeerFlags.clear()
  client.pexReports.clear()
  client.pexTargets.clear()
  reset(client.lastPex)
  client.sentPex.clear()
  client.wakePex()
  client.utpReconnectState.clear()
  client.utpReconnectInProgress.clear()
  client.utpReconnectCooldown.clear()

  # A magnet can become private after discovery has populated the queue.
  # Preserve tracker candidates and their original priority ordering.
  template confirmed(endpoint, route: untyped): bool =
    client.metadataWindow != nil and
      client.metadataWindow.confirmedRoutes.getOrDefault(endpoint, route.otherSwarm) == route
  for key in safeTableKeys(client.otherPeerRoutes):
    if client.otherPeerRoutes[key].source in DiscoverySources:
      client.otherPeerRoutes.del(key)
  var retained: HeapQueue[PendingPeer]
  client.pendingPeerKeys.clear()
  while client.pendingPeers.len > 0:
    var pending = client.pendingPeers.pop()
    let other = client.otherPeerRoutes.getOrDefault(pending.key)
    if pending.source in DiscoverySources:
      if not confirmed(pending.key, pending.swarm):
        if other.source != srcTracker: continue
        client.otherPeerRoutes.del(pending.key)
        pending.swarm = other.swarm
      pending.source = srcTracker
    pending.pexFlags = 0
    pending.downloaderHint = false
    pending.recentReferral = false
    pending.roster = prNone
    retained.push(pending)
    client.pendingPeerKeys[pending.key] = pending.swarm
  client.pendingPeers = move(retained)

  # This runs before rebuilding availability or announcing any file data.
  # Late events are ignored by the normal key and connection generation checks.
  for key in client.snapshotPeerKeys():
    let peer = client.peers[key]
    if peer.source in DiscoverySources or peer.transport == ptWebRtc:
      let other = client.otherPeerRoutes.getOrDefault(key)
      let swarm = client.swarmFor(peer.infoHash)
      let retry = confirmed(key, swarm)
      peer.retirePeer()
      client.releasePeerSlot(key)
      if peer.transport != ptWebRtc:
        # Redial via the tracker, never inherit discovery-only session state.
        if retry: discard client.queuePeerIfNeeded(peer.ip, peer.port, srcTracker, swarm = swarm)
        if other.source == srcTracker:
          discard client.queuePeerIfNeeded(peer.ip, peer.port, srcTracker, swarm = other.swarm)
      continue
    let advertised = peer.extensions.localId(UtPexName) != 0 or
                     peer.extensions.localId(UtHolepunchName) != 0 or
                     peer.extensions.localId(ExtLtTrackers) != 0
    peer.extensions.unregisterExtension(UtPexName)
    peer.extensions.unregisterExtension(UtHolepunchName)
    peer.extensions.unregisterExtension(ExtLtTrackers)
    if advertised and peer.peerSupportsExtensions and peer.state == psActive:
      let update = encodeExtHandshake(peer.extensions, reqq = 0)
      discard peer.commands.trySend(extendedMsg(ExtHandshakeId, update))

iterator activePeers*(client: TorrentClient): PeerConn =
  ## Public iterator over active peer connections (for GUI bridge).
  ## Snapshots keys to avoid table-mutation-during-iteration assertions.
  let apKeys = client.snapshotPeerKeys()
  var api = 0
  while api < apKeys.len:
    let ak = apKeys[api]
    api += 1
    if ak in client.peers:
      let peer = client.peers[ak]
      if peer.state == psActive:
        yield peer

iterator activePeersLocked*(client: TorrentClient): lent PeerConn =
  ## Synchronous telemetry only. Hold client.mtx and do not change the
  ## peer table or suspend while iterating. Use activePeers for mutable scans.
  for key in client.peerKeysCached:
    client.peers.withValue(key, peer):
      if peer[] != nil and peer[].state == psActive:
        yield peer[]

proc dhtNodeCount*(client: DhtService): int =
  ## Number of nodes in both DHT routing tables.
  if client == nil: return 0
  withSpinLock(client.dhtSpinLock):
    result = client.dhtRoutingTable.totalNodes + client.dhtRoutingTable6.totalNodes

proc dhtNodeCount*(client: TorrentClient): int =
  ## Shared routing-table size for an eligible client, zero for disabled or private clients.
  if client.dhtEnabled and not client.isPrivate: client.dht.dhtNodeCount else: 0

include "./private/dht_contacts.nim.inc"

proc dhtHealth*(service: DhtService): DhtHealth =
  ## Take an in-memory routing and service health snapshot without starting discovery.
  if service == nil: return
  withSpinLock(service.dhtSpinLock):
    service.pruneRecentContacts(epochTime())
    result = DhtHealth(nodes4: service.dhtRoutingTable.totalNodes,
      recentContacts: service.recentByEndpoint.len,
      sampleReplies: service.sampleReplies, sampleFailures: service.sampleFailures,
      nodes6: service.dhtRoutingTable6.totalNodes, pending: service.dhtPendingQueries.len,
      storedItems: service.dhtItems.len, storedSwarms: service.dhtPeerStore.peers.len,
      bootstrapAttempts: service.bootstrapAttempts, bootstrapFailures: service.bootstrapFailures,
      readOnly: service.readOnly, lastResponse: service.lastResponse,
      ready: service.bootstrapped and service.ready.finished and not service.stopSignal.finished)

proc dhtHealth*(client: TorrentClient): DhtHealth =
  ## Report shared DHT status only for participating public torrents.
  if client != nil and client.dhtEnabled and not client.isPrivate: result = client.dht.dhtHealth()

proc dhtScrape*(client: TorrentClient): DhtScrape =
  ## Estimate public swarm size from recent lookups without issuing extra queries.
  if client == nil or client.isPrivate or not client.dhtEnabled or client.dht == nil or
      client.dht.features.disableScrape: return
  var filters: DhtFilters
  let now = epochTime()
  withSpinLock(client.dht.dhtSpinLock):
    for route in SwarmRoute:
      if now - client.dhtFilterTimes[route] < 600.0 and filters.mergeFilters(client.dhtFilters[route]):
        result.responses += client.dhtFilterReplies[route]
  result.seeds = round(filters.seeds.estimateScrape()).int
  result.peers = round(filters.peers.estimateScrape()).int

const
  IpFailBackoffSec = 120.0      ## Backoff for IPs with multiple failed connections
  IpFailThreshold = 5           ## Number of failed connections before IP-level backoff
  HolepunchDirectUtpTimeoutMs = 8000 ## Give rendezvous attempts longer than normal uTP fallback
  RendezvousSlotSec = 1.5  # Leave most of each five-second interval for ordinary dials.

proc hasPeerSlot(client: TorrentClient): bool {.inline.} =
  ## Reserve a slot at dial/accept time. All outstanding handshakes could
  ## complete before the next connection loop or peer event runs.
  # A lookup gets a finite dial budget, including failed handshakes.
  (not client.metadataProbe or client.nextConnGeneration.int < client.config.maxPeers) and
    client.freePeerSlots > 0

proc refreshRendezvous(client: TorrentClient, now: float) =
  # Only the brief reply window holds capacity. The longer BEP 55
  # simultaneous-open window can still match a late CONNECT or inbound SYN.
  for i in countdown(client.rendezvousSlots.high, 0):
    let slot {.cursor.} = client.rendezvousSlots[i]
    let relay = client.peers.getOrDefault(slot.via.key)
    let active = if slot.accepting: client.hp.isExpected(slot.key, now)
                 else: relay != nil and relay.state == psActive and
                   relay.connGeneration == slot.via.generation and client.hp.expectedFrom(slot.key, slot.via, now)
    if now < slot.sent or now - slot.sent >= RendezvousSlotSec or not active or
        not client.holepunchEnabled or client.utpMgr == nil or client.utpMgr.closed:
      client.rendezvousSlots.del(i)

proc canAdmitPeer(client: TorrentClient, key: string, ip = "", tcpOnly = false,
                  incoming = false): bool =
  if not client.hasPeerSlot: return false
  if client.rendezvousSlots.len == 0: return true
  client.refreshRendezvous(epochTime())
  let host = if ip.len > 0: ip else: peerIpFromKey(key)
  client.fitsRendezvous(key, host, tcpOnly, incoming)

include "./private/dht_ports.nim.inc"

proc queueHolepunch(peer: PeerConn, msg: HolepunchMsg): bool

proc askRelay(client: TorrentClient, relay: PeerConn, key, ip: string, port: uint16,
              now: float, blind = false): bool =
  # Bound the two outbound paths together. Rotate speculative DHT lookups
  # away from a relay even when the next guess is for a different endpoint.
  client.hp.mayRequest(key, relay.cachedAddr, now, blind) and
    relay.queueHolepunch(rendezvousMsg(ip, port))

proc raceIntroduction(client: TorrentClient, peer: PeerConn, now: float) =
  # This direct dial has already passed admission and owns its slot.
  # Ask for a simultaneous open without allocating another socket or slot.
  if peer.source notin {srcDht, srcPex} or peer.utpManager == nil or peer.utpManager.closed or
      not client.holepunchEnabled or client.config.route.isProxied or
      client.state notin {csDownloading, csSeeding} or client.metadataWindow != nil or
      client.metadataProbe or client.config.metadataOnly or peer.duringRendezvous: return
  let key = peer.cachedAddr
  if key in client.utpReconnectInProgress or client.hp.isExpected(key, now) or client.hp.isInFlight(key) or
      client.hp.isBackedOff(key, now) or client.peerKeysCached.len == 0: return
  if now - client.raceWindow >= RelayResponseSec or now < client.raceWindow:
    client.raceWindow = now
    client.races = 0
  if client.races >= MaxCandidatesPerCycle: return
  if peer.source == srcDht and not client.dhtEnabled: return
  template eligible(relay: PeerConn): bool =
    relay != nil and relay.state == psActive and relay.wasConnected and
      relay.infoHash == peer.infoHash and relay.ip != peer.ip and
      not relay.closedByPolicy and not relay.slotRotated and
      relay.extensions.supportsExtension(UtHolepunchName) and
      validRelayEndpoint(peer.ip, peer.port, relay) and not client.peerIpBlocked(relay.ip)
  var selected: PeerConn
  var unconfirmed = false
  if client.config.enablePex:
    for candidate in client.hp.relaysFor(key, now):
      let relay = client.peers.getOrDefault(candidate)
      if eligible(relay) and client.askRelay(relay, key, peer.ip, peer.port, now):
        selected = relay
        break
  if selected == nil:
    if peer.source != srcDht or
        (now >= client.lastDhtProbe and now - client.lastDhtProbe < RelayResponseSec):
      return
    # DHT supplies no relay mapping. Rotate through negotiated peers and
    # ask just one per interval. Never turn a guess into a PEX hint.
    for i in 0 ..< client.peerKeysCached.len:
      if client.relayCursor >= client.peerKeysCached.len: client.relayCursor = 0
      let relay = client.peers.getOrDefault(client.peerKeysCached[client.relayCursor])
      inc client.relayCursor
      if eligible(relay) and not client.hp.hasRoute(key, relay.cachedAddr) and
          client.askRelay(relay, key, peer.ip, peer.port, now, blind = true):
        selected = relay
        client.lastDhtProbe = now
        unconfirmed = true
        break
  if selected == nil: return
  inc client.races
  peer.duringRendezvous = true
  client.hp.recordAttempt(key, selected.cachedAddr, now, selected.connGeneration, peer.infoHash, unconfirmed)
  client.recordPeer(key, "Requested holepunch", 0, selected.cachedAddr,
    phase = if unconfirmed: "DHT target · No PEX hint" else: "Advertised by relay via PEX")

proc addPeer(client: TorrentClient, address: string, port: uint16,
             source: PeerSource = srcUnknown,
             pexFlags: uint8 = 0'u8,
             bypassBackoff: bool = false,
             utpConnectTimeoutMs: int = UtpFallbackTimeoutMs,
             swarm: SwarmRoute = srPrimary, tcpOnly = false,
             deferred: ref HashSet[string] = nil): CpsFuture[bool] {.cps.} =
  if client.state in {csStopping, csStopped}: return false
  if swarm == srAlternate and not client.hasAlternate: return false
  if not client.peerSourceAllowed(source): return false
  let endpoint = canonicalPeerAddress(address, port)
  let ip = endpoint.host
  if not client.supportsPeerFamily(ip): return false
  if client.peerIpBlocked(ip): return false
  if source == srcUnknown and client.config.peerCacheDir.len > 0 and
      not client.historyDialAllowed(ip, port): return false
  let key = endpoint.key
  if key in client.peers:
    return false
  if not client.canAdmitPeer(key, ip, tcpOnly):
    return false
  # The gateway may have granted or changed a lease since queue admission.
  let own = client.ownTransports(ip, port)
  if client.queuedSelfDial(own, key, source, pexFlags, tcpOnly): return false
  # A relay-assisted dial bypasses ordinary backoff, never the slot limits.
  if not bypassBackoff or source == srcHolepunch:
    var ipCount: int = 0
    let ipCheckKeys = client.snapshotPeerKeys()
    var ipci = 0
    while ipci < ipCheckKeys.len:
      let pk = ipCheckKeys[ipci]
      ipci += 1
      if peerIpFromKey(pk) == ip:
        ipCount += 1
        if ipCount >= MaxPerIp:
          # Only a transient IP conflict warrants keeping the offer. Index
          # these owners once per blocked slice, never on a successful dial.
          if deferred != nil and client.peers.getOrDefault(pk).changingOwner:
            if deferred[].len == 0:
              for key in ipCheckKeys:
                let owner = client.peers.getOrDefault(key)
                if owner.changingOwner: deferred[].incl(owner.ip)
            deferred[].incl(ip)
          return false
  if not bypassBackoff:
    # IP-level backoff: skip IPs that have failed multiple times
    if ip in client.failedIps:
      let ipFail = client.failedIps[ip]
      if ipFail.count >= IpFailThreshold:
        if epochTime() - ipFail.lastFail < IpFailBackoffSec:
          return false
        client.failedIps.del(ip)
    # Skip known seeders when we're seeding (they can't help us and don't need our data)
    if client.deferKnownSeed(key):
      return false
    # Check connection backoff (port-level)
    if key in client.failedOn(swarm):
      let failTime: float = client.failedOn(swarm)[key]
      if epochTime() - failTime < PeerBackoffSec:
        return false
      client.failedOn(swarm).del(key)  # Backoff expired, allow retry

  let peer = newPeerConn(ip, port, client.swarmHash(swarm),
                         client.peerId, client.peerEvents,
                         client.localExtensions)
  if not client.metainfo.info.usesV1Fallback:
    peer.infoHashV2 = client.metainfo.info.infoHashV2
    peer.alternateHash = client.swarmHash(swarm.otherSwarm)
  client.nextConnGeneration += 1
  peer.connGeneration = client.nextConnGeneration
  peer.source = source
  peer.route = client.config.route
  peer.localMetadataSize = client.rawInfoDict.len
  peer.localDhtPort = client.currentDhtPort(peer.ip)
  peer.bandwidthLimiter = client.bandwidthLimiter
  peer.torrentWireDownloaded = addr client.wireDownloaded
  peer.torrentWireUploaded = addr client.wireUploaded
  # Apply configured encryption mode (BEP 10/MSE policy).
  peer.encryptionMode = client.config.encryptionMode
  # Enable uTP with TCP fallback (BEP 29)
  if not tcpOnly and client.config.enableUtp and client.utpMgr != nil and ptUtp notin own:
    peer.utpManager = client.utpMgr
    if source != srcHolepunch and client.holepunchEnabled and client.hp.expectedOn(key, peer.infoHash):
      peer.duringRendezvous = true
  if utpConnectTimeoutMs > 0:
    peer.utpConnectTimeoutMs = utpConnectTimeoutMs
  peer.localUtpPort = client.advertisedPort(ip)
  # Old PEX hints must not prevent a new TCP-only dial after a remap.
  let flags = client.dialPexFlags(key, pexFlags)
  peer.pexFlags = flags
  peer.pexHasUtp = (flags and uint8(pexUtp)) != 0
  peer.pexHasHolepunch = (flags and uint8(pexHolepunch)) != 0
  peer.priority = client.endpointPriority(peer.ip, port, source)
  if source == srcDht:
    inc client.dhtDials.attempts
    peer.pendingDhtDial = true
  client.raceIntroduction(peer, epochTime())
  # Overlap a TCP fallback only for a few unknown endpoints at startup.
  # Preserve explicit transport choices and simultaneous opens. Exhausted
  # budgets never replenish on a series of failed dials.
  if client.state == csDownloading and not client.metadataProbe and
      not client.config.metadataOnly and client.startupRaces < 4 and
      client.connectedPeerCount + client.halfOpenCount < 4 and
      peer.utpManager != nil and not peer.route.isProxied and not bypassBackoff and
      peer.utpConnectTimeoutMs == UtpFallbackTimeoutMs and source != srcHolepunch and
      not peer.duringRendezvous and not peer.pexHasUtp and not peer.pexHasHolepunch:
    peer.startupRace = true
    inc client.startupRaces
  client.setPeer(key, peer)
  client.halfOpenCount += 1

  # Spawn peer connection as background task
  discard run(peer)
  return true

proc peerIsSeed(client: TorrentClient, peer: PeerConn): bool =
  ## Check if peer has all pieces (is a seeder).
  if client.pieceMgr == nil or peer.peerBitfield.len == 0:
    return false
  peer.peerPieceCount(client.pieceMgr.totalPieces) == client.pieceMgr.totalPieces

proc markPeerAsSeed(client: TorrentClient, peer: PeerConn) =
  ## Mark a peer for seeder eviction if we're seeding and it's not already marked.
  if client.state == csSeeding and peer.markedSeedAt == 0.0:
    peer.markedSeedAt = epochTime()

proc clearSeedMark(client: TorrentClient, peer: PeerConn) =
  if not peer.peerUploadOnly:
    peer.markedSeedAt = 0.0
    client.knownSeeders.del(peer.cachedAddr)

proc cacheMagnetPiece(peer: PeerConn, index: int, available: bool) =
  # With no piece count yet, a bit records a change from the last HAVE_ALL
  # or HAVE_NONE baseline. Bound sparse HAVE and lt_donthave equally.
  if index < 0 or index >= MaxMessageSize * 8: return
  if available == peer.pendingHaveAll:
    clearPiece(peer.peerBitfield, index)
  else:
    let size = (index shr 3) + 1
    if size > peer.peerBitfield.len: peer.peerBitfield.setLen(size)
    setPiece(peer.peerBitfield, index)

proc cacheMagnetAvailability(peer: PeerConn, evt: PeerEvent) =
  # A peer usually sends its bitfield only once, before the BEP 9 exchange.
  # Keep the compressed bits until we know the actual number of pieces.
  peer.pieceInventory = (0, 0)
  case evt.kind
  of pekHaveAll, pekHaveNone:
    peer.pendingHaveAll = evt.kind == pekHaveAll
    peer.peerBitfield.setLen(0)
  of pekBitfield:
    peer.pendingHaveAll = false
    peer.peerBitfield = evt.bitfield
  of pekHave:
    peer.cacheMagnetPiece(evt.haveIndex.int, true)
  else: discard

proc resolveMagnetAvailability(peer: PeerConn, count: int) =
  if not peer.pendingHaveAll and peer.peerBitfield.len == 0:
    peer.pieceInventory = (0, 0)
    return
  peer.peerBitfield.setLen((count + 7) shr 3)
  if peer.pendingHaveAll:
    for b in peer.peerBitfield.mitems: b = not b
    peer.pendingHaveAll = false
  # Clear spare bits in the last byte after expanding a HAVE_ALL.
  if (count and 7) != 0:
    peer.peerBitfield[^1] = peer.peerBitfield[^1] and (0xff'u8 shl (8 - (count and 7)))
  peer.recountPeerPieces(count)

proc updateAvailability(client: TorrentClient, bitfield: seq[byte], add: bool) =
  if client.pieceMgr == nil:
    return
  client.pieceMgr.invalidateCandidates()
  for i in 0 ..< min(client.pieceMgr.totalPieces, client.availability.len):
    if hasPiece(bitfield, i):
      if add:
        client.availability[i] += 1
      elif client.availability[i] > 0:
        client.availability[i] -= 1

proc peerHasNeededSelectedPiece(client: TorrentClient, peer: PeerConn): bool =
  # Cache one matching piece. The HAVE broadcast can skip the intersection
  # until that piece completes, even when many peers share the same data.
  if client.config.shareMode:
    let pi = client.sharePiece - 1
    result = pi >= 0 and client.needsBlocks and client.isSelectedPiece(pi) and
      hasPiece(peer.peerBitfield, pi) and client.pieceMgr.pieces[pi].state in {psPartial, psEmpty}
    peer.interestCandidate = if result: pi + 1 else: -1
    return
  if client.needsBlocks:
    let pi = client.pieceMgr.findNeededPiece(peer.peerBitfield,
      client.selectedPiecesMask, peer.interestCandidate)
    if pi >= 0:
      peer.interestCandidate = pi + 1
      return true
  peer.interestCandidate = -1

proc queueInterest(peer: PeerConn, interested: bool) =
  # The writer can exit between an event and its response. A closed
  # command queue must not terminate dispatch for the entire torrent.
  let msg = if interested: interestedMsg() else: notInterestedMsg()
  if peer.commands.trySend(msg):
    if interested and not peer.amInterested: peer.silentTurns = 0
    peer.amInterested = interested

proc retireInterest(peer: PeerConn) =
  # Don't park the disk completion path behind a slow peer writer. Retry a
  # saturated channel during maintenance, unless a useful HAVE arrives first.
  peer.interestCandidate = -1
  if peer.amInterested: peer.queueInterest(false)

proc uploadOpen(peer: PeerConn): bool {.inline.} =
  peer != nil and peer.state == psActive and peer.commands != nil and not peer.commands.isClosed

proc queueChoke(client: TorrentClient, peer: PeerConn, choke: bool): bool =
  # Peer writers own the stream. The scheduler only enqueues transitions
  # and never changes advertised state on a failed enqueue.
  if not peer.uploadOpen or (peer.slotDraining and not choke): return false
  if peer.amChoking == choke: return true
  if not peer.commands.trySend(if choke: chokeMsg() else: unchokeMsg()): return false
  peer.amChoking = choke
  peer.noteTransition(if choke: ptUploadChoked else: ptUploadOpen)
  if choke:
    # BEP 6 puts CHOKE ahead of rejections. Already queued PIECE replies
    # precede this control and remain owned by the writer.
    client.disk.chokeReads(peer)
  else:
    peer.uploadHistory.dryRounds = 0
    peer.uploadHistory.retrying = false
  true

proc unchokedPeerCount*(client: TorrentClient): int =
  ## Advertised grants, including provisional ones, under the torrent lock.
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer.uploadOpen and not peer.amChoking: inc result

proc slotCeiling(limit: float): int {.inline.} =
  # When a rate is explicitly set, budget a 16 KiB block per second per
  # receiver whenever possible. Always leave room to try one more peer.
  if limit <= 0: MaxUploadSlots
  else: clamp(int(limit / BlockSize.float), 2, MaxUploadSlots)

proc uploadSlotLimit(client: TorrentClient, limit: float): int {.inline.} =
  if client.config.uploadSlots > 0: return min(client.config.uploadSlots, MaxUploadSlots)
  let target = client.uploadControl.target
  min(if target > 0: target else: MaxUnchokedPeers, slotCeiling(limit))

proc uploadSlotLimit*(client: TorrentClient): int =
  ## Current grant budget. The bandwidth limiter still governs every write.
  client.uploadSlotLimit(client.bandwidthLimiter.effectiveRate(Upload))

proc uploadScheduling*(client: TorrentClient): UploadSchedulingStats =
  ## Return the most recent upload decision. Call with client.mtx held.
  client.uploadDecision

proc adaptiveSeed(client: TorrentClient): bool {.inline.} =
  client.state == csSeeding and client.config.uploadSlots == 0 and
    client.config.uploadPolicy != uspRoundRobin

proc wakeUploadCheck(client: TorrentClient) =
  # Batch new demand. Never rank peers inline on the I/O path.
  if client.uploadCheckSoon: return
  client.uploadCheckSoon = true
  let wake = move(client.uploadWake)
  if wake != nil: wake.complete()

proc requestUploadCheck(client: TorrentClient) =
  if client.adaptiveSeed: client.wakeUploadCheck()

proc considerReciprocity(client: TorrentClient, peer: PeerConn) =
  # An interested peer that just delivered its first useful block may be
  # evaluating us in its next unchoke round. Let the usual ranking decide
  # after one short sample. Leave the slot cap and optimistic turn intact.
  if client.state != csDownloading or client.config.uploadSlots != 0 or
      client.config.uploadPolicy != uspReciprocal or client.uploadCheckSoon or
      not peer.amChoking or not peer.peerInterested or peer.peerChoking or
      not peer.amInterested or not peer.uploadOpen or peer.slotDraining or
      peer.uploadRetrySize != 0 or peer.uploadHistory.contributed != 0 or
      peer.contributedBytes == 0: return
  let now = getMonoTime().ticks.float / 1e9
  if now < client.nextReciprocalCheck: return
  client.nextReciprocalCheck = now + ReciprocalCooldownSec
  client.wakeUploadCheck()

proc preferSeedOffer(peer: PeerConn): bool {.inline.} =
  # Try new interest and previously productive receivers before repeating
  # a silent offer. A request we could not admit also demonstrated demand.
  not peer.uploadHistory.sampled or peer.uploadHistory.retrying or
    (peer.uploadHistory.dryRounds == 0 and peer.bytesUploaded > 0)

proc refillUploads(client: TorrentClient, decision: ptr UploadSchedulingStats = nil) =
  # Fill vacancies between rounds without changing the rate snapshots.
  # Proactive seed unchokes yield to peers that actually want data.
  if client.state notin {csDownloading, csSeeding}: return
  var free = if decision != nil: decision.target else: client.uploadSlotLimit
  var idle: array[MaxUploadSlots, PeerConn]
  var idleCount = 0
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer.uploadOpen and not peer.amChoking:
      dec free
      if not peer.peerInterested and idleCount < idle.len:
        idle[idleCount] = peer
        inc idleCount
  let seed = client.adaptiveSeed
  var skipped = false
  for fallback in [false, true]:
    if fallback and not skipped: break
    for key in client.peerKeysCached:
      if free <= 0 and idleCount == 0 and (not seed or client.uploadCheckSoon): return
      let peer = client.peers.getOrDefault(key)
      if not peer.uploadOpen or peer.slotDraining or not peer.peerInterested or not peer.amChoking: continue
      if free <= 0 and idleCount == 0:
        client.requestUploadCheck()
        return
      if peer.uploadRetrySize > 0:
        client.requestUploadCheck()
        continue
      if seed and not peer.preferSeedOffer:
        if not fallback:
          skipped = true
          continue
      elif fallback: continue
      while free <= 0 and idleCount > 0:
        dec idleCount
        if client.queueChoke(idle[idleCount], true):
          inc free
          if decision != nil: inc decision.chokes
      if free > 0 and client.queueChoke(peer, false):
        dec free
        if decision != nil: inc decision.unchokes
      else: client.requestUploadCheck()

proc requestLimit(peer: PeerConn): int {.inline.} =
  # BEP 10 reqq is a ceiling for the entire pipeline, including races.
  if peer.extensions.reqq > 0: min(peer.extensions.reqq, MaxPendingRequests)
  else: MaxPendingRequests

proc requestsHeld(client: TorrentClient, peer: PeerConn): bool {.inline.} =
  # Standby stops every download. A pending queue yield holds refills only
  # on repeatedly silent grants. A healthy newcomer can start immediately.
  client.discoveryStandby or (client.stallUntil.ticks != 0 and
    peer.silentTurns >= SilentTurnLimit and getMonoTime() < client.stallUntil)

proc queueBlock(client: TorrentClient, peer: PeerConn, key: string,
                pi, offset, length: int, overlap = false, now = epochTime()): bool =
  if client.requestsHeld(peer): return false
  if client.config.shareMode and client.sharePiece != pi + 1: return false
  let urgent = overlap or (not client.config.shareMode and client.playback.window.active and
    pi >= client.playback.first and pi < client.playback.past)
  if not client.pieceMgr.canStartPiece(pi, urgent):
    client.partialWaiters = true
    return false
  # Commands are unbounded. Only claim a block if the channel is still open.
  if not peer.commands.trySend(requestMsg(uint32(pi), uint32(offset), uint32(length))):
    return false
  client.pieceMgr.markBlockRequested(pi, offset)
  let sentAt = peer.requestClock(now)
  client.pieceMgr.registerRacer(pi, offset, key, sentAt)
  if peer.activeRequests.len == 0:
    # A peer may have been idle or choked for hours before this request.
    peer.requestProgressAt = sentAt
    peer.startDeliveryWindow(sentAt)
  peer.trackRequest(pi, offset, sentAt, length)
  true

proc nearEndgame(client: TorrentClient): bool {.inline.} =
  # Count work, not only pieces. Hundreds of fully reserved pieces can
  # otherwise leave a fast newcomer idle until a slow queue drains.
  if client.pieceMgr.requestablePieceCount <= client.skippedPieceCount: return true
  if client.hasSkippedPieces:
    let length = client.pieceMgr.info.pieceLength
    length > 0 and (client.wantedBytesRemaining - 1) div length < 20
  else:
    client.pieceMgr.totalPieces - client.pieceMgr.completedCount <= 20

proc inEndgame(client: TorrentClient): bool {.inline.} =
  client.pieceMgr.requestablePieceCount <= client.skippedPieceCount and
    (not client.hasSkippedPieces or client.pieceMgr.inEndgame(client.selectedPiecesMask))

proc canSample(client: TorrentClient, pi: int): bool {.inline.} =
  let pm = client.pieceMgr
  let peers = client.config.optimisticMinAgreePeers
  let blocks = client.config.optimisticMinAgreeBlocks
  pm.trackAgreement and client.config.enableOptimisticVerification and
    client.config.enableRacing and peers >= 2 and
    (client.verifying == nil or not client.verifying.abandoned) and
    (client.disk == nil or client.disk.abandonedCandidates == 0) and
    peers <= pm.raceTracker.maxRacers and blocks > 0 and
    blocks < pm.pieces[pi].blockCount and pm.optimisticCount < MaxOptimisticPieces and
    pm.pieces[pi].totalLength <= MaxOptimisticBytes - pm.optimisticBytes

proc sampleSpacing(client: TorrentClient): int {.inline.} =
  max(SampleSpacing, client.requestMetrics.sampleSpacing)

proc adaptSampling(client: TorrentClient) =
  # Look at whole groups, including the cost of attempts which were
  # cancelled or never produced a matching vote. Never exceed 1/32.
  let cost = client.config.optimisticMinAgreeBlocks *
             max(1, client.config.optimisticMinAgreePeers - 1)
  let previous = client.sampleBaseline
  let metrics = addr client.requestMetrics
  let attempts = (metrics.sampleRequests - previous.sampleRequests) div max(1, cost)
  if attempts < 8: return
  metrics.sampledPieces = client.pieceMgr.sampledVerified
  let benefit = metrics.sampledPieces - previous.sampledPieces
  let bytes = client.peerBlockBytes - client.sampleBaselineBytes
  let excessive = metrics.duplicateBytes - previous.duplicateBytes > bytes div 16 or
                  metrics.sampledBytes - previous.sampledBytes > bytes div 24
  if excessive or benefit * 4 < attempts:
    metrics.sampleSpacing = min(MaxSampleSpacing, client.sampleSpacing * 2)
    client.sampleCredit = 0
  elif benefit * 2 >= attempts:
    metrics.sampleSpacing = max(SampleSpacing, client.sampleSpacing div 2)
  client.sampleBaseline = metrics[]
  client.sampleBaselineBytes = client.peerBlockBytes

proc sampleRace(client: TorrentClient, peer: PeerConn, key: string, slots: int) =
  # A single bounded group at the front of a refill can arrive while the
  # original peer is still sending the rest of the piece. Never ask for a
  # received block or scan the torrent for samples. Bound the group to half
  # of the whole pipeline. Ordinary refills only free a quarter of the
  # pipeline, which used to rule out sampling on peers with 9–20 slots.
  let blocks = client.config.optimisticMinAgreeBlocks
  if blocks notin 1..MaxSampleBlocks or slots < blocks or
     peer.pendingRequests + slots < blocks * 2 or
     client.sampleCredit < blocks * client.sampleSpacing or
     peer.remotePeerId == default(array[20, byte]) or
     client.peers.len < client.config.optimisticMinAgreePeers:
    return
  # New peers can fill hundreds of slots before a single byte arrives.
  # Let one group (including all its voters) start on queued credit.
  # Further groups also need progress on useful, non-duplicate blocks.
  if client.sampleAdvance > (client.config.optimisticMinAgreePeers - 2) *
      blocks * client.sampleSpacing: return
  let pm = client.pieceMgr
  client.adaptSampling()
  if client.sampleCredit < blocks * client.sampleSpacing: return
  # With more than two voters, prefer finishing the current group.
  # A single large refill can displace all its original hints.
  let joining = client.sampleGroup > 0 and client.config.optimisticMinAgreePeers > 2
  for i in countdown(client.sampleHints.len - 1 + ord(joining), 0):
    let pi = if i == client.sampleHints.len: client.sampleGroup - 1 else: client.sampleHints[i]
    if not client.canSample(pi) or not client.isSelectedPiece(pi) or
       not hasPiece(peer.peerBitfield, pi) or pm.pieces[pi].state in CompletedStates:
      continue
    var possible = true
    for bi in 0 ..< blocks:
      let offset = bi * BlockSize
      let owners = pm.getRacingPeers(pi, offset)
      if pm.pieces[pi].blockAt(bi).state != bsRequested or owners.len == 0 or
         owners.len >= client.config.optimisticMinAgreePeers:
        possible = false
        break
      for owner in owners:
        let p = client.peers.getOrDefault(owner)
        if p == nil or p.remotePeerId == peer.remotePeerId or
           p.remotePeerId == default(array[20, byte]):
          possible = false
          break
        # A fully queued piece can finish before the votes reach the
        # head of this peer's queue. Leave a refill batch of headroom or
        # wait for a fresher piece. Never hold a completed piece for votes.
        if owner == owners[0] and pm.pieces[pi].unrequestedBlockCount == 0 and
            p.pendingRequests <= peer.pendingRequests + max(blocks, p.pendingRequests div 4):
          possible = false
          break
      if not possible: break
    if not possible: continue
    for bi in 0 ..< blocks:
      let offset = bi * BlockSize
      if not client.queueBlock(peer, key, pi, offset, BlockSize): return
      pm.pieces[pi].sampleMask = pm.pieces[pi].sampleMask or (1'u8 shl bi)
      inc client.requestMetrics.sampleRequests
      client.sampleCredit -= client.sampleSpacing
      client.sampleAdvance += client.sampleSpacing
    if client.config.optimisticMinAgreePeers > 2:
      client.sampleGroup = if pm.getRacingPeers(pi, 0).len < client.config.optimisticMinAgreePeers:
                             pi + 1
                           else: 0
    return

proc storagePressure*(client: TorrentClient): float =
  ## Measure pending piece buffers against the byte and count limits.
  ## At one the queue cannot accept another full piece.
  client.disk.pressure()

proc diskStats*(client: TorrentClient): DiskStats =
  ## Snapshot the disk queue and recent worker throughput on the client executor.
  client.disk.snapshot()

proc recentVerifications*(client: TorrentClient, limit: int = 32): seq[PieceVerification] =
  ## Return up to 128 recent pipeline results, newest first.
  let q = client.disk
  if q != nil:
    for i in 0 ..< min(limit, q.recent.len):
      result.add(q.recent[q.recent.len - i - 1])

proc networkTarget(client: TorrentClient, peer: PeerConn): int {.inline.} =
  # Pressure is applied separately so it never overwrites a learned depth.
  if peer.requestDepth > 0: return min(peer.requestDepth, peer.requestLimit)
  # Leave distinct work for later arrivals on small transfers. Size the
  # initial budget from a quarter of the remaining selected data, with
  # room for four normal trials. Each new peer can still try 8–16 blocks.
  let budget = clamp(client.wantedBytesRemaining div (4 * BlockSize), 64, MaxPendingRequests).int
  let cold = clamp(budget div max(1, client.connectedPeerCount), 8, 16)
  min(cold, peer.requestLimit)

proc requestTarget*(client: TorrentClient, peer: PeerConn): int =
  ## Effective request ceiling. Let outstanding requests drain on a decrease.
  ## A full disk queue stops new requests.
  if peer.slotDraining or client.requestsHeld(peer): return 0
  var target = client.networkTarget(peer)
  if peer.pacedDepth > 0: target = min(target, peer.pacedDepth)
  let pm = client.pieceMgr
  if target > 4 and pm != nil and client.peers.len > 1 and
      not client.playback.window.active and not client.config.shareMode:
    # When at most two more flights of unique work remain, a long queue
    # can hold the last blocks while other sources sit idle. Keep a full
    # window for any peer capable of carrying a third of the flight.
    # Count whole pieces for a cheap upper bound, including any skipped
    # work. Never cancel existing requests to enforce a smaller target.
    let flight = pm.raceTracker.raced.len
    if flight >= 3 * target and pm.requestablePieceCount > 0 and
        pm.requestablePieceCount.int64 * (1 + (pm.info.pieceLength - 1) div BlockSize) <= 2 * flight:
      target = peer.finishingDepth(target)
  let pressure = client.storagePressure
  if pressure >= 1.0: return 0
  if pressure <= 0.0: return target
  max(1, int(target.float * (1.0 - pressure)))

proc allowedFastTarget(client: TorrentClient, peer: PeerConn, target: int): int =
  # A choked peer may advertise many pieces but allow no useful work.
  # Bound the snapshot by its short, deduplicated BEP 6 list. Include
  # already-requested blocks, even when waiting for a racing response.
  let pm = client.pieceMgr
  if target <= peer.pendingRequests: return target
  for index in peer.allowedFastSet:
    let pi = index.int
    if pi >= pm.totalPieces or not client.isSelectedPiece(pi) or
        not hasPiece(peer.peerBitfield, pi): continue
    let piece = addr pm.pieces[pi]
    if piece.state notin {psPartial, psEmpty}: continue
    result += (piece.totalLength - piece.receivedBytes + BlockSize - 1) div BlockSize
    if result >= target: return target
  result = max(result, peer.pendingRequests)

proc reportedTarget(client: TorrentClient, peer: PeerConn): int =
  # Respect the same one-piece authorization as requestBlocks. Racing is
  # disabled in share mode, so another source's requests consume its slots.
  let target = client.requestTarget(peer)
  if client.config.shareMode:
    let pi = client.sharePiece - 1
    let pm = client.pieceMgr
    if pi < 0 or pi >= pm.totalPieces or not client.isSelectedPiece(pi) or
        not hasPiece(peer.peerBitfield, pi) or
        (peer.peerChoking and pi.uint32 notin peer.allowedFastSet): return 0
    return min(target, peer.pendingRequests + pm.pieces[pi].unrequestedBlockCount)
  if peer.peerChoking: client.allowedFastTarget(peer, target) else: target

proc peerScheduling*(client: TorrentClient, peer: PeerConn): PeerSchedulingStats =
  ## Read under client.mtx. The effective target is zero when the peer
  ## cannot currently serve the selection. Outstanding work may outlive
  ## a lower limit while its responses drain.
  if peer == nil: return
  var target = 0
  if client.state == csDownloading and peer.state == psActive and
      client.pieceMgr != nil and client.needsBlocks and peer.interestCandidate >= 0 and
      peer.requestRetryAt == 0 and (peer.amInterested or peer.pendingRequests > 0):
    target = client.reportedTarget(peer)
  result = peer.deliveryStats(target)

proc requestStats*(client: TorrentClient): RequestStats =
  ## Read under mtx. sampledBytes is the subset of valid duplicate block
  ## payload attributable to deliberate samples, whichever response won.
  result = client.requestMetrics
  result.sampleSpacing = client.sampleSpacing
  if client.pieceMgr != nil: result.sampledPieces = client.pieceMgr.sampledVerified
  let needed = client.needsBlocks
  for peer in client.activePeersLocked:
    result.pendingRequests += peer.pendingRequests
    if needed and (peer.amInterested or peer.pendingRequests > 0) and
       peer.interestCandidate >= 0 and peer.requestRetryAt == 0:
      result.targetRequests += client.reportedTarget(peer)

proc pieceRequests*(client: TorrentClient, pi: int): PieceRequests =
  ## One-piece diagnostic snapshot under mtx, including all live race owners.
  let pm = client.pieceMgr
  if pm == nil or pi < 0 or pi >= pm.totalPieces: return
  result.totalBlocks = pm.pieces[pi].blockCount
  var seen: HashSet[string]
  for b in pm.pieces[pi].blockEntries:
    if b.state == bsReceived: inc result.receivedBlocks
    pm.raceTracker.raced.withValue((pi, b.offset), race):
      for key in race.requesters:
        if key in client.peers and client.peers[key].state == psActive:
          inc result.requestCount
          if not seen.containsOrIncl(key): result.peers.add(key)
  result.peers.sort()

proc playbackWindow*(client: TorrentClient): PlaybackWindow =
  ## Read under mtx. Data may be consumed only after a successful disk commit.
  let w = client.playback
  if not w.window.active or client.pieceMgr == nil or client.state in {csStopping, csStopped}:
    return
  result = w.window
  let pm = client.pieceMgr
  for pi in w.first ..< w.past:
    let piece = addr pm.pieces[pi]
    if piece.state != psVerified: break
    let position = pi.int64 * pm.info.pieceLength
    result.readyBytes = min(result.length, position + piece.totalLength - w.startByte)

proc inPlayback(client: TorrentClient, pi: int): bool {.inline.} =
  client.playback.window.active and pi >= client.playback.first and pi < client.playback.past

proc inPlaybackFile(client: TorrentClient, pi: int): bool {.inline.} =
  client.playback.window.active and pi >= client.playback.fileFirst and pi < client.playback.filePast

proc preferOtherFiles(client: TorrentClient): bool {.inline.} =
  let w = client.playback
  w.window.active and (w.fileFirst > 0 or w.filePast < client.pieceMgr.totalPieces) and
    (w.fileFirst < w.first or w.filePast > w.past)

proc pieceDeadline*(client: TorrentClient, pi: int): float =
  ## Unix time the playhead needs the first byte covered by this piece.
  ## Zero means there is no outstanding deadline. Read under client.mtx.
  if client.config.shareMode or client.state != csDownloading or
      client.pieceMgr == nil or not client.inPlayback(pi) or
      client.pieceMgr.pieces[pi].state == psVerified: return 0
  let distance = max(0'i64, pi.int64 * client.pieceMgr.info.pieceLength - client.playback.startByte)
  client.playback.started + distance.float / client.playback.window.bytesPerSecond.float

proc playbackDue(client: TorrentClient, pi: int, now: float): bool =
  # Completion of the *whole piece* gates reading the first byte it covers.
  # Raise the playback share from half to three quarters inside two seconds.
  let deadline = client.pieceDeadline(pi)
  deadline > 0 and deadline <= now + 2.0

proc releaseBackground(client: TorrentClient, peer: PeerConn, count: int,
                       protectThrough = high(int)): int
proc makePlaybackRoom(client: TorrentClient)

include "./private/streaming.nim.inc"

proc sourceOrder(a, b: PeerConn): int =
  # Soonest estimated completion first. Favor more useful transfers when
  # queue lengths and measured response times cannot distinguish the two.
  result = cmp(a.deliveryEstimate, b.deliveryEstimate)
  if result == 0: result = cmp(b.deliveryStats(0).score, a.deliveryStats(0).score)

proc orderedSources(client: TorrentClient, rotateTies = false): seq[PeerConn] =
  for peer in client.activePeers: result.add(peer)
  if rotateTies and result.len > 1:
    # Rotate before the stable sort. Ranks after sorting change as each
    # queue fills and drains, so a cursor into those ranks can skip a peer.
    result.rotateLeft(client.refillCursor mod result.len)
    client.refillCursor = (client.refillCursor + 1) mod result.len
  result.sort(sourceOrder)

iterator playbackPieces(client: TorrentClient, peer: PeerConn): int =
  for pi in client.pieceMgr.requestablePieces(peer.peerBitfield, client.playback.first,
                                              client.playback.past, urgent = true):
    if client.isSelectedPiece(pi) and
       (not peer.peerChoking or uint32(pi) in peer.allowedFastSet):
      yield pi

proc fillPlayback(client: TorrentClient, peer: PeerConn, key: string, limit: int,
                  allSlots = false): bool =
  # Carry the burst across refills, including reqq=1. A peer with only
  # playback pieces can use the unused background share on the second pass.
  var remaining = limit - peer.pendingRequests
  if remaining <= 0 or not client.playback.window.active: return true
  var first = true
  for pi in client.playbackPieces(peer):
    if first and not allSlots:
      first = false
      let stride = if client.playbackDue(pi, epochTime()): 4 else: 2
      remaining -= (remaining + min(peer.playbackBurst, stride - 1)) div stride
      if remaining == 0: break
    for b in client.pieceMgr.getNeededBlocks(pi, remaining):
      if not client.queueBlock(peer, key, pi, b.offset, b.length): return false
      peer.playbackBurst = min(3, peer.playbackBurst + 1)
      dec remaining
      if remaining == 0: return true
  true

proc canOverlapWork(client: TorrentClient): bool =
  let pm = client.pieceMgr
  if not pm.canOverlapPiece: return false
  # Reserve the second slot for the first unserved playback piece. An
  # already active or fully buffered window can share it with ordinary work.
  if client.playback.window.active:
    for pi in client.playback.first ..< client.playback.past:
      if pm.pieces[pi].state notin {psPartial, psEmpty}: continue
      if pm.canStartPiece(pi): return true
      # An unavailable seek must not stall unrelated downloads.
      for p in client.activePeers:
        if p.requestRetryAt == 0 and hasPiece(p.peerBitfield, pi) and
           (not p.peerChoking or uint32(pi) in p.allowedFastSet): return false
      break
  true

proc endgameBudget(unique: int): int {.inline.} =
  if unique <= 4: unique else: min((unique + 15) div 16, MaxEndgameBackups)

proc canRescueTail(peer: PeerConn): bool {.inline.} =
  # A new or unreliable source may try an ordinary race, but cannot take
  # the additional slots reserved for an established, responsive helper.
  let stats = peer.deliveryStats(0)
  stats.completed >= 16 and stats.reliability >= 0.9 and peer.deliveryEstimate <= RescueQueueSeconds

proc queueEndgame(client: TorrentClient, peer: PeerConn, key: string, limit: int) =
  let pm = client.pieceMgr
  let unique = pm.raceTracker.raced.len
  if pm.raceTracker.maxRacers <= 1 or
      (client.peers.len < 2 and client.webSeedPiece == 0): return
  # With several large pieces left, filling every new queue with copies
  # can spend twice the remaining payload before the first CANCEL arrives.
  # Preserve immediate races for a tiny tail and small agreement groups.
  let small = unique in 1 .. 4
  let standard = endgameBudget(unique)
  var slots = limit - peer.pendingRequests
  if not small:
    let pressure = client.storagePressure
    if pressure >= 0.5: return
    if pm.raceTracker.extraOwners >= MaxEndgameBackups: return
    let budget = if standard < MaxEndgameBackups and peer.canRescueTail:
                   MaxEndgameBackups
                 else: standard
    slots = min(slots, budget - pm.raceTracker.extraOwners)
    if slots <= 0: return
    let stats = peer.deliveryStats(0)
    # A backup behind a second long FIFO occupies the block's only
    # fallback slot. Leave it available for a faster source. An idle
    # peer can always help, even when the entire swarm is slow.
    if peer.pendingRequests > 0 and stats.completed > 0 and
        not client.playback.window.active and peer.deliveryEstimate >= SlowQueueSeconds:
      return
    # Give a less reliable source a trial without entrusting the whole
    # backup budget to it. Stalled requests get separate timed retries.
    if stats.reliability < 0.7: slots = min(slots, 1)
  else:
    slots = min(slots, unique)
  let now = epochTime()
  for b in pm.endgameBlocks(peer.peerBitfield,
      client.selectedPiecesMask, key, peer.peerChoking, peer.allowedFastSet,
      client.playback.first, client.playback.past):
    let owners = pm.getRacingPeers(b.pieceIdx, b.offset)
    # Natural races can still supply agreement. Restrict additional voters
    # to the tiny tail. The first few offsets may already be on disk.
    let vote = small and client.canSample(b.pieceIdx)
    let votes = if vote: client.config.optimisticMinAgreePeers else: 2
    if owners.len >= votes: continue
    if not small and owners.len == 0 and pm.raceTracker.extraOwners >= standard: continue
    if owners.len > 0 and not small:
      let lead = client.peers.getOrDefault(owners[0])
      # Use additional slots only for clear stragglers. Otherwise the
      # best source can be limited to a single block per round trip while
      # much slower queues hold seconds of work. Recheck as the helper fills.
      if pm.raceTracker.extraOwners >= standard and
          (lead == nil or lead.deliveryEstimate < max(SlowQueueSeconds, peer.deliveryEstimate * 4.0)):
        continue
      if lead != nil and (lead.localReadPaused or
          (not client.playbackDue(b.pieceIdx, now) and
           peer.deliveryEstimate > 1.5 * lead.deliveryEstimate)):
        continue
    if not client.queueBlock(peer, key, b.pieceIdx, b.offset, b.length): return
    dec slots
    if slots == 0: return

proc creditSample(client: TorrentClient, pi, offset: int) {.inline.} =
  if not client.canSample(pi): return
  client.sampleCredit = min(MaxSampleBlocks * client.sampleSpacing, client.sampleCredit + 1)
  if offset == 0:
    if client.sampleHints.len == SampleHintLimit: discard client.sampleHints.popFirst()
    client.sampleHints.addLast(pi)

proc waitForPieceSlot(client: TorrentClient) {.inline.} =
  if client.pieceMgr.atPartialLimit(urgent = true): client.extraWaiters = true
  else: client.partialWaiters = true

proc distributeRefill(client: TorrentClient, sources: openArray[PeerConn], pi: int,
                      agreement: bool, overlap = false) =
  # The picker already selected a useful piece. When another piece cannot
  # be opened, letting the first queue take every block can lock the same
  # unchoked peers out indefinitely. Update only the chosen queue's delivery
  # estimate after each request. A fast source can still win the entire batch.
  let pm = client.pieceMgr
  if not pm.canStartPiece(pi, overlap) or pm.pieces[pi].unrequestedBlockCount < 2: return
  var ready: HeapQueue[tuple[eta: float, rank: int]]
  for i, p in sources:
    if not p.peerChoking and p.interestCandidate >= 0 and p.requestRetryAt == 0 and
        not p.waitingForReadCapacity and not p.commands.isClosed and hasPiece(p.peerBitfield, pi) and
        p.pendingRequests < client.requestTarget(p):
      ready.push((p.deliveryEstimate, i))
  if ready.len == 0: return
  # One picked piece, bounded by the default working set even for an
  # oversized piece. Each individual queue retains its own smaller limit.
  let now = epochTime()
  var budget = min(pm.pieces[pi].unrequestedBlockCount, DefaultPartialBytes div BlockSize)
  for b in pm.pieces[pi].blockEntries:
    if b.state != bsEmpty: continue
    while ready.len > 0:
      let next = ready.pop()
      let p = sources[next.rank]
      let target = client.requestTarget(p)
      if p.pendingRequests >= target or
          not client.queueBlock(p, p.cachedAddr, pi, b.offset, b.length, overlap, now): continue
      dec budget
      p.playbackBurst = 0
      if agreement: client.creditSample(pi, b.offset)
      if p.pendingRequests < target:
        ready.push((p.deliveryEstimate, next.rank))
      break
    if ready.len == 0 or budget == 0: break
  if ready.len > 0 and pm.atPartialLimit: client.waitForPieceSlot()

proc suggestedTie(client: TorrentClient, peer: PeerConn, best: int,
                  suggestions: openArray[int]): int =
  # A disk-cache hint may break an ordinary tie. Never skip a partly
  # requested piece, a partial payload or a rarer piece to honor one.
  let pm = client.pieceMgr
  if pm.pieces[best].state != psEmpty or pm.pieces[best].hasRequests: return -1
  for pi in suggestions:
    if pi >= 0 and pi < pm.totalPieces and hasPiece(peer.peerBitfield, pi) and
        client.availability[pi] == client.availability[best] and
        pm.pieces[pi].state == psEmpty and not pm.pieces[pi].hasRequests and
        pm.canStartPiece(pi) and pm.pieces[pi].unrequestedBlockCount > 0:
      return pi
  -1

proc requestBlocks(client: TorrentClient, peer: PeerConn, knownEndgame = false,
                   firstTurns: openArray[PeerConn] = []) =
  if client.discoveryStandby: return
  if client.streamPending:
    client.scheduleStream(epochTime())
    return
  let pm = client.pieceMgr
  let limit = client.requestTarget(peer)
  if peer.state != psActive or peer.requestRetryAt > 0 or pm == nil or
     client.state in {csStopping, csStopped} or not client.needsBlocks or
     peer.pendingRequests >= limit or peer.peerBitfield.len == 0 or peer.interestCandidate < 0 or
     (peer.peerChoking and peer.allowedFastSet.len == 0):
    return
  let key = peer.cachedAddr
  if client.config.shareMode:
    # No playback, racing, allowed-fast or endgame shortcut may spend
    # beyond the one rare piece authorized by the sharing policy.
    let pi = client.sharePiece - 1
    if pi >= 0 and client.isSelectedPiece(pi) and hasPiece(peer.peerBitfield, pi) and
        (not peer.peerChoking or uint32(pi) in peer.allowedFastSet) and pm.canStartPiece(pi):
      for b in pm.getNeededBlocks(pi, limit - peer.pendingRequests):
        if not client.queueBlock(peer, key, pi, b.offset, b.length): break
    return
  if knownEndgame or client.inEndgame:
    if client.config.enableRacing:
      client.queueEndgame(peer, key, limit)
    return

  let ordinary = not client.hasSkippedPieces and client.filePriorities.len == 0 and
                 not client.playback.window.active
  let hints = move(peer.suggestedPieces)
  let agreement = pm.trackAgreement and client.config.enableOptimisticVerification and
                  client.config.enableRacing and not peer.peerChoking
  if not client.fillPlayback(peer, key, limit): return
  if agreement and not client.playback.window.active and client.storagePressure < 0.5:
    client.sampleRace(peer, key, limit - peer.pendingRequests)
  var distribute = firstTurns.len > 1 and not peer.peerChoking
  template fillPiece(pi: int) =
    if distribute:
      distribute = false
      client.distributeRefill(firstTurns, pi, agreement)
    for b in pm.getNeededBlocks(pi, limit - peer.pendingRequests):
      if not client.queueBlock(peer, key, pi, b.offset, b.length): return
      peer.playbackBurst = 0
      if agreement: client.creditSample(pi, b.offset)
  # Protect other selected files even if the playing file also has a high
  # or sequential priority. Use its non-window bytes only as a fallback.
  for pass in countdown(ord(client.preferOtherFiles), 0):
    if peer.pendingRequests >= limit: break
    if peer.peerChoking:
      # Only the remote allowed-fast list can authorize choked requests.
      for allowed in peer.allowedFastSet:
        if peer.pendingRequests >= limit: break
        let idx = int(allowed)
        if pass == 1 and client.inPlaybackFile(idx): continue
        if idx < pm.totalPieces and not client.inPlayback(idx) and
           pm.canStartPiece(idx) and client.isSelectedPiece(idx) and hasPiece(peer.peerBitfield, idx):
          fillPiece(idx)
      continue
    # Each candidate supplies at least one block. Never need more pieces
    # than open slots, even if every piece is already partially requested.
    let slots = limit - peer.pendingRequests
    let first = if pass == 1: client.playback.fileFirst else: client.playback.first
    let past = if pass == 1: client.playback.filePast else: client.playback.past
    let choices = if ordinary:
                    pm.selectForRequests(peer.peerBitfield, client.availability, slots,
                                         peer.requestCandidates)
                  else:
                    pm.selectPieces(peer.peerBitfield, client.availability, slots,
                      client.selectedPiecesMask, client.highPriorityPiecesMask,
                      client.sequentialPiecesMask, first, past)
    # Share the budget across connections. New HAVEs, one-block refills
    # and peer churn must not let a stream of suggestions steer the file.
    if ordinary and hints.len > 0 and choices.len > 0 and client.suggestionCooldown == 0:
      let hint = client.suggestedTie(peer, choices[0], hints)
      if hint >= 0:
        fillPiece(hint)
        if pm.pieces[hint].hasRequests: client.suggestionCooldown = 15
    for pi in choices:
      if peer.pendingRequests >= limit: break
      let fresh = ordinary and client.suggestionCooldown > 0 and
                  pm.pieces[pi].state == psEmpty and not pm.pieces[pi].hasRequests
      fillPiece(pi)
      if fresh and pm.pieces[pi].hasRequests: dec client.suggestionCooldown
  discard client.fillPlayback(peer, key, limit, allSlots = true)
  if peer.pendingRequests == 0 and pm.atPartialLimit:
    if client.canOverlapWork:
      # The current large piece may have just one slow block in flight.
      # Let an otherwise idle source use the seek slot for independent work.
      # Use the same priority and rarity rules instead of always draining
      # the lowest numbered piece when the working set is constrained.
      var pi = -1
      if peer.peerChoking:
        for allowed in peer.allowedFastSet:
          let idx = int(allowed)
          if idx < pm.totalPieces and client.isSelectedPiece(idx) and
              hasPiece(peer.peerBitfield, idx) and pm.pieces[idx].unrequestedBlockCount > 0 and
              pm.pieces[idx].state in {psPartial, psEmpty}:
            pi = idx
            break
      else:
        pi = pm.selectPiece(peer.peerBitfield, client.availability,
          wanted = client.selectedPiecesMask, highPriority = client.highPriorityPiecesMask,
          sequential = client.sequentialPiecesMask, urgent = true)
      if pi >= 0:
        if distribute:
          client.distributeRefill(firstTurns, pi, agreement = false, overlap = true)
        for b in pm.getNeededBlocks(pi, limit - peer.pendingRequests):
          if not client.queueBlock(peer, key, pi, b.offset, b.length, overlap = true): return
    else:
      client.waitForPieceSlot()

proc refillEndgame(client: TorrentClient) =
  if client.streamPending:
    client.scheduleStream(epochTime())
    return
  # A single slow peer taking the last backup slot can strand every fast
  # source until the next HAVE. Offer freed slots in delivery order even
  # when the slow peer just won a race. Only sort eligible queues and
  # stop as soon as the shared duplicate budget is exhausted.
  if client.peers.len < 2 and client.webSeedPiece == 0: return
  let pm = client.pieceMgr
  let unique = pm.raceTracker.raced.len
  let limit = min(unique, MaxEndgameBackups)
  let standard = endgameBudget(unique)
  let extraVotes = unique <= 4 and pm.trackAgreement and
    client.config.enableOptimisticVerification and client.config.optimisticMinAgreePeers > 2
  if unique == 0 or pm.raceTracker.maxRacers <= 1 or
      (not extraVotes and pm.raceTracker.extraOwners >= limit) or
      (unique > 4 and client.storagePressure >= 0.5): return
  var candidates: seq[PeerConn]
  for p in client.activePeers:
    # Queued replies already occupy request slots. A burst of them is
    # evidence of service. Exclude only a genuinely blocked reader here.
    if p.interestCandidate >= 0 and p.requestRetryAt == 0 and not p.waitingForReadCapacity and
        not p.commands.isClosed and p.peerBitfield.len > 0 and
        (not p.peerChoking or p.allowedFastSet.len > 0) and
        p.pendingRequests < client.requestTarget(p):
      candidates.add(p)
  candidates.sort(sourceOrder)
  for p in candidates:
    if unique > 4 and pm.raceTracker.extraOwners >= standard:
      if p.deliveryEstimate > RescueQueueSeconds: break  # Sorted by estimated arrival.
      if not p.canRescueTail: continue
    client.requestBlocks(p, knownEndgame = true)
    if not extraVotes and pm.raceTracker.extraOwners >= limit: break

proc refillPeerQueues(client: TorrentClient) =
  if client.discoveryStandby: return
  let constrained = client.partialWaiters or client.extraWaiters or client.playback.window.active
  client.partialWaiters = false
  client.extraWaiters = false
  if client.streamPending:
    client.scheduleStream(epochTime())
    return
  if client.streamHistory.dispatching: client.resetStream()
  if client.pieceMgr != nil and client.state == csDownloading and
      not client.config.shareMode and client.config.enableRacing and client.inEndgame:
    client.refillEndgame()
  elif constrained and not client.config.shareMode:
    let pm = client.pieceMgr
    var distribute = not client.playback.window.active and pm != nil and
                     (not pm.atPartialLimit or client.canOverlapWork)
    let sources = client.orderedSources(rotateTies = distribute)
    for p in sources:
      if not distribute:
        client.requestBlocks(p)
        continue
      let before = pm.raceTracker.raced.len
      client.requestBlocks(p, firstTurns = sources)
      if pm.raceTracker.raced.len == before: continue
      distribute = false
      # Once the new slot is full, avoid an empty bitfield scan per peer.
      # Preserve the overlap, agreement and endgame paths for extra work.
      if pm.atPartialLimit and not client.canOverlapWork and not client.inEndgame and
          not (pm.trackAgreement and client.config.enableOptimisticVerification and
               client.config.enableRacing):
        var available = false
        for pi in pm.requestablePieces():
          available = true
          break
        if not available:
          client.waitForPieceSlot()
          break
  else:
    for p in client.activePeers: client.requestBlocks(p)

include "./private/seeding.nim.inc"
include "./private/seed_insights.nim.inc"

proc inDownloadStandby*(client: TorrentClient): bool {.inline.} =
  ## True while peer discovery and uploads continue but the scheduler
  ## has suspended new block requests and HTTP seed reads. Read under mtx.
  client.discoveryStandby

type StallDecision = enum
  keepDownloading, drainSilentPeers, enterStandby

proc stallDecision(client: TorrentClient, expected: int64): StallDecision =
  # A single large pipeline expiring is just one failure. Only repeated
  # whole-window silences justify a yield. A skipped block does not qualify.
  if expected < 0 or client.payloadBytesReceived != expected or
      client.state != csDownloading or client.pieceMgr == nil or not client.needsBlocks or
      client.metadataWindow != nil or client.layerExchange != nil or
      client.playback.window.active or client.config.shareMode or
      client.webSeedPiece != 0 or client.webSeedOpening != nil or
      client.webSeedActiveUrl.len > 0 or client.storagePressure > 0 or
      client.pieceMgr.optimisticCount > 0: return
  # Avoid judging sources on the basis of a slow local or shared budget.
  let limit = client.bandwidthLimiter.effectiveRate(Download)
  if limit > 0 and (limit <= BlockSize.float or client.bandwidthLimiter.hasBandwidthWaiters(Download)):
    return
  var pending, silent = false
  for key in client.peerKeysCached:
    let p {.cursor.} = client.peers.getOrDefault(key)
    if p == nil or p.state != psActive: continue
    if p.localReadPaused or p.pendingRequests != p.activeRequests.len: return
    if not client.readyDownloadSource(p): continue
    if p.silentTurns < SilentTurnLimit: return
    silent = true
    if p.pendingRequests > 0: pending = true
  if pending: return drainSilentPeers
  # A cooldown may have just begun on the last outstanding peer. Never
  # release a slot while the picker still has an owner for any block.
  if (silent or client.stallUntil.ticks != 0) and client.pieceMgr.raceTracker.raced.len == 0:
    return enterStandby

proc abandonStallDrain(client: TorrentClient, expired = false) =
  if client.stallUntil.ticks == 0: return
  client.stallUntil = default(MonoTime)
  if expired:
    # A caller polling continuously cannot extend a drain forever. Give
    # every source a fresh turn before considering another attempt.
    for p in client.activePeers: p.silentTurns = 0
  if client.state == csDownloading and client.pieceMgr != nil:
    client.refillPeerQueues()

proc tryYieldStalledDownload*(client: TorrentClient, expectedReceived: int64): bool =
  ## Call under mtx only when another transfer needs the slot and there
  ## has been no payload progress for at least 180 seconds. Pass the last
  ## observed payloadBytesReceived. True confirms standby. On false retain
  ## the slot and retry on the next queue tick. Repeatedly silent sources
  ## may finish outstanding work for up to 45 seconds without new requests.
  ## A new grant, payload progress or expiry restores ordinary scheduling.
  if client == nil: return false
  if client.discoveryStandby:
    return client.state == csDownloading and expectedReceived == client.payloadBytesReceived
  let now = getMonoTime()
  if client.stallUntil.ticks != 0:
    if now >= client.stallUntil or expectedReceived != client.stallReceived:
      client.abandonStallDrain(expired = now >= client.stallUntil)
      return false
  case client.stallDecision(expectedReceived)
  of keepDownloading:
    client.abandonStallDrain()
  of drainSilentPeers:
    if client.stallUntil.ticks == 0:
      client.stallUntil = now + StallDrainWindow
      client.stallReceived = expectedReceived
  of enterStandby:
    client.stallUntil = default(MonoTime)
    client.discoveryStandby = true
    return true

proc refillAfterStandby(client: TorrentClient) =
  # A new grant may cover the very same block as the oldest silent peer.
  # Give fresh sources first pick before allowing the ordinary retry pass.
  # Keep the existing stream, share mode and endgame dispatchers intact.
  if not client.playback.window.active and not client.config.shareMode and
      not (client.config.enableRacing and client.inEndgame):
    var retrying = false
    for p in client.activePeers:
      if p.silentTurns >= SilentTurnLimit:
        retrying = true
        break
    if retrying:
      for p in client.activePeers:
        if p.silentTurns < SilentTurnLimit and client.readyDownloadSource(p):
          client.requestBlocks(p)
  client.refillPeerQueues()

proc setDownloadStandby*(client: TorrentClient, enabled: bool, expectedReceived = -1'i64): bool =
  ## Called before start or under mtx. A scheduler may yield a slot only
  ## after this succeeds. Never cancel an active request for a queue change.
  ## Passing the most recent payloadBytesReceived rejects stale idle
  ## samples. Disabling standby resumes both peer and HTTP downloads.
  if client.state in {csStopping, csStopped}: return false
  if not enabled: client.abandonStallDrain()
  if client.discoveryStandby == enabled: return true
  if enabled:
    if client.state notin {csIdle, csDownloading} or client.webSeedPiece != 0 or
        (expectedReceived >= 0 and client.payloadBytesReceived != expectedReceived):
      return false
    if client.state == csDownloading:
      if client.disk != nil and client.storagePressure >= 1: return false
      for p in client.activePeers:
        if client.readyDownloadSource(p): return false
    client.stallUntil = default(MonoTime)
    client.discoveryStandby = true
  else:
    client.discoveryStandby = false
    if client.state == csDownloading:
      if client.pieceMgr != nil: client.refillAfterStandby()
      if client.webSeedWake != nil: client.webSeedWake.set()
      client.wakeScheduler()
  true

proc resumePartialWaiters(client: TorrentClient) =
  # A full disk queue makes every request target zero. Keep the waiters
  # for the disk completion that reopens the queues.
  if ((client.partialWaiters and not client.pieceMgr.atPartialLimit) or
      (client.extraWaiters and not client.pieceMgr.atPartialLimit(urgent = true))) and
     client.needsBlocks and client.storagePressure < 1:
    client.refillPeerQueues()

proc deferRequest(client: TorrentClient, peer: PeerConn, pi, offset: int,
                  timedOutAt = 0.0, chokeReject = false) =
  # A reject, short or skipped block must not trigger an immediate request for the
  # same bytes from the same peer. Keep useful requests already in flight.
  let pm = client.pieceMgr
  pm.cancelBlockRequest(pi, offset)
  # Fast requires explicit rejection of disallowed work following a choke.
  # That normal transition must not penalize this source or its allowed set.
  if not chokeReject:
    peer.recordRequestFailure(timeout = timedOutAt > 0, expired = 1)
    if peer.requestRetryAt == 0: peer.reduceRequestDepth(client.networkTarget(peer))
    peer.requestRetryAt = (if timedOutAt > 0: timedOutAt else: epochTime()) + RequestRetrySec
  if pm.pieces[pi].blockAt(blockIndex(offset)).state != bsEmpty or
     not client.isSelectedPiece(pi): return
  if client.streamPending:
    if timedOutAt == 0: client.scheduleStream(epochTime())
    return
  var best: PeerConn
  for other in client.activePeers:
    if other.requestRetryAt > 0 or other.pendingRequests >= client.requestTarget(other) or
       other.commands.isClosed or not hasPiece(other.peerBitfield, pi) or
       (other.peerChoking and pi.uint32 notin other.allowedFastSet):
      continue
    if best == nil or sourceOrder(other, best) < 0: best = other
  if best != nil:
    discard client.queueBlock(best, best.cachedAddr, pi, offset, pm.blockLength(pi, offset))

proc releaseMetadata(window: MetadataWindow, i: int, retry = true, failed: MetadataSource = nil) =
  let req = window.pending[i]
  if req.alternate != nil:
    dec window.alternatesActive
    if failed != nil:
      # Preserve the other owner's original deadline after a reject or disconnect.
      dec failed.inFlight
      if failed == req.source:
        window.pending[i].source = req.alternate
        window.pending[i].sentAt = req.alternateAt
      window.pending[i].alternate = nil
      return
    dec req.alternate.inFlight
  dec req.source.inFlight
  if retry: window.nextPiece = req.piece
  window.pending.del(i)
  if retry and window.probeRetry != nil and not window.probeRetry.finished:
    window.probeRetry.complete()

proc updateMetadataSource(window: MetadataWindow, key: string,
                          id: ExtensionId = 0, size = 0) =
  # A repeated extension handshake must not erase a rejection cooldown.
  let usable = id != 0 and size in 1 .. MaxMetadataSize
  for i, source in window.sources:
    if source.key != key: continue
    if id != 0 and size in [0, source.size]:
      source.extensionId = id
      return
    for j in countdown(window.pending.high, 0):
      if window.pending[j].source == source or window.pending[j].alternate == source:
        window.releaseMetadata(j, failed = source)
    if window.preferred == source: window.preferred = nil
    if usable:
      source.extensionId = id
      source.size = size
    else:
      window.sources.del(i)
    return
  if usable:
    window.sources.add(MetadataSource(key: key, extensionId: id, size: size))

proc nextMetadataSource(window: MetadataWindow, size: int, now: float): MetadataSource =
  # After a failed hash, try a single source per attempt to avoid mixing
  # the same set of incompatible replies on every pass.
  if window.preferred != nil:
    if window.preferred.retryAt > now:
      window.preferred = nil
    elif window.preferred.inFlight < MetadataPerPeer:
      return window.preferred
    else:
      return nil
  for i in 0 ..< window.sources.len:
    if window.nextSource >= window.sources.len: window.nextSource = 0
    let source = window.sources[window.nextSource]
    inc window.nextSource
    if source.retryAt > now or source.inFlight >= MetadataPerPeer: continue
    if size == 0 or source.size == size: return source
    # A bad initial size must not prevent a later source from taking over.
    # Finish existing requests before switching to a different size.
    if window.pending.len == 0 and result == nil: result = source

proc nextMetadataPiece(window: MetadataWindow, exchange: MetadataExchange): int =
  for i in 0 ..< exchange.numPieces:
    let piece = window.nextPiece
    window.nextPiece = (piece + 1) mod exchange.numPieces
    if exchange.received[piece]: continue
    var pending = false
    for req in window.pending:
      if req.piece == piece:
        pending = true
        break
    if not pending: return piece
  -1

proc checkMetadataTail(client: TorrentClient, now: float) =
  # Give every missing piece a first owner before using spare request slots.
  # Keep the original in flight. A late valid reply can still win.
  let window = client.metadataWindow
  let exchange = client.metadataExchange
  let tail = not window.isolate and window.sources.len > 1 and
    exchange.receivedCount + window.pending.len == exchange.numPieces
  var deadline = now + 5.0
  for req in window.pending.mitems:
    deadline = min(deadline, req.sentAt + MetadataTimeoutSec)
    if not tail or req.alternateAt != 0 or window.alternatesSent >= MetadataAlternateLimit or
        window.pending.len + window.alternatesActive >= MetadataRequestLimit: continue
    let at = req.sentAt + MetadataAlternateSec
    if at > now:
      deadline = min(deadline, at)
      continue
    # Prefer an idle provider to a peer already holding other overdue pieces.
    var alternate: MetadataSource
    for other in window.sources:
      if other == req.source or other.size != exchange.totalSize or
          other.inFlight >= MetadataPerPeer or other.retryAt > now or
          (alternate != nil and other.inFlight >= alternate.inFlight): continue
      let peer = client.peers.getOrDefault(other.key)
      if peer == nil or peer.state != psActive or peer.slotDraining or
          peer.commands.isClosed or not client.peerSourceAllowed(peer.source): continue
      alternate = other
      if other.inFlight == 0: break
    if alternate == nil: continue
    let peer = client.peers[alternate.key]
    if not peer.commands.trySend(extendedMsg(alternate.extensionId, encodeMetadataRequest(req.piece))):
      alternate.retryAt = now + RequestRetrySec
      continue
    req.alternate = alternate
    req.alternateAt = now
    inc alternate.inFlight
    inc window.alternatesSent
    inc window.alternatesActive
  # Reuse the transfer's single refresh timer. A second source can appear
  # long after the first request and must shorten an already armed wait.
  let earlier = deadline < now + 5.0 and (window.wakeAt == 0 or deadline < window.wakeAt)
  window.wakeAt = deadline
  if earlier: client.wakeScheduler()

proc requestMetadata(client: TorrentClient, now: float) =
  ## Called with mtx held. Queue commands without awaiting a blocked writer.
  let window = client.metadataWindow
  if window == nil or client.state != csDownloading: return
  var exchange = client.metadataExchange
  defer: client.checkMetadataTail(now)
  while window.pending.len + window.alternatesActive < MetadataRequestLimit:
    if exchange.numPieces > 0 and
       exchange.receivedCount + window.pending.len >= exchange.numPieces:
      return
    let source = window.nextMetadataSource(exchange.totalSize, now)
    if source == nil: return
    let peer = client.peers.getOrDefault(source.key)
    if peer == nil or peer.state != psActive or peer.commands.isClosed:
      window.updateMetadataSource(source.key)
      continue
    if peer.slotDraining:
      source.retryAt = now + RequestRetrySec
      continue
    if exchange.totalSize != source.size:
      if exchange.totalSize != 0:
        exchange = newMetadataExchange(exchange.infoHash, exchange.infoHashV2, exchange.hasV1)
        client.metadataExchange = exchange
        for s in window.sources: s.contributed = false
      exchange.initFromSize(source.size)
      window.nextPiece = 0
    let piece = window.nextMetadataPiece(exchange)
    if piece < 0: return
    let msg = extendedMsg(source.extensionId, encodeMetadataRequest(piece))
    if not peer.commands.trySend(msg):
      source.retryAt = now + RequestRetrySec
      continue
    if window.isolate: window.preferred = source
    inc source.inFlight
    window.pending.add(MetadataRequest(source: source, piece: piece, sentAt: now))

proc handleMetadataReply(client: TorrentClient, key: string, piece, size: int,
                         data: string, now: float): bool =
  ## Only a reply from the current owner can release a reservation.
  let window = client.metadataWindow
  let exchange = client.metadataExchange
  if window == nil or client.state != csDownloading: return false
  for i, req in window.pending:
    if req.piece != piece: continue
    let source = if req.source.key == key: req.source else: req.alternate
    if source == nil or source.key != key: return false
    var complete = size == exchange.totalSize and exchange.receivePiece(piece, data)
    # A one-piece reply can be authenticated before retiring the other
    # source. A failed hash clears the received flag, like a bad length.
    if complete and req.alternate != nil and exchange.numPieces == 1:
      complete = exchange.assembleAndVerify().len != 0
    let accepted = exchange.received[piece]
    window.releaseMetadata(i, retry = not accepted, failed = if accepted: nil else: source)
    if accepted:
      source.contributed = true
    else:
      # Includes explicit rejects, inconsistent sizes and short/long pieces.
      source.retryAt = now + RequestRetrySec
    if complete: return true
    client.requestMetadata(now)
    return false

proc retryMetadata(client: TorrentClient, now: float) =
  let window = client.metadataWindow
  window.isolate = true
  window.preferred = nil
  for source in window.sources:
    if source.contributed:
      source.retryAt = now + RequestRetrySec
      source.contributed = false
  client.requestMetadata(now)

proc advertiseEndpoint(client: TorrentClient, peer: PeerConn, metadataSize: int): bool =
  let port = client.advertisedPort(peer.ip)
  let update = encodeExtHandshake(peer.extensions, metadataSize, port, MaxQueuedUploads)
  if peer.commands.trySend(extendedMsg(ExtHandshakeId, update)):
    peer.localUtpPort = port
    peer.localMetadataSize = metadataSize
    return true

proc refreshPeerPort(client: TorrentClient, peer: PeerConn): bool {.discardable.} =
  # A gateway can finish discovery or renew on a different port after
  # the first extension handshake. Leave unrelated endpoints untouched.
  if not peer.peerSupportsExtensions or peer.state != psActive or
     peer.localUtpPort == client.advertisedPort(peer.ip): return true
  client.advertiseEndpoint(peer, peer.localMetadataSize)

proc advertiseMetadata(client: TorrentClient, peer: PeerConn) =
  # A second magnet downloader that connected before us may still be waiting
  # for a metadata_size. Update it once, skipping peers that already have it.
  if peer.localMetadataSize != 0 or client.rawInfoDict.len == 0 or
     peer.extensions.metadataSize > 0 or not peer.extensions.supportsExtension(UtMetadataName):
    return
  discard client.advertiseEndpoint(peer, client.rawInfoDict.len)

proc replaceFileSelection(client: TorrentClient, priorities: seq[string]) =
  client.selectedFiles.clear()
  client.filePriorities.clear()
  for i, pr in priorities:
    if pr in ["high", "sequential", "stream", "skip"]:
      client.filePriorities[i] = pr
  client.buildSelectedPiecesMask()

proc configureFiles*(client: TorrentClient, priorities: seq[string]) =
  ## Restore a full file priority snapshot before start, including for magnets.
  ## Empty snapshots preserve the magnet's initial file selection.
  if client.state != csIdle or priorities.len == 0: return
  client.replaceFileSelection(priorities)

proc refundWebSeedCharge(client: TorrentClient) =
  let charge = move(client.webSeedCharge)
  charge.refund()

proc abandonWebSeedOpen(client: TorrentClient) =
  let opening = move(client.webSeedOpening)
  if opening == nil: return
  opening.cancel()
  # A successful open may have completed before its worker reacquired mtx.
  if opening.finished:
    if not opening.hasError: opening.read().close()
  else:
    opening.addCallback(proc() =
      if not opening.hasError: opening.read().close())

proc closeWebSeed(client: TorrentClient) =
  # Called with mtx held. A client owns at most one HTTP connection,
  # including the handoff between two consecutive pieces.
  client.refundWebSeedCharge()
  client.abandonWebSeedOpen()
  if client.webSeedConn != nil:
    client.webSeedConn.close()
    client.webSeedConn = nil
  client.webSeedOwner = nil

proc discardCandidate(client: TorrentClient, pi: int) =
  if client.pieceMgr.pieces[pi].state != psOptimistic: return
  client.pieceMgr.failAndResetPiece(pi)
  discard client.events.trySend(ClientEvent(kind: cekPieceStateChanged,
    changedPieceIndex: pi, changedPieceState: psEmpty))

proc dropCandidates(client: TorrentClient, all = false) =
  # Ownership is checked again after hashing, so a quick skip followed by
  # re-selection cannot revive a previous candidate for the same index.
  if client.disk != nil:
    let q = client.disk
    for job in q.jobs:
      let pi = job.payload.index
      if job.abandoned or job.stage == dsWriting or (not all and client.isSelectedPiece(pi)):
        continue
      job.abandoned = true
      if job.done != nil: client.webSeedInterrupted = true
      if job.summary.optimistic: inc q.abandonedCandidates
      else: q.ordinaryBytes -= job.payload.data.len
      if client.pieceMgr.pieces[pi].state == psComplete:
        client.pieceMgr.failAndResetPiece(pi)
      else:
        client.discardCandidate(pi)
    if all:
      q.sources = default(typeof(q.sources))
      q.clearReadCache()
      q.withdrawSlots()
    q.wake.set()
  if client.verifying != nil and not client.verifying.abandoned and
      (all or not client.isSelectedPiece(client.verifying.pieceIndex)):
    client.discardCandidate(client.verifying.pieceIndex)
    # Keep the byte budget reserved until the detached hash actually exits.
    client.verifying.abandoned = true
  let pending = client.optimisticVerifyQueue.len
  for i in 0 ..< pending:
    let pi = client.optimisticVerifyQueue.popFirst()
    if all or not client.isSelectedPiece(pi): client.discardCandidate(pi)
    else: client.optimisticVerifyQueue.addLast(pi)
  if all:
    client.sampleHints.clear()
    client.sampleCredit = 0
    client.sampleAdvance = 0
    client.sampleGroup = 0
    # A full rollback can reopen the only piece offered by a peer. Selective
    # changes refresh all interests in refreshSelection just below.
    for peer in client.activePeers:
      peer.interestCandidate = 0

proc refreshSelection(client: TorrentClient): CpsVoidFuture {.cps.} =
  client.dropCandidates()
  if client.config.shareMode: client.refreshShare(epochTime())
  if client.webSeedPiece > 0 and not client.isSelectedPiece(client.webSeedPiece - 1):
    # Prevent an immediate reselection from reviving a refunded operation.
    client.webSeedInterrupted = true
    client.closeWebSeed()
  elif client.webSeedPiece == 0:
    client.closeWebSeed()
  if client.webSeedWake != nil: client.webSeedWake.set()
  let peerKeys = client.snapshotPeerKeys()
  var ki = 0
  while ki < peerKeys.len:
    let pk = peerKeys[ki]
    inc ki
    if pk notin client.peers:
      continue
    let p = client.peers[pk]

    # Drop in-flight requests for pieces that are no longer selected.
    # Send cancel messages and decrement pendingRequests to keep pipeline in sync.
    var ri = 0
    while ri < p.activeRequests.len:
      let req = p.activeRequests[ri]
      if not client.isSelectedPiece(req.pieceIdx):
        # Look up block length for cancel message (default to BlockSize if unknown)
        var blkLen = client.pieceMgr.blockLength(req.pieceIdx, req.offset)
        if blkLen <= 0: blkLen = BlockSize
        # Send cancel to peer so it stops sending unwanted data
        if p.state == psActive:
          discard p.queueDownloadCancel(req.pieceIdx, req.offset, blkLen)
        client.unregisterRacer(req.pieceIdx, req.offset, pk)
        client.pieceMgr.cancelBlockRequest(req.pieceIdx, req.offset)
        p.dropRequestAt(ri)
      else:
        inc ri

    if p.state == psActive and p.peerBitfield.len > 0:
      let hasNeeded = client.peerHasNeededSelectedPiece(p)
      if hasNeeded and not p.amInterested:
        p.queueInterest(true)
      elif not hasNeeded and p.amInterested:
        p.queueInterest(false)
      if hasNeeded and not client.streamPending:
        client.requestBlocks(p)

  # Include partials whose last peer left before the selection changed.
  # Unselected HTTP reservations have already been interrupted above.
  let pm = client.pieceMgr
  if pm != nil:
    if client.webSeedPiece > 0 and not client.isSelectedPiece(client.webSeedPiece - 1) and
       pm.pieces[client.webSeedPiece - 1].state == psEmpty:
      pm.resetPiece(client.webSeedPiece - 1)
    if client.hasSkippedPieces and pm.partialBufferBytes > 0:
      for pi in pm.partialPieces:
        if not client.isSelectedPiece(pi): pm.resetPiece(pi)
    if client.streamPending: client.scheduleStream(epochTime())
    else: client.resumePartialWaiters()

proc completionView(operation: CpsVoidFuture): CpsVoidFuture =
  # CPS cancellation halts the continuation at its next await. A caller may
  # cancel its wait, but the operation must still release its acquired mutex
  # and finish any blocking file I/O before another task can close storage.
  if operation.finished: return operation
  let view = newCpsVoidFuture()
  view.ensureShared()
  view.pinFutureRuntime()
  operation.addCallback(proc() =
    if not view.finished:
      if operation.hasError: view.fail(operation.getError())
      else: view.complete()
  )
  view

proc releaseBackground(client: TorrentClient, peer: PeerConn, count, protectThrough: int): int =
  # Ordinary playback only releases work outside the window. A streaming
  # seek can also reclaim a later deadline for an earlier missing piece.
  # Local cancellation never penalizes the source's completion rate.
  let pm = client.pieceMgr
  for i in countdown(peer.activeRequests.high, 0):
    if result >= count: break
    let req = peer.activeRequests[i]
    if client.inPlayback(req.pieceIdx) and req.pieceIdx <= protectThrough: continue
    let length = pm.blockLength(req.pieceIdx, req.offset)
    if not peer.queueDownloadCancel(req.pieceIdx, req.offset, length): break
    client.unregisterRacer(req.pieceIdx, req.offset, peer.cachedAddr)
    pm.cancelBlockRequest(req.pieceIdx, req.offset)
    peer.dropRequestAt(i)
    inc result

proc preemptPlayback(client: TorrentClient, peer: PeerConn) =
  # On a seek, release a small part of a full pipeline, and only if this
  # peer can actually deliver the new window. Do not send a burst of CANCELs
  # for small overlapping playhead updates or when the disk is full.
  let target = client.requestTarget(peer)
  if target <= 0 or peer.pendingRequests != target or peer.requestRetryAt > 0: return
  let pm = client.pieceMgr
  let cap = min(16, max(1, target div 4))
  var free = 0
  for pi in client.playbackPieces(peer):
    free += pm.getNeededBlocks(pi, cap - free).len
    if free == cap: break
  if free == 0: return
  discard client.releaseBackground(peer, free)

proc makePlaybackRoom(client: TorrentClient) =
  # A previous seek or a second slow source can already occupy the extra
  # slot. On a real seek reclaim just one non-playing request train, only
  # when a peer can serve the new window. Keep all received bytes cached.
  let pm = client.pieceMgr
  if not pm.atPartialLimit(urgent = true): return
  let streaming = client.playback.window.streaming
  var nearest = client.playback.past
  var pending: Table[int, int]
  if streaming:
    # Use the same admission decision as the actual dispatch. In particular
    # a reader waiting for capacity, an over-budget pipeline, or a queue
    # already beyond the time horizon cannot use a newly freed slot.
    for source in client.streamSources(epochTime(), seek = true):
      let pi = pm.firstUnassembled(source.peer.peerBitfield, client.playback.first, nearest)
      if pi >= 0: nearest = pi
    if nearest == client.playback.past: return
  for p in client.activePeers:
    if not streaming and p.requestRetryAt == 0 and p.interestCandidate >= 0 and
        p.peerBitfield.len > 0 and p.commands != nil and not p.commands.isClosed and
        (not p.peerChoking or p.allowedFastSet.len > 0):
      let target = client.requestTarget(p)
      if target > 0 and p.pendingRequests <= target:
        for pi in client.playback.first ..< nearest:
          if hasPiece(p.peerBitfield, pi) and pm.pieces[pi].state in {psPartial, psEmpty} and
             (not p.peerChoking or uint32(pi) in p.allowedFastSet):
            nearest = pi
            break
    for r in p.activeRequests:
      if (streaming or not client.inPlayback(r.pieceIdx)) and client.webSeedPiece != r.pieceIdx + 1 and
         pm.pieces[r.pieceIdx].totalLength > BlockSize and
         pm.pieces[r.pieceIdx].state in {psEmpty, psPartial}:
        pending.mgetOrPut(r.pieceIdx, 0) += 1
  if nearest == client.playback.past or pm.canStartPiece(nearest) or pending.len == 0: return
  var victim = -1
  for pi, count in pending:
    if client.inPlayback(pi) and pi <= nearest: continue
    if victim < 0 or count < pending[victim] or
       (count == pending[victim] and pm.pieces[pi].receivedBytes < pm.pieces[victim].receivedBytes):
      victim = pi
  if victim < 0: return
  for p in client.activePeers:
    discard client.releaseRequests(p, p.cachedAddr, cancel = true, piece = victim)

proc configurePlayback(client: TorrentClient, requested: PlaybackWindow) =
  if not requested.active:
    if not client.playback.window.active or client.playback.window.automatic: return
    client.resetStream()
    client.playback = PlaybackSchedule()
    if client.config.shareMode: return
    client.advanceStreamPriority(restart = true)
    client.wakeScheduler()
    if client.state == csDownloading and client.pieceMgr != nil:
      client.refillPeerQueues()
    return
  let fi = requested.fileIndex
  let info = addr client.metainfo.info
  if client.state in {csStopping, csStopped} or client.pieceMgr == nil or
     fi < 0 or fi >= info.files.len or info.pieceLength <= 0 or
     not client.selectedFile(fi, client.filePriorities.getOrDefault(fi, "normal")):
    raise newException(ValueError, "Playback requires a selected file with metadata")
  let size = info.files[fi].length
  if requested.offset < 0 or requested.offset >= size or requested.length <= 0 or
     requested.bytesPerSecond < 0:
    raise newException(ValueError, "Playback offset, length or byte rate is out of range")
  let previous = client.playback
  var w = info[].playbackSchedule(requested, info[].fileOffset(fi))
  if w.first < 0 or w.past > client.pieceMgr.totalPieces:
    raise newException(ValueError, "Playback bytes have no corresponding pieces")
  var seek = not previous.window.active or previous.window.automatic or
             previous.window.fileIndex != fi or
             previous.window.streaming != requested.streaming or
             w.first < previous.first or w.first >= previous.past
  # Probing a trailer can jump over outstanding work inside the original
  # read-ahead. Treat that as a seek so a full queue can serve it now.
  # Ordinary advancement only crosses pieces already assembled.
  if not seek and client.state == csDownloading and not client.config.shareMode:
    for pi in previous.first ..< w.first:
      if client.pieceMgr.pieces[pi].state notin CompletedStates:
        seek = true
        break
  if not seek: w.webBurst = previous.webBurst
  # Extending read-ahead at an unchanged playhead must not postpone deadlines.
  if not seek and previous.startByte == w.startByte: w.started = previous.started
  if previous.window.streaming and not requested.streaming: client.resetStream()
  client.playback = w
  # Share mode may read an already verified range. A seek must never
  # withdraw requests from the single authorized piece to make room.
  if client.state == csDownloading and not client.config.shareMode:
    if seek:
      client.makePlaybackRoom()
      client.wakeScheduler()
    if requested.streaming:
      let now = epochTime()
      if seek or previous.first != w.first or previous.past != w.past:
        client.adoptStreamRequests(now)
      if client.streamPending: client.scheduleStream(now, seek = seek)
      else: client.refillPeerQueues()
    else:
      for peer in client.orderedSources():
        if seek:
          peer.playbackBurst = 0
          client.preemptPlayback(peer)
        client.requestBlocks(peer)
    if client.webSeedWake != nil: client.webSeedWake.set()

proc changePlayback(client: TorrentClient, requested: PlaybackWindow): CpsVoidFuture {.cps.} =
  await lock(client.mtx)
  try:
    client.configurePlayback(requested)
  finally:
    unlock(client.mtx)

proc setPlaybackWindow*(client: TorrentClient, fileIndex: int, offset, length: int64,
                        bytesPerSecond: int64 = 0): CpsVoidFuture =
  ## Prioritize [offset, offset + length) of a selected file, clipped at EOF.
  ## Offsets are file-relative. A zero rate uses 1 MiB/s. Invalid ranges and
  ## deselected files raise ValueError without replacing the current window.
  ## Share mode reports readable bytes but does not schedule by playback order.
  completionView(client.changePlayback(PlaybackWindow(active: true, fileIndex: fileIndex,
    offset: offset, length: length, bytesPerSecond: bytesPerSecond)))

proc setStreamingWindow*(client: TorrentClient, fileIndex: int, offset, length: int64,
                         bytesPerSecond: int64 = 0): CpsVoidFuture =
  ## Schedule the same verified file window as setPlaybackWindow, in strict
  ## deadline order across the swarm. Reissue to seek or advance read-ahead.
  ## clearPlaybackWindow restores ordinary scheduling in either mode.
  completionView(client.changePlayback(PlaybackWindow(active: true, streaming: true,
    fileIndex: fileIndex, offset: offset, length: length, bytesPerSecond: bytesPerSecond)))

proc clearPlaybackWindow*(client: TorrentClient): CpsVoidFuture =
  ## Restore file priorities, including any rolling stream window.
  completionView(client.changePlayback(PlaybackWindow()))

proc failStorage(client: TorrentClient, problem: string)
proc fenceStorage(client: TorrentClient, invalidateReads: bool): CpsVoidFuture
proc flushHaves(peer: PeerConn, checked: PieceManager = nil)
proc withdrawTrackerCompletion(client: TorrentClient)

proc applyDiskSelection(storage: StorageManager, selected, verified: seq[bool],
                        signal: CpsVoidFuture): CpsFuture[seq[int]] =
  if currentRuntime().runtimeFlavor == rfMultiThread:
    return spawnBlocking(proc(): seq[int] {.gcsafe.} =
      storage.updateSelection(selected, verified, proc(): bool {.gcsafe.} = signal.finished))
  completedFuture(storage.updateSelection(selected, verified,
    proc(): bool {.gcsafe.} = signal.finished))

proc promoteFiles(client: TorrentClient, selected, verified: seq[bool]): CpsFuture[seq[int]] {.cps.} =
  # A promotion can both rehash existing files and commit valid boundary
  # fragments. Reserve in a fixed order before entering the blocking pool.
  let r = client.config.sharedDisk
  let signal = client.stopSignal
  if not await r.scans.takeUntilStop(signal): return @[]
  var hashing, writing = false
  var lost: seq[int]
  try:
    hashing = await r.hashes.takeUntilStop(signal)
    if hashing: writing = await r.writes.takeUntilStop(signal)
    if writing:
      lost = await client.storageMgr.applyDiskSelection(selected, verified, signal)
  finally:
    if writing: r.writes.release()
    if hashing: r.hashes.release()
    r.scans.release()
  return lost

proc updateStorageSelection(client: TorrentClient, selected: seq[bool],
                            promoting: bool): CpsVoidFuture {.cps.} =
  # The worker owns storage while the caller holds mtx. Never let a worker
  # access the live piece manager or publish new priorities before disk I/O
  # succeeds. A pure skip does not need to examine any verified pieces.
  let storage = client.storageMgr
  if storage == nil or not client.initialCheckComplete: return
  if client.disk != nil: await client.fenceStorage(true)
  let signal = client.stopSignal
  if signal.finished: return
  var verified: seq[bool]
  if promoting and client.pieceMgr.verifiedCount > 0:
    verified = newSeq[bool](client.pieceMgr.totalPieces)
    for i in 0 ..< verified.len:
      verified[i] = client.pieceMgr.pieces[i].state == psVerified
  var lost: seq[int]
  try:
    if client.config.sharedDisk != nil and verified.len > 0:
      lost = await client.promoteFiles(selected, verified)
    else:
      lost = await storage.applyDiskSelection(selected, verified, signal)
  except CatchableError as err:
    client.failStorage("Could not change the file selection — " & err.msg)
    raise err
  if lost.len == 0 or signal.finished: return
  # Revoke just the missing pieces. Keep unrelated partial blocks, outstanding
  # requests and transfer counters. buildSelectedPiecesMask recounts the new
  # verified selection before we refill any peer queues.
  for pi in lost:
    client.pieceMgr.failAndResetPiece(pi)
  if client.state == csSeeding: client.state = csDownloading
  client.withdrawTrackerCompletion()
  # A pending uTP batch predates this check. As in a full recheck, drain
  # only surviving HAVEs before any withdrawal can reach the peer.
  client.havesPending = false
  for peer in client.activePeers:
    if peer.deferredHaves.len > 0: peer.flushHaves(client.pieceMgr)
    peer.invalidateUploads()
    peer.markedSeedAt = 0
    if peer.superSeedHidden:
      peer.retirePeer()
      continue
    let extId = peer.extensions.remoteId(ExtLtDontHave)
    if extId != 0:
      for pi in lost:
        discard peer.commands.trySend(extendedMsg(extId, encodeLtDonthave(pi)))

proc changePriority(client: TorrentClient, fileIndex: int,
                    priority: string): CpsVoidFuture {.cps.} =
  if fileIndex < 0: return
  await lock(client.mtx)
  try:
    if client.state notin {csStopping, csStopped} and
       (client.pieceMgr == nil or fileIndex < client.metainfo.info.files.len):
      let pr = priority.toLowerAscii
      if client.pieceMgr != nil:
        let count = client.metainfo.info.files.len
        let previous = client.filePriorities.getOrDefault(fileIndex, "normal")
        if client.selectedFile(fileIndex, previous) != (pr != "skip"):
          var selected = client.initialFileSelection()
          if selected.len == 0:
            selected.setLen(count)
            for i in 0 ..< count: selected[i] = true
          selected[fileIndex] = pr != "skip"
          await client.updateStorageSelection(selected, pr != "skip")
      if client.state notin {csStopping, csStopped}:
        if pr in ["high", "sequential", "stream", "skip"]:
          client.filePriorities[fileIndex] = pr
        else:
          client.filePriorities.del(fileIndex)
        # Keep the original BEP 53 filter even when its last file is skipped.
        if client.selectedFiles.len > 0 and pr != "skip":
          client.selectedFiles.incl(fileIndex)
        client.buildSelectedPiecesMask()
        if client.pieceMgr != nil:
          await client.refreshSelection()
  finally:
    unlock(client.mtx)

proc setFilePriority*(client: TorrentClient, fileIndex: int,
                      priority: string): CpsVoidFuture =
  ## Change one file to stream, sequential, high, normal or skip and refill peer queues.
  ## Cancellation stops waiting for the update, preserving serialized changes.
  completionView(client.changePriority(fileIndex, priority))

proc changePriorities(client: TorrentClient, priorities: seq[string]): CpsVoidFuture {.cps.} =
  var problem = ""
  await lock(client.mtx)
  try:
    if client.state notin {csStopping, csStopped}:
      if client.pieceMgr == nil or priorities.len != client.metainfo.info.files.len:
        problem = "File selection does not match the torrent"
      else:
        var selected = newSeq[bool](priorities.len)
        var changed = false
        var promoting = false
        for i, priority in priorities:
          if priority notin ["normal", "high", "sequential", "stream", "skip"]:
            problem = "Unknown file priority"
            break
          selected[i] = priority != "skip"
          if selected[i] != client.selectedFile(i, client.filePriorities.getOrDefault(i, "normal")):
            changed = true
            if selected[i]: promoting = true
        if problem.len == 0:
          if changed:
            await client.updateStorageSelection(selected, promoting)
          if client.state notin {csStopping, csStopped}:
            client.replaceFileSelection(priorities)
            await client.refreshSelection()
  finally:
    unlock(client.mtx)
  if problem.len > 0: raise newException(ValueError, problem)

proc setFilePriorities*(client: TorrentClient, priorities: seq[string]): CpsVoidFuture =
  ## Replace all priorities in metainfo order with one scheduler update.
  ## Validate the whole selection before dropping any in-flight requests.
  completionView(client.changePriorities(priorities))

proc reserveDestination*(registry: DownloadDestinations, baseDir: string): DownloadReservation =
  ## Reserve a payload root and its descendants. Use on the same executor
  ## as the clients and release after the last operation on the files.
  if registry == nil: return nil
  var key = if baseDir.isAbsolute: baseDir else: baseDir.absolutePath
  key = key.normalizedPath
  when defined(macosx):
    key = payloadPathKey(key, ignoreCase = true)
  # Include the separator so "demo" cannot collide with "demo-extra".
  key.normalizePathEnd(trailingSep = true)
  for root in registry.roots:
    if key.startsWith(root) or root.startsWith(key):
      raise newException(StorageError,
        "The folder " & baseDir & " overlaps another active torrent's download folder.")
  registry.roots.add(key)
  DownloadReservation(registry: registry, key: key)

proc releaseDestination*(claim: DownloadReservation) =
  ## Idempotent, including after another transfer has reused this root.
  if claim == nil or claim.registry == nil: return
  let i = claim.registry.roots.find(claim.key)
  if i >= 0: claim.registry.roots.del(i)
  claim.registry = nil

proc prepareStorage(client: TorrentClient, info: TorrentInfo) =
  # On the owning executor, before dispatching any file I/O. Construction
  # only prepares file offsets and checks the volume path syntax.
  let baseDir = client.config.downloadDir / info.name
  let storage = newStorageManager(info, baseDir, client.config.expectedVolumeId,
                                  seedSource = client.config.seedSource,
                                  fileCacheBudget = client.config.fileCacheBudget,
                                  scanWorker = client.config.sharedDisk.extraScanWorker())
  client.destination = client.config.sharedDestinations.reserveDestination(baseDir)
  client.storageMgr = storage

proc releaseDestination(client: TorrentClient) =
  client.destination.releaseDestination()
  client.destination = nil

proc scanDisk(sm: StorageManager, initialize: bool, stopSignal: CpsVoidFuture,
              selected: seq[bool], resumeDir: string): seq[bool] =
  proc cancelled(): bool {.gcsafe.} = stopSignal.finished
  if initialize:
    return sm.openAndVerify(resumeDir, selected, cancelled)
  sm.verifyExistingFiles(sm.info, cancelled)

proc scanUnrestricted(client: TorrentClient, initialize: bool): CpsFuture[seq[bool]] =
  # The caller owns the file handles exclusively until this future resolves.
  # Convert synchronous failures into a failed future too, so both execution
  # modes unwind through the same CPS error and mutex-release path.
  try:
    # Reserve the destination on the owning executor. Folder conflicts and
    # failed opens must both reach the same asynchronous teardown path.
    if initialize: client.prepareStorage(client.metainfo.info)
    let sm = client.storageMgr
    let stopSignal = client.stopSignal
    let selected = if initialize: client.initialFileSelection() else: @[]
    let resumeDir = client.config.resumeDir
    let rt = currentRuntime()
    if rt.runtimeFlavor == rfMultiThread:
      return spawnBlocking(proc(): seq[bool] {.gcsafe.} =
        sm.scanDisk(initialize, stopSignal, selected, resumeDir)
      )
    completedFuture(sm.scanDisk(initialize, stopSignal, selected, resumeDir))
  except CatchableError as e:
    failedFuture[seq[bool]](e)

proc scanShared(client: TorrentClient, initialize: bool): CpsFuture[seq[bool]] {.cps.} =
  let r = client.config.sharedDisk
  if not await r.scans.takeUntilStop(client.stopSignal): return @[]
  var verified: seq[bool]
  try:
    if await r.hashes.takeUntilStop(client.stopSignal):
      try:
        verified = await client.scanUnrestricted(initialize)
      finally:
        r.hashes.release()
  finally:
    r.scans.release()
  return verified

proc scanStorage(client: TorrentClient, initialize = false): CpsFuture[seq[bool]] =
  if client.config.sharedDisk == nil: client.scanUnrestricted(initialize)
  else: client.scanShared(initialize)

proc invalidateTransfers(client: TorrentClient) =
  client.dropCandidates(all = true)
  # In-flight hashes and HTTP requests belong to the previous disk state.
  inc client.storageGeneration
  client.webSeedPiece = 0
  client.webSeedActiveUrl = ""
  client.closeWebSeed()
  for seed in client.webSeeds:
    if seed.state == wssDownloading: seed.state = wssIdle

const HaveBatchLimit = 8

proc flushHaves(peer: PeerConn, checked: PieceManager) =
  # Deferred availability belongs to this connection only. A disk
  # recheck can invalidate a previously verified piece before the flush.
  for i, index in peer.deferredHaves:
    if checked == nil or (index.int < checked.totalPieces and
                          checked.pieces[index.int].state == psVerified):
      var msg = haveMsg(index)
      msg.startsHaveBatch = checked == nil and i == 0 and peer.deferredHaves.len > 1
      discard peer.commands.trySend(msg)
  peer.deferredHaves.setLen(0)

proc announcePiece(client: TorrentClient, peer: PeerConn, pi: int, retire: bool) =
  # A separate uTP packet for every HAVE can cost more than receiving
  # the piece on a busy swarm. Delay only announcements the remote cannot
  # use to request data. Queue all of them before interest retirement.
  if peer.transport == ptUtp and not retire and hasPiece(peer.peerBitfield, pi):
    peer.deferredHaves.add(pi.uint32)
    if peer.deferredHaves.len < HaveBatchLimit:
      client.havesPending = true
      return
    peer.flushHaves()
  else:
    if peer.deferredHaves.len > 0: peer.flushHaves()
    discard peer.commands.trySend(haveMsg(pi.uint32))

proc flushAnnouncements(client: TorrentClient) =
  client.havesPending = false
  for peer in client.activePeers:
    if peer.deferredHaves.len > 0: peer.flushHaves()

proc applyRecheck(client: TorrentClient, verified: seq[bool]) =
  # No suspension here. Replace the old accounting and peer queues atomically.
  let pm = client.pieceMgr
  client.invalidateTransfers()
  pm.raceTracker.raced.clear()
  pm.raceTracker.extraOwners = 0
  var lost, found: seq[int]
  for pi, valid in verified:
    let had = pm.pieces[pi].state == psVerified
    if had and not valid: lost.add(pi)
    if valid and not had: found.add(pi)
    pm.failAndResetPiece(pi)
  client.restoreVerifiedPieces(verified)
  client.streamHistory.starts.clear()
  client.havesPending = false
  if lost.len > 0: client.withdrawTrackerCompletion()
  if client.state in {csDownloading, csSeeding}:
    client.state = if pm.isComplete: csSeeding else: csDownloading
    if not pm.isComplete: client.knownSeeders.clear()
  for peer in client.activePeers:
    if peer.deferredHaves.len > 0: peer.flushHaves(pm)
    for req in peer.activeRequests:
      let length = pm.blockLength(req.pieceIdx, req.offset)
      discard peer.queueDownloadCancel(req.pieceIdx, req.offset, length)
    peer.forgetRequests()
    peer.markedSeedAt = 0
    if client.state == csSeeding and (peer.peerUploadOnly or client.peerIsSeed(peer)):
      client.markPeerAsSeed(peer)
    if peer.superSeedHidden:
      # A failed recheck invalidates the advertised view. A new connection
      # gets an ordinary, accurate bitfield as a downloader.
      if not client.initialSeed: peer.retirePeer()
      continue
    let extId = peer.extensions.remoteId(ExtLtDontHave)
    if extId != 0:
      for pi in lost:
        discard peer.commands.trySend(extendedMsg(extId, encodeLtDonthave(pi)))
    for pi in found:
      discard peer.commands.trySend(haveMsg(uint32(pi)))

proc scanForRecheck(client: TorrentClient): CpsFuture[seq[bool]] {.cps.} =
  # Keep the failed scan handler separate from the caller's lock cleanup.
  # Older CPS transforms can skip a nested handler inside try/finally.
  try:
    let verified = await client.scanStorage()
    return verified
  except CatchableError as err:
    client.failStorage("Could not recheck files — " & err.msg)
    raise err

proc recheckStorage(client: TorrentClient): CpsVoidFuture {.cps.} =
  await lock(client.mtx)
  try:
    if client.storageMgr != nil and client.pieceMgr != nil and
       client.state in {csIdle, csDownloading, csSeeding}:
      # The mutex excludes new disk reads, but a peer may still be pacing a
      # previously read block. Revoke those payloads before scanning the files.
      for peer in client.activePeers: peer.invalidateUploads()
      if client.disk != nil: await client.fenceStorage(true)
      let verified = await client.scanForRecheck()
      if client.state notin {csStopping, csStopped}:
        client.applyRecheck(verified)
        await client.refreshSelection()
  finally:
    unlock(client.mtx)

proc recheckAllPieces*(client: TorrentClient): CpsVoidFuture =
  ## Hash the current files on disk and resume missing or damaged pieces.
  ## Read-only seed sources stop on a mismatch and never repair an original.
  ## Cancelling the wait leaves the serialized scan running through cleanup.
  completionView(client.recheckStorage())

proc storeVerified(storage: StorageManager, stopped: CpsVoidFuture,
                   pieceIdx: int, data: string): bool {.gcsafe.} =
  if stopped.finished: return false
  if storage == nil: raise newException(StorageError, "storage is not available")
  storage.writePiece(pieceIdx, data)
  true

proc verifyAndStore(client: TorrentClient, pieceIdx: int): CpsFuture[bool] =
  # The caller holds the per-torrent mutex through the disk operation.
  # No other task can reuse these file positions, recheck, or close the
  # handles. Transfer the buffer to one job for both hashing and writing.
  let pm = client.pieceMgr
  let expected = pm.info.pieceCheck(pieceIdx)
  let storage = client.storageMgr
  let stopped = client.stopSignal
  let data = move pm.pieces[pieceIdx].data
  proc store(): bool {.gcsafe.} =
    if not expected.checkPiece(data): return false
    storage.storeVerified(stopped, pieceIdx, data)
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      return spawnBlocking(store)
    completedFuture(store())
  except CatchableError as err:
    failedFuture[bool](err)

proc readUploadBlock(storage: StorageManager, pieceIdx, offset, length: int): CpsFuture[string] =
  # A cold read or external drive must not stall unrelated client sessions.
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      return spawnBlocking(proc(): string {.gcsafe.} =
        storage.readBlock(pieceIdx, offset, length)
      )
    completedFutureOwned(storage.readBlock(pieceIdx, offset, length))
  except CatchableError as err:
    failedFuture[string](err)

proc tryUtpReconnect(client: TorrentClient, key: string): CpsVoidFuture {.cps.} =
  ## Attempt to upgrade a TCP peer connection to uTP for lower overhead.
  ## Snapshots transferable state, closes TCP, and re-adds the peer with
  ## uTP preference. On success, pekConnected restores the snapshot.
  ## On failure, pekDisconnected re-queues for TCP.
  if key notin client.peers:
    return
  let peer: PeerConn = client.peers[key]
  if peer.transport != ptTcp or peer.state != psActive:
    return
  if client.utpMgr == nil or not client.config.enableUtp:
    return
  if client.isOwnAddress(peer.ip, peer.port): return
  if key in client.utpReconnectInProgress:
    return
  let now: float = epochTime()
  if key in client.utpReconnectCooldown:
    if now - client.utpReconnectCooldown[key] < UtpReconnectCooldownSec:
      return

  btDebug "[UTP-RECON] Upgrading TCP peer to uTP: ", key

  # 1. Snapshot transferable state
  let snapshot = UtpReconnectSnapshot(
    peerBitfield: peer.peerBitfield,
    pendingHaveAll: peer.pendingHaveAll,
    extensions: peer.extensions,
    remotePeerId: peer.remotePeerId,
    peerInterested: peer.peerInterested,
    amInterested: peer.amInterested,
    peerUploadOnly: peer.peerUploadOnly,
    isSuperSeeder: peer.isSuperSeeder,
    source: peer.source,
    swarm: client.swarmFor(peer.infoHash),
    bytesDownloaded: peer.bytesDownloaded,
    bytesUploaded: peer.bytesUploaded,
    connectedAt: peer.connectedAt,
    priority: peer.priority,
    pexFlags: peer.pexFlags or uint8(pexUtp)
  )
  client.utpReconnectState[key] = snapshot
  client.utpReconnectInProgress.incl(key)
  client.utpReconnectCooldown[key] = now

  # 2. Cancel active requests and unregister racers
  let freed = client.releaseRequests(peer, key)

  # 3. Remove bitfield contribution from availability
  if peer.peerBitfield.len > 0:
    client.updateAvailability(peer.peerBitfield, false)

  # 4. Close the TCP stream (sets state to psDisconnected)
  peer.closeStream()

  # 5. Remove from peers table, adjust counters
  let peerIp: string = peer.ip
  let peerPort: uint16 = peer.port
  client.releasePeerSlot(key)

  if freed: client.refillPeerQueues()

  # 6. Re-add with uTP preference in the slot we just released.
  let started: bool = await client.addPeer(peerIp, peerPort, snapshot.source,
    snapshot.pexFlags, bypassBackoff = true,
    utpConnectTimeoutMs = UtpPreferredTimeoutMs, swarm = snapshot.swarm)

  if not started:
    btDebug "[UTP-RECON] Failed to start uTP reconnect for ", key
    client.utpReconnectInProgress.excl(key)
    client.utpReconnectState.del(key)
    # Clearing a PEX preference alone would still start a fresh uTP dial.
    discard client.queuePeerIfNeeded(peerIp, peerPort, snapshot.source,
      snapshot.pexFlags and (not uint8(pexUtp)), snapshot.swarm, tcpOnly = true)

proc cancelPieceRacers(client: TorrentClient, pieceIdx: int): HashSet[string] =
  # Every peer request has an owner in the race table. Usually all racers
  # were already cancelled on receipt, so avoid scanning every peer queue.
  let pm = client.pieceMgr
  if pm.raceTracker.raced.len == 0: return
  for blk in pm.pieces[pieceIdx].blockEntries:
    for key in pm.getRacingPeers(pieceIdx, blk.offset):
      let p = client.peers.getOrDefault(key)
      if p != nil and p.removeActiveRequest(pieceIdx, blk.offset):
        discard p.queueDownloadCancel(pieceIdx, blk.offset, blk.length)
        result.incl(key)
    pm.clearRaceEntry(pieceIdx, blk.offset)

proc onPieceVerified(client: TorrentClient, pieceIdx: int,
                     excludeKey: string): CpsVoidFuture {.cps.} =
  ## Common path after a piece has been hashed and stored.
  ## Assumes mutex is held. Announces HAVE, clears race entries, prunes
  ## stale requests, refills pipelines, checks completion + seed transition.
  await client.events.send(ClientEvent(kind: cekPieceVerified,
    pieceIndex: pieceIdx,
    pieceState: client.pieceMgr.pieces[pieceIdx].state))

  # Collect peer keys once — reused for HAVE broadcast, pruning, and seed transition.
  let peerKeys = client.snapshotPeerKeys()

  let pruned = client.cancelPieceRacers(pieceIdx)
  let done = client.wantedComplete
  let canRace = client.config.enableRacing and client.nearEndgame
  let endgame = canRace and not done and not client.config.shareMode and client.inEndgame
  let streaming = client.streamPending
  let drained = not streaming and client.streamHistory.dispatching
  for prk in peerKeys:
    let prPeer = client.peers.getOrDefault(prk)
    if prPeer != nil and prPeer.state == psActive:
      let retire = done or (prPeer.amInterested and
          prPeer.interestCandidate in [0, pieceIdx + 1] and
          not client.peerHasNeededSelectedPiece(prPeer))
      client.announcePiece(prPeer, pieceIdx, retire)
      if retire:
        prPeer.retireInterest()
      elif not endgame and not streaming and not drained and prk != excludeKey and
           (prk in pruned or (canRace and prPeer.pendingRequests == 0)):
        client.requestBlocks(prPeer)
  if done: client.havesPending = false
  if streaming: client.scheduleStream(epochTime())
  elif drained: client.refillPeerQueues()
  elif endgame: client.refillEndgame()

  if client.state == csDownloading and client.pieceMgr.isComplete:
    client.state = csSeeding
    for swarm in SwarmRoute: client.wakeSeedDiscovery(swarm, completed = true)
    if client.trackerCompleted != nil: client.trackerCompleted.complete()
    await client.events.send(ClientEvent(kind: cekCompleted))
    # Keep upload slots already granted while downloading.
    for key in peerKeys:
      let peer = client.peers.getOrDefault(key)
      if peer != nil and peer.state == psActive and (peer.peerUploadOnly or client.peerIsSeed(peer)):
        client.markPeerAsSeed(peer)
    client.refillUploads()

proc markStopped(client: TorrentClient) =
  if client.state == csStopped: return
  client.state = csStopped
  discard client.events.trySend(ClientEvent(kind: cekStopped))

proc stop*(client: TorrentClient) =
  ## Signal an active client to stop. Idle clients stop immediately.
  ## Repeated requests preserve the terminal state and emit no extra event.
  if client.state in {csStopping, csStopped}: return
  let idle = client.state == csIdle
  client.state = csStopping
  client.unregisterLsd()
  client.signalStop()
  # Close first so parked senders unwind and cannot refill the inbox.
  # The consumer exits on stop, and close alone retains buffered payloads.
  client.peerEvents.close()
  while client.peerEvents.tryRecv().isSome: discard
  if client.metadataProbe:
    # Do not keep a dial or a metadata stream alive past the deadline
    # while the shared DHT subscription finishes leaving its last round.
    for peer in client.peers.values: peer.retirePeer()
  if idle: client.markStopped()

proc stopForShutdown*(client: TorrentClient) =
  ## Request an orderly application quit, including during an existing pause.
  ## Only the wait for stopped tracker replies is shortened. Join start()
  ## before releasing shared resources or exiting the runtime.
  if client == nil or client.state == csStopped: return
  if not client.shutdownSignal.finished: client.shutdownSignal.complete()
  client.stop()

proc failStorage(client: TorrentClient, problem: string) =
  # Retrying the same I/O against an unavailable drive cannot make progress.
  # A fresh start rechecks files before advertising any pieces.
  if client.state notin {csStarting, csDownloading, csSeeding}: return
  client.storageFailure = newException(StorageError, problem)
  discard client.events.trySend(ClientEvent(kind: cekError, errMsg: problem))
  client.stop()

proc finishPiece(client: TorrentClient, pieceIdx: int, sourceKey: string,
                 valid: bool, failure: string): CpsVoidFuture {.cps.} =
  # Called with mtx held, after the hash and (only if it matched) the write.
  let pm = client.pieceMgr
  if valid:
    # Preserve a successful write even if pause arrived during the job.
    pm.applyVerification(pieceIdx, true)
    client.rememberContributor(sourceKey)
    if client.hasSkippedPieces and client.isSelectedPiece(pieceIdx):
      client.selectedVerifiedBytes += pm.pieces[pieceIdx].totalLength
    if client.state notin {csStopping, csStopped}:
      await client.onPieceVerified(pieceIdx, sourceKey)
  else:
    if client.sharePiece == pieceIdx + 1: client.sharePiece = 0
    discard client.cancelPieceRacers(pieceIdx)
    if pm.pieces[pieceIdx].state == psOptimistic:
      if failure.len > 0 or client.state notin {csStopping, csStopped}:
        inc pm.optimisticFailed
      client.discardCandidate(pieceIdx)
    else:
      pm.failAndResetPiece(pieceIdx)
    if client.state in {csStopping, csStopped}: return
    if failure.len > 0:
      client.failStorage("Could not store piece " & $pieceIdx & " — " & failure)
    else:
      if client.streamPriority.files.len > 0: client.advanceStreamPriority(reopened = pieceIdx)
      await client.refreshSelection()

include "./private/client_disk.nim.inc"

proc commitPiece(client: TorrentClient, pieceIdx: int, sourceKey: string): CpsVoidFuture {.cps.} =
  # Ordinary pieces use a single blocking-pool job for both operations.
  var valid = false
  var failure = ""
  try:
    valid = await client.verifyAndStore(pieceIdx)
  except CatchableError as err:
    failure = err.msg
  await client.finishPiece(pieceIdx, sourceKey, valid, failure)

proc queueHolepunch(peer: PeerConn, msg: HolepunchMsg): bool =
  if peer.transport == ptWebRtc: return false
  let id = peer.extensions.remoteId(UtHolepunchName)
  id != 0 and peer.state == psActive and
    peer.commands.trySend(extendedMsg(id, encodeHolepunchMsg(msg)))

proc relayRendezvous(client: TorrentClient, requester: PeerConn, hp: HolepunchMsg) =
  let target = client.findConnectedPeerByEndpoint(hp.ip, hp.port)
  var code: uint32
  if hp.port == 0 or hp.ip in ["::", "0.0.0.0"] or
      requester.holepunchPort == 0 or requester.ip == "incoming":
    code = HpErrNoSuchPeer
  elif requester == target or ptUtp in client.ownTransports(hp.ip, hp.port):
    code = HpErrNoSelf
  elif target == nil or target.infoHash != requester.infoHash or
      target.holepunchPort == 0 or target.ip == "incoming":
    code = HpErrNotConnected
  elif not target.extensions.supportsExtension(UtHolepunchName):
    code = HpErrNoSupport
  elif not target.queueHolepunch(connectMsg(requester.ip, requester.holepunchPort)):
    code = HpErrNotConnected
  else:
    discard requester.queueHolepunch(connectMsg(target.ip, target.holepunchPort))
    return
  discard requester.queueHolepunch(errorMsg(hp.ip, hp.port, code))

proc takeHolepunchTarget(client: TorrentClient, key: string) =
  client.removePendingPeer(key)
  client.failedPeers.del(key)
  client.alternateFailures.del(key)

proc attachIntroduction(peer: PeerConn, route: HolepunchRoute) =
  # Never pin the relay's PeerConn or give a duplicate control frame
  # another vote. The wire greeting disambiguates a hybrid's two swarms.
  if route.via.key.len == 0 or peer.introducedBy.len > 0 or peer.pendingIntroductions.len >= 2: return
  for existing in peer.pendingIntroductions:
    if existing.swarm == route.swarm: return
  peer.pendingIntroductions.add(route)

proc beginHolepunch(client: TorrentClient, key: string, relay: PeerConn = nil,
                    owner: PeerConn = nil) =
  if relay == nil:
    client.hp.markInFlight(key)
  else:
    client.hp.markInFlight(key, via = (relay.cachedAddr, relay.connGeneration), swarm = relay.infoHash,
                           since = relay.transportStartedAt)
  let winner = if owner != nil: owner else: client.peers.getOrDefault(key)
  if winner != nil: winner.attachIntroduction(client.hp.activeIntroduction(key))
  client.takeHolepunchTarget(key)

proc confirmHolepunch(client: TorrentClient, peer: PeerConn) =
  # Endpoint tables expire, rotate and are reused. Only this transport's
  # own evidence can promote it, once, after its peer handshake succeeds.
  let routes = move(peer.pendingIntroductions)
  if peer.transport != ptUtp or peer.introducedBy.len != 0 or peer.closedByPolicy or
      peer.slotRotated or not (peer.wasConnected or peer.handshakeComplete) or
      not client.holepunchEnabled or client.config.route.isProxied or
      client.peers.getOrDefault(peer.cachedAddr) != peer: return
  for route in routes:
    if route.swarm != peer.requestedSwarm: continue
    let via = route.via
    let relay = client.peers.getOrDefault(via.key)
    if relay != nil and relay != peer and relay.state == psActive and
        relay.connGeneration == via.generation and relay.infoHash == route.swarm:
      inc relay.relayedConnections
    peer.source = srcHolepunch
    peer.introducedBy = via.key
    client.recordPeer(peer.cachedAddr, "Holepunch connected", peer.connGeneration, via.key, peer)
    client.hp.recordSuccess(peer.cachedAddr, route.probe)
    btDebug "[HP] SUCCESS: connected to ", peer.cachedAddr, " (inbound=", peer.inbound, ")"
    return

proc accountEstablishedRoute(client: TorrentClient, peer: PeerConn) =
  if peer.routeAccounted: return
  peer.routeAccounted = true
  let key = peer.cachedAddr
  if peer.pendingIntroductions.len != 0: client.confirmHolepunch(peer)
  if peer.duringRendezvous and not peer.inbound and peer.source != srcHolepunch:
    inc client.hp.exchange.directWins
  peer.matchedConnect = false
  peer.duringRendezvous = false
  if peer.introducedBy.len > 0: return
  if peer.inbound and peer.transport == ptUtp and client.hp.needsConfirmation(key) and
      client.hp.expectedIncoming(key, peer.incomingSynAt) and
      client.hp.expectedOn(key, peer.requestedSwarm):
    # Keep the original relay identity until CONNECT, rejection or expiry.
    return
  else:
    # An inbound uTP accepted before its handshake may belong to the
    # other swarm of the same hybrid. Don't retain a provisional badge.
    if peer.source == srcHolepunch:
      peer.source = if peer.inbound: srcIncoming else: srcUnknown
    client.hp.removeTarget(key)

proc matchLateConnect(client: TorrentClient, relay, peer: PeerConn, received: float) =
  # The uTP SYN and even the BitTorrent handshake can beat the relay's
  # CONNECT. Only the exact, recently accepted UDP endpoint is evidence.
  # A shared IP, a TCP listen port or an extension flag is insufficient.
  if peer == relay or peer.closedByPolicy or peer.slotRotated: return
  if not peer.inbound:
    # A fresh tracker/PEX route can start dialing after our RENDEZVOUS.
    # Only the relay we asked can join that specific, still-open uTP dial.
    # Keep its original discovery source and TCP fallback until the actual
    # transport and swarm have been confirmed by the peer handshake.
    let via: RelayRef = (relay.cachedAddr, relay.connGeneration)
    if not peer.duringRendezvous or peer.wasConnected or peer.routeAccounted or
        (peer.handshakeAt > 0 and received > peer.handshakeAt) or
        peer.requestedSwarm != relay.infoHash or
        not client.hp.expectedFrom(peer.cachedAddr, via): return
    if not peer.handshakeComplete and peer.handshakeAt == 0 and
        (peer.yieldedToIncoming or peer.connectionStep == stepTcpConnect or
         (peer.transport == ptTcp and not peer.dialingUtp)):
      # The socket lost a crossed SYN or entered TCP fallback. Retain the
      # reply for an incoming winner without crediting the TCP transport.
      client.hp.rememberConnect(peer.cachedAddr, via, relay.infoHash, received,
                                relayStarted = relay.transportStartedAt)
      return
    if peer.state notin {psConnecting, psHandshaking}:
      # The greeting may already be buffered behind this frame. Compare
      # wire times, never convert a completed direct win into an introduction.
      if peer.transport != ptUtp or peer.handshakeAt == 0 or
          (peer.state == psDisconnected and not peer.handshakeComplete): return
    if peer.transport != ptUtp and not peer.dialingUtp: return
    peer.matchedConnect = true
    client.beginHolepunch(peer.cachedAddr, relay)
    return
  if (peer.state == psDisconnected and (not peer.handshakeComplete or
      received > peer.transportClosedAt)) or peer.transport != ptUtp or
      ((peer.wasConnected or peer.handshakeComplete) and peer.requestedSwarm != relay.infoHash): return
  if peer.source == srcHolepunch and peer.pendingIntroductions.len > 0 and client.hasAlternate:
    peer.attachIntroduction(((relay.cachedAddr, relay.connGeneration), relay.infoHash, false))
    return
  if peer.source != srcIncoming: return
  peer.source = srcHolepunch
  client.beginHolepunch(peer.cachedAddr, relay)
  client.hp.clearExpected(peer.cachedAddr)
  # Otherwise pekConnected will account for this attempt after the handshake.
  if peer.wasConnected or peer.routeAccounted:
    client.confirmHolepunch(peer)

proc currentConnect(client: TorrentClient, relay, target: PeerConn,
                    key: string, received, now: float): bool =
  # A busy inbox can delay a frame past another connection's lifetime,
  # regardless of whether the relay is still connected when it drains.
  if received <= 0 or received > now or now - received >= DefaultExpectedSec: return false
  if client.hp.isInFlight(key):
    # Two independent introductions may race the same inbound greeting.
    # Keep one per swarm until that connection identifies the winner.
    if target == nil or not target.inbound or target.wasConnected or not client.hasAlternate or
        target.pendingIntroductions.len != 1 or target.pendingIntroductions[0].swarm == relay.infoHash:
      return false
  let solicited = client.hp.isExpected(key, now)
  if solicited and not client.hp.solicitedConnect(key, (relay.cachedAddr, relay.connGeneration),
                                                  relay.infoHash, received, now): return false
  let accepted = if target == nil: now
                 elif target.inbound and target.incomingSynAt > 0:
                   min(target.incomingSynAt, target.transportStartedAt)
                 else: target.transportStartedAt
  let relayed = relay.transportStartedAt
  if accepted < relayed or received < relayed: return false
  if solicited and target != nil and target.inbound and
      not client.hp.expectedIncoming(key, target.incomingSynAt, now): return false
  if client.hp.reusedEndpoint(key, received, now): return false
  if accepted <= received: return received - accepted < DefaultExpectedSec
  # Apply the same future-SYN grace as a deferred invitation even if
  # acceptance ran before the queued frame reached this handler.
  if target != nil and target.inbound and not solicited and
      accepted - received >= IncomingConnectGraceSec: return false
  true

proc admitIntroducedSyn(client: TorrentClient, ip: string, port: uint16, swarm: array[20, byte]) =
  # Only validated, still-live CONNECTs can wake a restricted listener.
  # A packet queued during the race keeps its original receive time.
  if not client.config.disableIncomingPeers or client.utpMgr == nil: return
  let window = client.hp.introductionWindow(peerKey(ip, port), swarm)
  if window.until > window.since:
    client.utpMgr.allowIntroducedPeer(ip, port, swarm, window.since, window.until)

proc matchRelayRefusal(client: TorrentClient, relay: PeerConn, key: string,
                       code: uint32, receivedAt, now: float) =
  # The reader can pass EOF or withdraw the extension while this answer
  # is queued. A refusal still belongs to the exact outstanding request.
  let via: RelayRef = (relay.cachedAddr, relay.connGeneration)
  if receivedAt <= 0 or receivedAt < relay.transportStartedAt or receivedAt > now or
      (relay.transportClosedAt > 0 and receivedAt > relay.transportClosedAt) or
      not client.hp.solicitedConnect(key, via, relay.infoHash, receivedAt, now): return
  client.releaseRendezvous(key)
  client.recordPeer(key, "Relay declined — " & errorName(code), 0, relay.cachedAddr)
  client.hp.relayError(key, relay.cachedAddr, code, now)

proc handleHolepunch(client: TorrentClient, relay: PeerConn,
                     payload: string, receivedAt: float): CpsVoidFuture {.cps.} =
  if not client.holepunchEnabled or client.config.route.isProxied or
      relay.state != psActive or not client.acceptsFinalExtension(relay, UtHolepunchName):
    return
  var hp: HolepunchMsg
  try:
    hp = decodeHolepunchMsg(payload)
  except ValueError as err:
    client.hp.lastError = err.msg
    return
  let ip = unmapIpv4(hp.ip)
  if not client.supportsPeerFamily(ip) or client.peerIpBlocked(ip): return
  let key = peerKey(ip, hp.port)
  let via: RelayRef = (relay.cachedAddr, relay.connGeneration)
  case hp.msgType
  of HpRendezvous:
    client.relayRendezvous(relay, hp)
  of HpError:
    client.matchRelayRefusal(relay, key, hp.errCode, receivedAt, epochTime())
  of HpConnect:
    if client.utpMgr == nil or client.utpMgr.closed or
        not validRelayEndpoint(ip, hp.port, relay) or ptUtp in client.ownTransports(ip, hp.port):
      return
    let existing = client.peers.getOrDefault(key)
    if not client.currentConnect(relay, existing, key, receivedAt, epochTime()): return
    defer: client.admitIntroducedSyn(ip, hp.port, relay.infoHash)
    if existing == nil:
      client.refreshRendezvous(epochTime())
      for slot in client.rendezvousSlots:
        if slot.accepting and slot.key == key:
          # The inbound stream already won. Preserve this CONNECT until
          # the listener dispatches it instead of opening a second dial.
          client.hp.rememberConnect(key, via, relay.infoHash, receivedAt,
                                    relayStarted = relay.transportStartedAt)
          return
    client.releaseRendezvous(key)
    if existing != nil:
      client.matchLateConnect(relay, existing, receivedAt)
      return
    if client.findConnectedPeerByEndpoint(ip, hp.port) != nil: return
    if client.deferKnownSeed(key): return
    # Backoff suppresses a new dial. A different relay's valid CONNECT
    # can still explain an independently admitted inbound stream.
    if client.hasPeerSlot and (not client.hp.isBackedOff(key) or client.hp.isExpected(key)):
      let started = await client.addPeer(ip, hp.port, srcHolepunch,
        uint8(pexUtp) or uint8(pexHolepunch), bypassBackoff = true,
        utpConnectTimeoutMs = HolepunchDirectUtpTimeoutMs, swarm = client.swarmFor(relay.infoHash))
      if started:
        client.beginHolepunch(key, relay)
        return
    client.hp.rememberConnect(key, via, relay.infoHash, receivedAt,
                              relayStarted = relay.transportStartedAt)
  else: discard

proc updateUploadOnly(client: TorrentClient, peer: PeerConn, enabled: bool) =
  # A partial seed may start downloading again. Keep the seeder mark
  # if the peer's bitfield independently shows it has every piece.
  let wasEnabled = peer.peerUploadOnly
  peer.peerUploadOnly = enabled
  if enabled:
    client.markPeerAsSeed(peer)
  elif wasEnabled and not client.peerIsSeed(peer):
    client.clearSeedMark(peer)

proc updatePeerCapabilities(client: TorrentClient, key: string, peer: PeerConn,
                            registry: ExtensionRegistry) =
  # Live negotiation supersedes PEX hints. Withdrawing relay support
  # immediately releases outstanding requests for an alternate relay.
  peer.pexHasHolepunch = peer.transport != ptWebRtc and registry.supportsExtension(UtHolepunchName)
  if peer.pexHasHolepunch:
    peer.pexFlags = peer.pexFlags or uint8(pexHolepunch)
  else:
    peer.pexFlags = peer.pexFlags and not uint8(pexHolepunch)
    client.hp.forgetRelay(key)
  if key in client.pexPeerFlags:
    client.pexPeerFlags[key] = (client.pexPeerFlags[key] and not uint8(pexHolepunch)) or
      (peer.pexFlags and uint8(pexHolepunch))
  client.updateUploadOnly(peer, registry.uploadOnly)
  # A browser's ICE address is not a TCP/uTP listen endpoint. Do not mix
  # it with the address advertised by an extension handshake.
  peer.remoteListenPort = if peer.transport == ptWebRtc: 0'u16 else: registry.remoteListenPort
  if peer.remoteListenPort > 0 and key in client.pexPeerFlags and key notin client.pexReports:
    # Never copy third-party hints across endpoints or overwrite another report.
    let advertised = peerKey(peer.ip, peer.remoteListenPort)
    if advertised notin client.pexReports:
      client.pexPeerFlags[advertised] = client.pexPeerFlags[key]

proc acceptPeerBlock(client: TorrentClient, peer: PeerConn, pi, offset: int,
                     data: sink string, arrivalClock: float,
                     drained: var seq[PeerConn]): bool =
  # Only called after consuming this peer's outstanding request. Replays
  # and unsolicited payloads never become votes or extend the pipeline.
  let pm = client.pieceMgr
  let piece = addr pm.pieces[pi]
  let bi = blockIndex(offset)
  if piece[].blockAt(bi).state == bsReceived:
    client.requestMetrics.duplicateBytes += data.len
    let sampled = bi < 8 and (piece.sampleMask and (1'u8 shl bi)) != 0
    if sampled: client.requestMetrics.sampledBytes += data.len
    if pm.trackAgreement and piece.state == psPartial and
       pm.checkBlockAgreement(pi, offset,
         data.toOpenArrayByte(0, data.len - 1), peer.remotePeerId) and sampled:
      piece.sampleMatched = true
    return false

  # Keep the adaptive pipeline tied to actual delivered throughput.
  if client.sampleAdvance > 0: dec client.sampleAdvance
  peer.recordDelivery(arrivalClock, data.len)
  if peer.amChoking and peer.contributedBytes == data.len:
    client.considerReciprocity(peer)
  let others = pm.getRacingPeers(pi, offset)
  var keep: seq[string]
  if others.len > 0 and not (client.playback.window.streaming and client.inPlayback(pi)) and
      client.canSample(pi) and
      piece.receivedBytes + data.len < piece.totalLength and
      piece.consensus.sampledBlockCount < client.config.optimisticMinAgreeBlocks and
      peer.remotePeerId != default(array[20, byte]):
    var ids = @[peer.remotePeerId]
    for key in others:
      let p = client.peers.getOrDefault(key)
      if p == nil or p.remotePeerId == default(array[20, byte]) or p.remotePeerId in ids:
        continue
      keep.add(key)
      ids.add(p.remotePeerId)
      if ids.len == client.config.optimisticMinAgreePeers: break
    if ids.len < client.config.optimisticMinAgreePeers: keep.setLen(0)
  if client.disk != nil and piece.receivedBytes == 0:
    # A previous partial may have been discarded before verification.
    client.disk.sources[pi mod MaxRecentPieces].labels.setLen(0)
  client.disk.noteSource(pi, peer.cachedAddr)
  let length = data.len
  result = pm.receiveBlock(pi, offset, move(data), peer.remotePeerId, sample = keep.len > 0)
  if result and client.streamHistory.starts.len > 0:
    let now = epochTime()
    let lag = if arrivalClock > 0: max(0.0, peer.requestClock(now) - arrivalClock) else: 0.0
    client.finishStreamPiece(pi, now - lag)
  if result and client.playback.window.automatic and client.playback.first == pi:
    client.advanceStreamPriority()
  # Keep just enough *existing* racers to answer the sample. Missing votes
  # never delay completion. Cancel the rest exactly as in ordinary endgame.
  for key in others:
    if key in keep: continue
    let racer = client.peers.getOrDefault(key)
    if racer != nil and racer.removeActiveRequest(pi, offset):
      discard racer.queueDownloadCancel(pi, offset, length)
      if racer.pendingRequests == 0: drained.add(racer)
    client.unregisterRacer(pi, offset, key)

proc refillAfterBlock(client: TorrentClient, peer: PeerConn, drained: seq[PeerConn],
                      previous, previousExtra: int) =
  if client.streamPending:
    if drained.len > 0 or peer.refillDue(client.requestTarget(peer)):
      client.scheduleStream(epochTime())
    return
  if client.streamHistory.dispatching:
    client.refillPeerQueues()
    return
  client.resumePartialWaiters()
  let pm = client.pieceMgr
  if pm == nil or client.state != csDownloading or not client.needsBlocks: return
  let remaining = pm.raceTracker.raced.len
  let shrinking = remaining in 1 .. 4 and remaining < previous
  if (shrinking or previousExtra > pm.raceTracker.extraOwners) and
      client.config.enableRacing and not client.config.shareMode and
      pm.raceTracker.maxRacers > 1 and client.inEndgame:
    client.refillEndgame()
    return
  # Let the source making progress take the next distinct work first.
  if client.peers.getOrDefault(peer.cachedAddr) == peer and
      peer.refillDue(client.requestTarget(peer)):
    client.requestBlocks(peer)
  if drained.len > 0 and not client.inEndgame:
    # A losing peer with no pending requests cannot trigger another
    # refill itself. Restore distinct work after the winner.
    for other in drained:
      if other.pendingRequests == 0 and client.peers.getOrDefault(other.cachedAddr) == other:
        client.requestBlocks(other)

proc enqueueCandidate(client: TorrentClient, pi: int): bool =
  let pm = client.pieceMgr
  if not client.config.enableOptimisticVerification or not client.canSample(pi) or
     not pm.meetsOptimisticThreshold(pi, client.config.optimisticMinAgreePeers,
                                     client.config.optimisticMinAgreeBlocks):
    return false
  pm.markOptimistic(pi)
  if client.disk == nil: client.optimisticVerifyQueue.addLast(pi)
  discard client.events.trySend(ClientEvent(kind: cekPieceStateChanged,
    changedPieceIndex: pi, changedPieceState: psOptimistic))
  if client.verifyReady != nil: client.verifyReady.set()
  true

proc metadataProgress*(client: TorrentClient): tuple[pieces, received: int] =
  ## Read under mtx. Count the BEP 9 metadata blocks plus any BEP 52
  ## proof batches identified after the file tree has been parsed.
  if client.layerExchange != nil:
    let raw = (client.rawInfoDict.len + MetadataBlockSize - 1) div MetadataBlockSize
    return (raw + client.layerExchange.batches, raw + client.layerExchange.receivedBatches)
  if client.metadataExchange != nil:
    return (client.metadataExchange.numPieces, client.metadataExchange.receivedCount)

proc requestLayers(client: TorrentClient, now: float) =
  # Called under mtx. Prefer peers advertising the requested pieces,
  # but metadata-only sources can also know a complete piece layer.
  let window = client.layerExchange
  if window == nil or client.state != csDownloading: return
  let keys = client.snapshotPeerKeys()
  for i, slot in window.slots.mpairs:
    if slot.source.len != 0:
      let p = client.peers.getOrDefault(slot.source)
      if p != nil and p.connGeneration == slot.generation and p.state == psActive:
        if now - slot.sentAt < MetadataTimeoutSec: continue
        p.hashRetryAt = now + RequestRetrySec
      slot.source = ""
    var source: PeerConn
    for j in 0 ..< keys.len:
      let p = client.peers.getOrDefault(keys[(i + j) mod keys.len])
      if p == nil or not p.usingV2 or p.state != psActive or
          p.commands.isClosed or p.slotDraining or p.hashRetryAt > now: continue
      if p.pendingHaveAll != hasPiece(p.peerBitfield, slot.firstPiece):
        source = p
        break
      if source == nil: source = p
    if source != nil and source.commands.trySend(PeerMessage(id: msgHashRequest,
        hashRequest: slot.request)):
      slot.source = source.cachedAddr
      slot.generation = source.connGeneration
      slot.sentAt = now

proc finishMetainfo(client: TorrentClient): CpsVoidFuture {.cps.} =
  if client.state != csDownloading: return
  client.layerExchange = nil
  client.metainfo.rawInfoDict = client.rawInfoDict
  if client.metainfo.info.layersComplete:
    client.metainfo.rawPieceLayers = client.metainfo.info.encodePieceLayers()
  elif not client.metainfo.info.usesV1Fallback:
    raise newException(MetainfoError, "missing authenticated magnet piece layers")
  if client.config.metadataOnly:
    discard client.events.trySend(ClientEvent(kind: cekMetadataReady))
    client.stop()
    return
  let pieceCount = client.metainfo.info.pieceCount
  client.pieceMgr = newPieceManager(client.metainfo.info, client.config.maxRacersPerBlock,
                                     client.config.enableOptimisticVerification,
                                     client.config.partialBytes)
  client.availability = newSeq[int](pieceCount)
  client.buildSelectedPiecesMask()
  for pending in client.activePeers:
    pending.resolveMagnetAvailability(pieceCount)
  let verified = await client.scanStorage(initialize = true)
  if client.state in {csStopping, csStopped}: return
  client.restoreVerifiedPieces(verified)
  if client.peerHistoryEnabled():
    await client.restorePeerHistory()
    if client.state in {csStopping, csStopped}: return
  if client.pieceMgr.isComplete:
    client.state = csSeeding
    for swarm in SwarmRoute: client.wakeSeedDiscovery(swarm, completed = true)
    # Mark all connected seeders for eviction
    let markKeys = client.snapshotPeerKeys()
    var mki = 0
    while mki < markKeys.len:
      let mkk = markKeys[mki]
      mki += 1
      if mkk in client.peers:
        let sp = client.peers[mkk]
        if sp.state == psActive and (sp.peerUploadOnly or client.peerIsSeed(sp)):
          client.markPeerAsSeed(sp)
  # Rebuild availability from all connected peers' bitfields
  let peerKeys = client.snapshotPeerKeys()
  var avi = 0
  while avi < peerKeys.len:
    let apk = peerKeys[avi]
    avi += 1
    if apk in client.peers:
      let ap = client.peers[apk]
      if ap.state != psActive:
        # A disconnect can wait in peerEvents while metadata is installed.
        # Its cached bits never contributed to this new availability table.
        ap.peerBitfield.setLen(0)
        ap.pendingHaveAll = false
        ap.pieceInventory = (0, 0)
      elif ap.peerBitfield.len > 0:
        client.updateAvailability(ap.peerBitfield, true)

  # Send bitfield to all connected peers
  let hidden = client.initialSeed
  let streaming = client.streamPending
  let bf = if hidden: newBitfield(client.pieceMgr.totalPieces)
           else: client.pieceMgr.generateBitfield()
  var bfi = 0
  while bfi < peerKeys.len:
    let pk = peerKeys[bfi]
    bfi += 1
    if pk in client.peers:
      let p = client.peers[pk]
      if p.state == psActive:
        p.superSeedHidden = hidden
        if hidden and p.peerSupportsFastExt: discard p.commands.trySend(haveNoneMsg())
        else: discard p.commands.trySend(bitfieldMsg(bf))
        if hidden: client.offerSeedPiece(p)
        client.advertiseMetadata(p)
        # Check if peer has pieces we need and start downloading
        if p.peerBitfield.len > 0:
          if client.peerHasNeededSelectedPiece(p):
            p.queueInterest(true)
            if not streaming: client.requestBlocks(p)
  # Rank all peers unchoked during metadata exchange together. The first
  # table entry must not claim a whole stream before the rest are eligible.
  if streaming: client.scheduleStream(epochTime())
  if client.config.shareMode: client.refreshShare(epochTime())
  await client.events.send(ClientEvent(kind: cekProgress,
    progressSampledAt: getMonoTime(),
    completedPieces: client.pieceMgr.verifiedCount,
    totalPieces: client.pieceMgr.totalPieces,
    downloadRate: 0.0, uploadRate: 0.0,
    peerCount: client.connectedPeerCount))

proc announceLsd(client: TorrentClient, port = LsdPort)

proc receiveMetainfo(client: TorrentClient, raw: sink string, now: float): CpsVoidFuture {.cps.} =
  # A BTIH-only request cannot ask legacy peers for v2 hashes. In that case
  # stay exclusively in the v1 swarm, retaining the validated pad layout.
  let legacy = client.metadataExchange.infoHashV2 == default(Hash256)
  var parsed = parseRawInfoDict(raw, client.metainfo.info.infoHash, allowV1Fallback = legacy)
  if (not legacy and parsed.infoHashV2 != client.metadataExchange.infoHashV2) or
      (client.metadataExchange.hasV1 and parsed.infoHashV1 != client.metadataExchange.infoHash):
    raise newException(MetainfoError, "metadata does not contain every requested magnet identity")
  if client.metadataProbe and parsed.isPrivate:
    client.stop()
    return
  client.metainfo.info = move(parsed)
  client.rawInfoDict = move(raw)
  client.metadataExchange = nil
  client.isPrivate = client.metainfo.info.isPrivate
  if not client.isPrivate and client.metainfo.urlList.len > 0:
    client.webSeeds = webSeedSources(client.metainfo, client.config.seedKinds)
  client.configureTrackerList(embedded = false)
  client.applyPrivateProtocolGating()
  client.metadataWindow = nil
  client.wakePex()
  client.routesResolved()
  # A magnet can listen for peers before its privacy is known, but must
  # not publish either hash until the authenticated info dictionary arrives.
  if client.lsdSock != nil and not client.isPrivate: client.announceLsd()
  if client.metainfo.info.layersComplete or client.metainfo.info.usesV1Fallback:
    await client.finishMetainfo()
  else:
    client.layerExchange = newLayerExchange(client.metainfo.info)
    client.requestLayers(now)

proc leafHashes(client: TorrentClient, peer: PeerConn,
                span: HashRange, q: HashRequest): CpsFuture[seq[Hash256]] {.cps.} =
  # The event loop holds mtx. Fence the disk queue before borrowing its
  # file handles, then read only verified bytes, in bounded chunks.
  if client.disk != nil: await client.fenceStorage(false)
  if client.state notin {csDownloading, csSeeding} or client.pieceMgr == nil or
      client.storageMgr == nil: return @[]
  let generation = client.storageGeneration
  let pieceLength = client.metainfo.info.pieceLength
  let base = int(client.metainfo.info.fileOffset(span.fileIndex) div pieceLength)
  let width = pieceLength div MerkleBlockSize
  var hashes = newSeq[Hash256](span.leafCount)
  var filled = 0
  while filled < span.realLeaves:
    let index = span.firstLeaf + filled
    let piece = base + index div width
    if peer.state != psActive or client.pieceMgr.pieces[piece].state != psVerified:
      return @[]
    let offset = index mod width * MerkleBlockSize
    let length = min(min((span.realLeaves - filled) * MerkleBlockSize, 1024 * 1024),
                     client.metainfo.info.pieceSize(piece) - offset)
    var data: string
    var failure: string
    try:
      data = await client.storageMgr.readUploadBlock(piece, offset, length)
    except CatchableError as err:
      failure = err.msg
    if client.state notin {csDownloading, csSeeding} or
        generation != client.storageGeneration or
        client.pieceMgr.pieces[piece].state != psVerified:
      return @[]
    if failure.len > 0 or data.len != length:
      discard peer.commands.trySend(PeerMessage(id: msgHashReject, hashRequest: q))
      client.failStorage("Could not read verified piece " & $piece & " — " & failure)
      return @[]
    var pos = 0
    while pos < data.len:
      let past = min(data.len, pos + MerkleBlockSize)
      hashes[filled] = sha256(data.toOpenArray(pos, past - 1))
      inc filled
      pos = past
  return hashes

proc serveHashes(client: TorrentClient, peer: PeerConn, q: HashRequest): CpsVoidFuture {.cps.} =
  # Hash requests may arrive while choked. Keep slow readers from queuing
  # unbounded responses behind a rate-limited socket.
  if peer.commands.len >= MaxQueuedUploads * 2:
    peer.retirePeer()
    return
  var reply: string
  if not peer.slotDraining and peer.usingV2 and client.metainfo.info.layersComplete:
    let span = client.metainfo.info.hashRange(q)
    if span.valid and peer.canQueueHashes(span.replyBytes):
      var leaves: seq[Hash256]
      if span.leafCount > 0:
        leaves = await client.leafHashes(peer, span, q)
      if client.state notin {csDownloading, csSeeding} or peer.state != psActive: return
      reply = client.metainfo.info.hashReply(q, leaves)
  if reply.len == 0 or not peer.tryQueueHashes(q, move(reply)):
    discard peer.commands.trySend(PeerMessage(id: msgHashReject, hashRequest: q))

proc matchFinalHolepunch(client: TorrentClient, relay: PeerConn, evt: PeerEvent) =
  # A relay may close or withdraw support after a negotiated reply
  # while that frame is still queued. Keep its original local ID and
  # recheck current policy. Never respond, forward, reserve a slot or
  # issue a new dial on the strength of the old negotiation.
  if not client.holepunchEnabled or client.config.route.isProxied or
      client.utpMgr == nil or client.utpMgr.closed or
      not client.acceptsFinalExtension(relay, UtHolepunchName, evt.hpLocalId): return
  let now = epochTime()
  var msg: HolepunchMsg
  try:
    msg = decodeHolepunchMsg(evt.extPayload)
  except ValueError:
    return
  if msg.msgType notin [HpConnect, HpError]: return
  let ip = unmapIpv4(msg.ip)
  if not validRelayEndpoint(ip, msg.port, relay) or not client.supportsPeerFamily(ip) or
      client.peerIpBlocked(ip) or ptUtp in client.ownTransports(ip, msg.port): return
  let key = peerKey(ip, msg.port)
  if msg.msgType == HpError:
    if evt.hpLocalId != 0:
      client.matchRelayRefusal(relay, key, msg.errCode, evt.hpReceivedAt, now)
    return
  let target = client.peers.getOrDefault(key)
  if not client.currentConnect(relay, target, key, evt.hpReceivedAt, now): return
  defer: client.admitIntroducedSyn(ip, msg.port, relay.infoHash)
  if target == nil:
    if client.findConnectedPeerByEndpoint(ip, msg.port) != nil: return
    let via: RelayRef = (relay.cachedAddr, relay.connGeneration)
    client.hp.rememberConnect(key, via, relay.infoHash, evt.hpReceivedAt, now, relay.transportStartedAt)
    return
  if target.inbound and target.state != psHandshaking and
      not (target.wasConnected or target.handshakeComplete): return
  if target.handshakeComplete and target.requestedSwarm != relay.infoHash: return
  client.matchLateConnect(relay, target, evt.hpReceivedAt)

when defined(cpsWebTorrent):
  proc finishWebHandshake(client: TorrentClient, peer: PeerConn, key: string) =
    # The event loop checks the generation before dispatch. A connected
    # event and the eventual disconnect settle the same claim only once.
    if key notin client.webHandshakes or
        client.webHandshakes[key].generation != peer.connGeneration: return
    client.webHandshakes.del(key)
    if peer.handshakeComplete:
      inc client.webCounters.handshakes
      peer.timeline.establishedAt = epochTime()
      client.appendPeerEvent(peer.webEvent(false))
    elif not peer.closedByPolicy and not peer.slotRotated and
        client.state in {csDownloading, csSeeding}:
      inc client.webCounters.failed

# Without the disk pipeline, only a completing piece or a read needs to
# suspend. Keep their continuations out of ordinary per-block processing.
proc finishDirectBlock(client: TorrentClient, peer: PeerConn, pi: int, key: string,
                       drained: sink seq[PeerConn], previous, previousExtra: int): CpsVoidFuture {.cps.} =
  await client.commitPiece(pi, key)
  client.refillAfterBlock(peer, drained, previous, previousExtra)
  if client.stallUntil.ticks != 0: client.abandonStallDrain()

proc serveDirectBlock(client: TorrentClient, peer: PeerConn, key: string,
                      pieceIdx, reqBegin, reqLength: int, requestedAt: float): CpsVoidFuture {.cps.} =
  # Storage shares file positions with writes and rechecks.
  let peerSupportsFast = peer.peerSupportsFastExt
  var blockData: string = ""
  var readError: string = ""
  try:
    blockData = await client.storageMgr.readUploadBlock(pieceIdx, reqBegin, reqLength)
  except CatchableError as e:
    readError = e.msg
  if client.state in {csStopping, csStopped}:
    discard
  elif readError.len > 0:
    inc peer.timeline.declined
    # Do not keep advertising verified data that can no longer be read.
    if peerSupportsFast and key in client.peers:
      discard peer.commands.trySend(rejectRequestMsg(pieceIdx.uint32, reqBegin.uint32, reqLength.uint32))
    client.failStorage("Could not read verified piece " & $pieceIdx & " — " & readError)
  elif peer.state == psActive and client.peers.getOrDefault(key) == peer:
    btDebug "[SEED-DBG] Sending PIECE to ", key, " piece=", pieceIdx, " offset=", reqBegin, " len=", blockData.len
    # sendPieceBlock only queues a command. An interrupted or throttled
    # write must not count towards the tracker upload total or ratio.
    if peer.uploadAccount == nil: peer.uploadAccount = client.pieceMgr
    await peer.sendPieceBlock(pieceIdx.uint32, reqBegin.uint32, move(blockData), requestedAt)

proc receivePeerBlock(client: TorrentClient, peer: PeerConn, evt: var PeerEvent): CpsVoidFuture =
  let key {.cursor.} = evt.peerAddr
  if peer.inboxBlocks > 0: dec peer.inboxBlocks
  if client.pieceMgr == nil:
    if peer.peerSupportsFastExt and peer.state == psActive:
      peer.closeReason = "Unrequested Fast block"
      peer.retirePeer()
    return
  let pm = client.pieceMgr
  let pi = evt.blockIndex.int
  let offset = evt.blockBegin.int
  let handledAt = epochTime()
  let validLength = evt.blockData.len == pm.blockLength(pi, offset)
  let received = if not validLength: 0.0
                 elif evt.blockRequestClock > 0: evt.blockRequestClock
                 else: peer.requestClock(handledAt)
  if not peer.removeActiveRequest(pi, offset, received):
    if peer.peerSupportsFastExt and peer.state == psActive and
        not peer.consumeCancelledDownload(evt.blockIndex, evt.blockBegin, evt.blockData.len.uint32) and
        not peer.recentDownload(evt.blockIndex, evt.blockBegin, evt.blockData.len.uint32):
      peer.closeReason = "Unrequested Fast block"
      peer.retirePeer()
    return
  let previous = pm.raceTracker.raced.len
  let previousExtra = pm.raceTracker.extraOwners
  client.unregisterRacer(pi, offset, key)
  if not validLength:
    client.deferRequest(peer, pi, offset)
    return
  peer.noteReceivedBlock(evt.blockIndex, evt.blockBegin, evt.blockData.len.uint32,
    if evt.blockReceivedAt > 0: evt.blockReceivedAt else: handledAt)
  # Measure response before local dispatch delay, but restart the
  # silence timeout only once the inbox is making progress again.
  peer.requestProgressAt = peer.requestClock(handledAt)
  peer.silentTurns = 0
  peer.recordDownloadWait(evt.blockBudgetWait)
  client.peerBlockBytes += evt.blockData.len
  var drained: seq[PeerConn]
  if client.acceptPeerBlock(peer, pi, offset, move(evt.blockData), received, drained):
    let candidate = client.enqueueCandidate(pi)
    if client.disk != nil:
      discard client.queueDiskPiece(pi, key)
    elif not candidate:
      return client.finishDirectBlock(peer, pi, key, move(drained), previous, previousExtra)
  client.refillAfterBlock(peer, drained, previous, previousExtra)
  if client.stallUntil.ticks != 0: client.abandonStallDrain()

proc requestPeerBlock(client: TorrentClient, peer: PeerConn, evt: PeerEvent): CpsVoidFuture =
  let key {.cursor.} = evt.peerAddr
  btDebug "[SEED-DBG] pekRequest from ", key, " piece=", evt.reqIndex, " offset=", evt.reqBegin, " len=", evt.reqLength
  let pieceIdx = evt.reqIndex.int
  let reqBegin = evt.reqBegin.int
  let reqLength = evt.reqLength.int
  let isAllowedFast = evt.reqIndex in peer.outboundAllowedFast
  let requestedAt = epochTime()
  inc peer.timeline.requested
  if peer.timeline.firstRequestAt == 0: peer.timeline.firstRequestAt = requestedAt
  if peer.slotDraining or (peer.amChoking and not isAllowedFast):
    inc peer.timeline.declined
    # BEP 6: explicitly reject choked requests (only if peer supports fast ext).
    btDebug "[SEED-DBG] Rejecting REQUEST from ", key, ": we are choking (amChoking=true, allowedFast=false)"
    if peer.peerSupportsFastExt:
      discard peer.commands.trySend(rejectRequestMsg(evt.reqIndex, evt.reqBegin, evt.reqLength))
    elif peer.slotDraining:
      discard client.queueChoke(peer, true)
  else:
    var validBounds = false
    # A grant can precede metadata or storage initialization. A Fast
    # request still requires an explicit reply while no data is ready.
    if client.pieceMgr != nil and client.storageMgr != nil and
       pieceIdx >= 0 and pieceIdx < client.pieceMgr.totalPieces and
       reqLength > 0 and reqLength <= MaxBlockSize:
      let pieceLen = client.metainfo.info.pieceSpanSize(pieceIdx)
      let reqEnd = reqBegin + reqLength
      validBounds = reqBegin >= 0 and reqEnd >= reqBegin and reqEnd <= pieceLen
    if not validBounds or client.pieceMgr.pieces[pieceIdx].state != psVerified or
        (peer.superSeedHidden and peer.superSeedOffer != pieceIdx + 1):
      # Never read from disk for requests we cannot serve.
      inc peer.timeline.declined
      if peer.peerSupportsFastExt:
        discard peer.commands.trySend(rejectRequestMsg(evt.reqIndex, evt.reqBegin, evt.reqLength))
    elif client.disk != nil:
      client.queueDiskRead(peer, pieceIdx, reqBegin, reqLength, requestedAt)
    elif not peer.canQueueUpload(reqLength):
      client.rejectUpload(peer, pieceIdx, reqBegin, reqLength)
    else:
      return client.serveDirectBlock(peer, key, pieceIdx, reqBegin, reqLength, requestedAt)

proc handleControlEvent(client: TorrentClient, evt: sink PeerEvent): CpsVoidFuture {.cps.} =
  let key = evt.peerAddr
  when defined(cpsWebTorrent):
    if evt.kind in {pekConnected, pekDisconnected} and client.webHandshakes.len != 0:
      client.finishWebHandshake(client.peers[key], key)
  if evt.kind == pekConnected:
    let connected = client.peers[key]
    # A connection can close after its valid handshake but before the
    # inbox drains. Retain the successful outcome even on that path.
    if connected.pendingDhtDial and connected.handshakeComplete:
      connected.pendingDhtDial = false
      # The incoming winner can choose a different wire swarm on hybrids.
      if not connected.inbound or connected.requestedSwarm ==
          client.swarmHash(if connected.pendingDhtAlternate: srAlternate else: srPrimary):
        inc client.dhtDials.handshakes
  if evt.kind == pekConnected and client.peers[key].state != psActive:
    # A good handshake may be followed by payload and EOF before the
    # consumer wakes up. Retain the successful introduction but never
    # reopen a retired slot or send controls on a closed command queue.
    let peer = client.peers[key]
    if peer.state == psDisconnected and peer.handshakeComplete and not peer.wasConnected and
        not peer.closedByPolicy and not peer.slotRotated:
      client.accountEstablishedRoute(peer)
    return
  # The socket can close while older events wait behind a disk commit.
  # Keep final data, discovery hints and the disconnect notification. Never
  # send commands or install a rendezvous route through the closed socket.
  if client.peers[key].state == psDisconnected and
     evt.kind notin {pekBlock, pekHashes, pekHandshake, pekDisconnected, pekError}:
    if evt.kind != pekExtMessage: return
    if evt.extName == UtHolepunchName:
      client.matchFinalHolepunch(client.peers[key], evt)
      return
    if evt.extName != UtMetadataName and
        (evt.extName != UtPexName or not client.acceptsFinalExtension(client.peers[key], UtPexName)): return
  let firstAvailability = not client.peers[key].availabilityKnown
  # A malformed announcement cannot establish availability or confirm a
  # restored inventory. Only a complete report replaces reconnect hints.
  if evt.kind == pekHave and client.pieceMgr != nil and
      evt.haveIndex.int >= client.pieceMgr.totalPieces: return
  if evt.kind in {pekHaveAll, pekHaveNone, pekBitfield}:
    client.peers[key].availabilityInherited = false
  if evt.kind in {pekHave, pekHaveAll, pekHaveNone, pekBitfield}:
    client.peers[key].availabilityKnown = true
  if client.pieceMgr == nil and
     evt.kind in {pekHave, pekHaveAll, pekHaveNone, pekBitfield}:
    client.peers[key].cacheMagnetAvailability(evt)
    if client.layerExchange != nil: client.requestLayers(epochTime())
    return

  case evt.kind
  of pekConnected:
    if client.peers[key].wasConnected: return
    # Transition from half-open to active
    if client.halfOpenCount > 0:
      client.halfOpenCount -= 1
    client.connectedPeerCount += 1
    client.wakeDials()
    if key in client.peers:
      client.peers[key].wasConnected = true
      if client.peers[key].timeline.establishedAt == 0:
        client.peers[key].timeline.establishedAt = epochTime()
      # The mapping may have changed during the handshake.
      if client.natMgr != nil: client.refreshPeerPort(client.peers[key])
    # Restore state from uTP reconnection snapshot if available.
    if key in client.utpReconnectState and key in client.peers:
      let snap = client.utpReconnectState[key]
      let peer = client.peers[key]
      client.utpReconnectInProgress.excl(key)
      client.utpReconnectState.del(key)
      # Verify same peer identity — reject if a different peer answered.
      if peer.remotePeerId == snap.remotePeerId and peer.requestedSwarm == client.swarmHash(snap.swarm):
        btDebug "[UTP-RECON] Successfully upgraded ", key, " to uTP — restoring state"
        if snap.pendingHaveAll or snap.peerBitfield.len > 0:
          peer.availabilityInherited = true
          peer.pendingHaveAll = snap.pendingHaveAll
          peer.peerBitfield = snap.peerBitfield
          if client.pieceMgr != nil:
            peer.resolveMagnetAvailability(client.pieceMgr.totalPieces)
            client.updateAvailability(peer.peerBitfield, true)
        peer.bytesDownloaded = snap.bytesDownloaded
        peer.bytesUploaded = snap.bytesUploaded
        # A transport change must not count the peer's entire history as
        # new throughput in its first unchoke round.
        peer.prevBytesDownloaded = snap.bytesDownloaded
        peer.prevBytesUploaded = snap.bytesUploaded
        # Preserve the displayed session age, but use the new socket for
        # transport deadlines and the bounded BEP 55 association window.
        peer.reconnectedAt = peer.connectedAt
        peer.connectedAt = snap.connectedAt
        peer.priority = snap.priority
        peer.peerUploadOnly = snap.peerUploadOnly
        peer.isSuperSeeder = snap.isSuperSeeder
        peer.peerInterested = snap.peerInterested
        # addPeer already inherited the snapshot source. A tracker may
        # have confirmed this route while it was connecting.
      else:
        btDebug "[UTP-RECON] Peer or swarm changed after uTP reconnect for ", key, " — treating as new peer"
    if key in client.peers:
      let peer = client.peers[key]
      client.accountEstablishedRoute(peer)
      if client.pieceMgr != nil:
        # BEP 3: BITFIELD must be the first message after handshake.
        # BEP 6: HAVE_ALL/HAVE_NONE replace BITFIELD (never send both).
        peer.superSeedHidden = client.initialSeed
        if peer.superSeedHidden:
          if peer.peerSupportsFastExt: discard peer.commands.trySend(haveNoneMsg())
          else: discard peer.commands.trySend(bitfieldMsg(newBitfield(client.pieceMgr.totalPieces)))
          client.offerSeedPiece(peer)
        elif peer.peerSupportsFastExt and client.pieceMgr.isComplete:
          btDebug "[SEED-DBG] Sending HAVE_ALL to ", key, " (verified=", client.pieceMgr.verifiedCount, "/", client.pieceMgr.totalPieces, ")"
          discard peer.commands.trySend(haveAllMsg())
        elif peer.peerSupportsFastExt and client.pieceMgr.verifiedCount == 0:
          btDebug "[SEED-DBG] Sending HAVE_NONE to ", key
          discard peer.commands.trySend(haveNoneMsg())
        else:
          let bf = client.pieceMgr.generateBitfield()
          btDebug "[SEED-DBG] Sending BITFIELD to ", key, " (verified=", client.pieceMgr.verifiedCount, "/", client.pieceMgr.totalPieces, ", bf.len=", bf.len, ")"
          discard peer.commands.trySend(bitfieldMsg(bf))
        # BEP 6: allowed-fast set AFTER bitfield/have_all/have_none.
        if peer.peerSupportsFastExt and not peer.superSeedHidden:
          let afSet = generateAllowedFastSet(peer.infoHash, peer.ip,
                                             client.pieceMgr.totalPieces, 10)
          var afIdx: int = 0
          while afIdx < afSet.len:
            let afPiece: int = afSet[afIdx].int
            afIdx += 1
            # Only advertise pieces we can read from verified storage.
            if afPiece >= 0 and afPiece < client.pieceMgr.totalPieces and
               client.pieceMgr.pieces[afPiece].state == psVerified:
              peer.outboundAllowedFast.add(uint32(afPiece))
              discard peer.commands.trySend(allowedFastMsg(uint32(afPiece)))
        # Express interest if peer has pieces we need
        if peer.peerBitfield.len > 0:
          if client.peerHasNeededSelectedPiece(peer):
            peer.queueInterest(true)
        # When seeding, proactively unchoke new peers so they can start
        # requesting as soon as they process our BITFIELD/HAVE_ALL.
        # This eliminates the round-trip wait for INTERESTED → UNCHOKE
        # and avoids the window where unchokeLoop could miss them.
        if peer.peerInterested:
          client.refillUploads()
        elif client.state == csSeeding and client.unchokedPeerCount < client.uploadSlotLimit:
          discard client.queueChoke(peer, false)
      elif client.layerExchange != nil:
        client.requestLayers(epochTime())
      # Availability must precede ancillary messages on a new connection.
      if client.portExchangeActive(peer):
        discard peer.commands.trySend(portMsg(peer.localDhtPort))
      client.wakePex()

  of pekDisconnected:
    if key in client.peers:
      let peer = client.peers[key]
      let handoff = not peer.inbound and peer.handshakeAt == 0 and
        (peer.duringRendezvous or peer.source == srcHolepunch) and
        not peer.wasConnected and not peer.handshakeComplete and not peer.closedByPolicy and
        not peer.slotRotated and client.hp.expectedOn(key, peer.requestedSwarm)
      if handoff:
        client.hp.handoffDial(key, peer.requestedSwarm, peer.connGeneration, peer.pendingDhtDial)
      if handoff and peer.yieldedToIncoming:
        # The uTP tie-break can deliver the losing dial's disconnect
        # before the accept loop acquires the client lock. This is the
        # same attempt, not a closed owner that should invalidate CONNECT.
        client.rendezvousSlots.add((key, peer.ip, default(RelayRef), epochTime(), true))
      else:
        client.recordClosure(peer)
      btDebug "[SEED-DBG] pekDisconnected from ", key, " peerInterested=", peer.peerInterested, " amChoking=", peer.amChoking, " bytesUp=", peer.bytesUploaded, " bytesDn=", peer.bytesDownloaded
    if client.hp.isInFlight(key) and not client.peers[key].inbound:
      # The incoming half of a simultaneous open can still win.
      btDebug "[HP] Outgoing dial ended for ", key
    # A failed direct dial is exactly when a PEX relay becomes useful.
    # Retain the hint and any simultaneous-open window until the next SYN.
    let failedDial = not (client.peers[key].wasConnected or client.peers[key].handshakeComplete)
    client.hp.recordDisconnect(key, introducedBy = client.peers[key].introducedBy,
      preserveAttempt = failedDial and client.peers[key].handshakeAt == 0 and
      not client.peers[key].inbound and
      not client.peers[key].closedByPolicy and not client.peers[key].slotRotated)
    if not failedDial or not client.hp.hasRelay(key):
      client.pexPeerFlags.del(key)
    var freedBlocks = false
    if key in client.peers:
      let peer = client.peers[key]
      freedBlocks = client.releaseRequests(peer, key)
      if peer.peerBitfield.len > 0:
        client.updateAvailability(peer.peerBitfield, false)
      # A successful seed-to-seed session often closes at the remote end.
      # Remember it too, otherwise the next tracker list repeats that work.
      let lostSwarm = client.swarmFor(peer.infoHash)
      let lostDemand = peer.peerInterested and not peer.peerUploadOnly and peer.markedSeedAt == 0
      if client.state == csSeeding and peer.wasConnected and not peer.closedByPolicy and
          not peer.slotRotated and not peer.peerInterested and peer.transport != ptWebRtc and
          peer.source != srcManual and key notin client.utpReconnectInProgress and
          (peer.peerUploadOnly or client.peerIsSeed(peer)):
        client.rememberRetiredSeed(peer, epochTime())
      # Cool down an empty session at this endpoint. Only an actual failed
      # handshake warrants dropping a cached contact or penalizing the IP.
      if not peer.slotRotated and not peer.closedByPolicy and
         peer.bytesDownloaded == 0 and peer.bytesUploaded == 0 and
         not client.peerIpBlocked(peer.ip) and
         peer.source != srcHolepunch and peer.transport != ptWebRtc and
         not (peer.duringRendezvous and peer.dialingUtp) and
         key notin client.utpReconnectInProgress:
        let ended = epochTime()
        client.failedOn(lostSwarm)[key] = ended
        if failedDial:
          if client.peerHints.len > 0 and not peer.inbound:
            client.dropHint(historyAddress(peer.ip, peer.port))
          let priorFailures = client.failedIps.getOrDefault(peer.ip)
          client.failedIps[peer.ip] = (count: priorFailures.count + 1, lastFail: ended)
      let disconnPeerIp: string = peer.ip
      let disconnPeerPort: uint16 = peer.port
      let other = client.otherPeerRoutes.getOrDefault(key)
      let retryRoute = key in client.otherPeerRoutes and other.swarm != client.swarmFor(peer.infoHash)
      client.releasePeerSlot(key)
      if peer.wasConnected and not peer.slotRotated and not peer.closedByPolicy:
        client.wakeSeedDiscovery(lostSwarm, lostDemand)
      # Handle uTP reconnection failure: re-queue for TCP connection
      if key in client.utpReconnectInProgress:
        btDebug "[UTP-RECON] uTP reconnect failed for ", key, " — falling back to TCP"
        client.utpReconnectInProgress.excl(key)
        if key in client.utpReconnectState:
          let snap = client.utpReconnectState[key]
          client.utpReconnectState.del(key)
          discard client.queuePeerIfNeeded(disconnPeerIp, disconnPeerPort,
            snap.source, snap.pexFlags and (not uint8(pexUtp)), snap.swarm, tcpOnly = true)
      elif retryRoute and peer.transport != ptWebRtc and (failedDial or client.pieceMgr == nil):
        discard client.queuePeerIfNeeded(disconnPeerIp, disconnPeerPort,
          other.source, other.flags, other.swarm)
    if client.metadataWindow != nil:
      client.metadataWindow.updateMetadataSource(key)
      client.requestMetadata(epochTime())
    elif client.layerExchange != nil:
      client.requestLayers(epochTime())
    if freedBlocks: client.refillPeerQueues()

  of pekHandshake:
    # Self-connection detection: if remote peer ID matches ours, disconnect.
    # This catches all self-connections regardless of address family or NAT.
    if evt.hsPeerId == client.peerId:
      btDebug "[SELF] Detected self-connection to ", key, " — disconnecting"
      if key in client.peers:
        # Releasing the slot makes the queued disconnect stale. Never keep
        # our own endpoint as an in-flight attempt or a relay target.
        client.hp.removeTarget(key)
        client.utpReconnectInProgress.excl(key)
        client.utpReconnectState.del(key)
        client.forgetPexTarget(key)
        client.closePeerStream(key)
        client.releasePeerSlot(key)
        # Add to failed peers to prevent immediate reconnection
        client.failedPeers[key] = epochTime()
        if client.hasAlternate: client.alternateFailures[key] = client.failedPeers[key]

  of pekChoke:
    if key in client.peers:
      let peer = client.peers[key]
      if not peer.peerChoking: peer.noteTransition(ptDownloadChoked)
      peer.peerChoking = true
      # BEP 6 requires one explicit answer per outstanding request.
      if not peer.peerSupportsFastExt and client.releaseRequests(peer, key, keepAllowed = true):
        client.refillPeerQueues()
      else:
        client.requestBlocks(peer)

  of pekUnchoke:
    if key in client.peers:
      let peer = client.peers[key]
      if peer.peerChoking:
        peer.noteTransition(ptDownloadOpen)
        peer.unchokedAt = peer.requestClock(epochTime())
        # A new grant can unlock requests rejected while choked. A
        # duplicate UNCHOKE cannot bypass our reject or timeout backoff.
        peer.requestRetryAt = 0
        peer.silentTurns = 0
      peer.peerChoking = false
      client.requestBlocks(peer)
      if client.stallUntil.ticks != 0 and peer.silentTurns == 0 and client.readyDownloadSource(peer):
        client.abandonStallDrain()

  of pekInterested:
    let peer = client.peers[key]
    if peer.peerInterested and client.adaptiveSeed: return
    if not peer.peerInterested:
      peer.noteTransition(ptInterested)
      if client.state == csSeeding:
        client.newSeedDemand(client.swarmFor(peer.infoHash))
    peer.peerInterested = true
    if peer.amChoking:
      client.refillUploads()
      if peer.amChoking: client.considerReciprocity(peer)
    if peer.peerSupportsFastExt and client.state == csSeeding:
      client.suggestScarcePiece(peer, getMonoTime().ticks.float / 1e9)

  of pekNotInterested:
    let peer = client.peers[key]
    if peer.peerInterested:
      peer.noteTransition(ptNotInterested)
      peer.peerInterested = false
      client.wakeSeedDiscovery(client.swarmFor(peer.infoHash), lostDemand = true)
    peer.uploadHistory.offered = 0
    peer.uploadHistory.dryRounds = 0
    peer.uploadHistory.sampled = false
    peer.uploadHistory.retrying = false
    peer.uploadRetrySize = 0
    if key == client.optimisticPeerKey: client.optimisticPeerKey = ""
    if not peer.amChoking:
      discard client.queueChoke(peer, true)
      client.refillUploads()

  of pekHave:
    if key in client.peers and client.pieceMgr != nil:
      let peer = client.peers[key]
      let idx = evt.haveIndex.int
      # Update peer bitfield if not set yet (super seeder sends HAVE, not BITFIELD)
      if peer.peerBitfield.len == 0 and client.pieceMgr != nil:
        peer.peerBitfield = newBitfield(client.pieceMgr.totalPieces)
        peer.pieceInventory = (client.pieceMgr.totalPieces, 0)
        peer.isSuperSeeder = true
      # Only increment availability if peer didn't already have this piece
      let alreadyHad = idx < client.pieceMgr.totalPieces and
                        peer.peerBitfield.len > 0 and
                        hasPiece(peer.peerBitfield, idx)
      if not alreadyHad and idx < client.availability.len:
        client.availability[idx] += 1
        client.pieceMgr.invalidateCandidates()
      if idx < client.pieceMgr.totalPieces:
        setPiece(peer.peerBitfield, idx)
        if not alreadyHad and peer.pieceInventory.total == client.pieceMgr.totalPieces:
          inc peer.pieceInventory.have
        if client.config.superSeeding:
          let owner = client.seedClaims.getOrDefault(idx)
          if owner != nil: client.offerSeedPiece(owner)
      # Check if we need this piece
      if not peer.amInterested or peer.interestCandidate <= 0:
        if idx < client.pieceMgr.totalPieces and
           (not client.config.shareMode or client.sharePiece == idx + 1) and
           client.isSelectedPiece(idx) and
           client.pieceMgr.pieces[idx].state notin {psOptimistic, psVerified, psComplete}:
          peer.interestCandidate = idx + 1
          if not peer.amInterested: peer.queueInterest(true)
      # An unrelated HAVE does not open a streaming queue slot. Avoid a
      # swarm-wide refill for every announcement on a busy transfer.
      if not client.streamPending or (not alreadyHad and client.inPlayback(idx) and
          not peer.peerChoking and peer.amInterested and peer.pendingRequests < client.requestTarget(peer)):
        client.requestBlocks(peer)
      # Check if peer became a seeder (has all pieces)
      if client.state == csSeeding and client.peerIsSeed(peer):
        client.markPeerAsSeed(peer)

  of pekBitfield:
    if key in client.peers and client.pieceMgr != nil:
      let peer = client.peers[key]
      if peer.peerBitfield.len > 0:
        client.updateAvailability(peer.peerBitfield, false)
      peer.peerBitfield = evt.bitfield
      peer.peerBitfield.setLen((client.pieceMgr.totalPieces + 7) shr 3)
      let peerHave = peer.recountPeerPieces(client.pieceMgr.totalPieces)
      btDebug "[SEED-DBG] pekBitfield from ", key, " peerHas=", peerHave, "/", client.pieceMgr.totalPieces
      client.updateAvailability(peer.peerBitfield, true)
      if peer.superSeedHidden and firstAvailability: client.offerSeedPiece(peer, baseline = true)
      let freed = client.releaseRequests(peer, key, cancel = true, keepAvailable = true)
      let needed = client.peerHasNeededSelectedPiece(peer)
      if needed and not peer.amInterested:
        peer.queueInterest(true)
      elif not needed and peer.amInterested:
        peer.queueInterest(false)
      if freed: client.refillPeerQueues()
      else: client.requestBlocks(peer)
      # Check if peer is a seeder (has all pieces)
      if peerHave == client.pieceMgr.totalPieces:
        client.markPeerAsSeed(peer)
      else:
        client.clearSeedMark(peer)

  of pekBlock, pekRequest, pekCancel:
    raiseAssert "Payload events are dispatched before control events"

  of pekError:
    # Keep one reason per connection, even if terminal events waited on disk.
    # Never flood the event channel or overwrite an explicit user action.
    if client.peers[key].closeReason.len == 0:
      client.peers[key].closeReason = peerDiagnostic(evt.errMsg)

  of pekExtHandshake:
    if client.metadataWindow != nil:
      let size = evt.extRegistry.metadataSize
      if client.metadataProbe and size > 4 * 1024 * 1024:
        client.peers[key].retirePeer()
        return
      client.metadataWindow.updateMetadataSource(key,
        evt.extRegistry.remoteId(UtMetadataName), size)
      client.requestMetadata(epochTime())
    else:
      client.advertiseMetadata(client.peers[key])
    let peer = client.peers[key]
    # BEP 10's p is a TCP listen port. A capability update must not tear
    # down the socket that just won the race or restored a working route.
    peer.handledExtHandshake = true
    client.updatePeerCapabilities(key, peer, evt.extRegistry)
    if evt.extRegistry.remoteId(UtPexName) == 0:
      client.forgetPexTransport(key)
      # Re-negotiating the extension resets its view, never the send clock.
      if key in client.sentPex: client.sentPex[key].roster = nil
    client.wakePex()
    peer.peerShareMode = evt.extRegistry.shareMode
    let shareId = evt.extRegistry.remoteId(ExtShareMode)
    if shareId == 0: peer.sentShareModeId = 0
    elif client.config.shareMode and shareId != peer.sentShareModeId and
        peer.commands.trySend(extendedMsg(shareId, "\1")):
      peer.sentShareModeId = shareId
    if client.config.enableTrackerExchange:
      if evt.extRegistry.remoteId(ExtLtTrackers) == 0:
        # A later re-enable starts a fresh comparison. Keep the send
        # clock so repeated handshakes cannot bypass update pacing.
        peer.sentTrackers.setLen(0)
      else:
        client.sendTex(peer, epochTime())

  of pekExtMessage:
    case evt.extName
    of UtMetadataName:
      # BEP 9: Metadata exchange
      var decoded: tuple[msgType: MetadataMsgType, piece: int, totalSize: int, data: string]
      var decodeError: string = ""
      try:
        decoded = decodeMetadataMsg(evt.extPayload)
      except CatchableError as e:
        decodeError = e.msg
      if decodeError.len == 0:
        case decoded.msgType
        of mtRequest:
          # Peer requests metadata from us
          let peer = client.peers[key]
          let remoteId = peer.extensions.remoteId(UtMetadataName)
          if remoteId != 0:
            let pieceData = getMetadataPiece(client.rawInfoDict, decoded.piece)
            let reply = if pieceData.len == 0: encodeMetadataReject(decoded.piece)
                        else: encodeMetadataData(decoded.piece, client.rawInfoDict.len, pieceData)
            discard peer.commands.trySend(extendedMsg(remoteId, reply))
        of mtData, mtReject:
          if client.metadataWindow != nil:
            let now = epochTime()
            let allReceived = client.handleMetadataReply(key, decoded.piece,
              decoded.totalSize, decoded.data, now)
            if allReceived:
              var assembled: string = client.metadataExchange.assembleAndVerify()
              if assembled.len == 0:
                client.retryMetadata(now)
              else:
                await client.receiveMetainfo(move(assembled), now)
    of UtPexName:
      # BEP 11: Peer Exchange — queue for connectLoop
      if not client.isPrivate and client.config.enablePex:
        var pexDecodeError: string = ""
        var pexMsg: PexMessage
        try:
          pexMsg = decodePexMessage(evt.extPayload)
        except CatchableError as e:
          pexDecodeError = e.msg
        if pexDecodeError.len > 0:
          discard  # Malformed PEX message — ignore
        else:
          client.processPexPeers(pexMsg.added, pexMsg.addedFlags, key)
          client.processPexPeers(pexMsg.added6, pexMsg.added6Flags, key)
          for endpoint in pexMsg.dropped:
            let target = peerKey(endpoint.ip, endpoint.port)
            client.updatePexTransport(target, key, 0)
            client.hp.removeRelay(target, key)
          for endpoint in pexMsg.dropped6:
            let target = peerKey(endpoint.ip, endpoint.port)
            client.updatePexTransport(target, key, 0)
            client.hp.removeRelay(target, key)

    of UtHolepunchName:
      let relay = client.peers[key]
      if evt.hpLocalId != 0 and not relay.extensions.supportsExtension(UtHolepunchName):
        client.matchFinalHolepunch(relay, evt)
      elif evt.hpLocalId == 0 or evt.hpLocalId == client.localExtensions.localId(UtHolepunchName):
        await client.handleHolepunch(relay, evt.extPayload, evt.hpReceivedAt)

    of ExtUploadOnly:
      # Libtorrent also sends the BEP 21 flag as a one-byte update
      # using the extension ID advertised by this client.
      if evt.extPayload.len == 1:
        client.updateUploadOnly(client.peers[key], evt.extPayload[0] != '\0')

    of ExtShareMode:
      if evt.extPayload.len == 1:
        client.peers[key].peerShareMode = evt.extPayload[0] != '\0'

    of ExtLtTrackers:
      client.receiveTex(client.peers[key], evt.extPayload, epochTime())

    of ExtLtDontHave:
      # BEP 54: peer no longer has a piece.
      let p = client.peers[key]
      let pieceIdx = decodeLtDonthave(evt.extPayload)
      if client.pieceMgr == nil:
        p.cacheMagnetPiece(pieceIdx, false)
      else:
        if pieceIdx >= 0 and pieceIdx < client.pieceMgr.totalPieces and
           p.peerBitfield.len > 0 and hasPiece(p.peerBitfield, pieceIdx):
          clearPiece(p.peerBitfield, pieceIdx)
          client.clearSeedMark(p)
          if pieceIdx.uint32 in p.deferredHaves: p.flushHaves()
          if p.pieceInventory.total == client.pieceMgr.totalPieces:
            dec p.pieceInventory.have
          if pieceIdx < client.availability.len and client.availability[pieceIdx] > 0:
            client.availability[pieceIdx] -= 1
            client.pieceMgr.invalidateCandidates()
          if client.releaseRequests(p, key, cancel = true, piece = pieceIdx):
            client.refillPeerQueues()
          if p.amInterested and not client.peerHasNeededSelectedPiece(p):
            p.queueInterest(false)

    else:
      discard  # Unknown extension

  of pekHaveAll:
    btDebug "[SEED-DBG] pekHaveAll from ", key
    # BEP 6: Peer has all pieces - generate full bitfield
    if key in client.peers and client.pieceMgr != nil:
      let peer = client.peers[key]
      if peer.peerBitfield.len > 0:
        client.updateAvailability(peer.peerBitfield, false)
      peer.peerBitfield = newBitfield(client.pieceMgr.totalPieces)
      var i: int = 0
      while i < client.pieceMgr.totalPieces:
        setPiece(peer.peerBitfield, i)
        i += 1
      peer.pieceInventory = (client.pieceMgr.totalPieces, client.pieceMgr.totalPieces)
      client.updateAvailability(peer.peerBitfield, true)
      if client.peerHasNeededSelectedPiece(peer) and not peer.amInterested:
        peer.queueInterest(true)
      elif peer.interestCandidate < 0 and peer.amInterested:
        peer.queueInterest(false)
      client.requestBlocks(peer)
      # Peer has all pieces — mark for seeder eviction
      client.markPeerAsSeed(peer)
      # An initial FAST HAVE_ALL is a full bitfield. Release our crossed
      # offer now so another downloader can claim it before seed eviction.
      if peer.superSeedHidden and firstAvailability: client.offerSeedPiece(peer, baseline = true)

  of pekHaveNone:
    btDebug "[SEED-DBG] pekHaveNone from ", key
    if key in client.peers and client.pieceMgr != nil:
      let peer = client.peers[key]
      if peer.peerBitfield.len > 0:
        client.updateAvailability(peer.peerBitfield, false)
        peer.peerBitfield.setLen(0)
      peer.pieceInventory = (0, 0)
      client.clearSeedMark(peer)
      peer.interestCandidate = -1
      if client.releaseRequests(peer, key, cancel = true): client.refillPeerQueues()
      if peer.amInterested: peer.queueInterest(false)

  of pekSuggestPiece:
    if key in client.peers:
      let peer = client.peers[key]
      if peer.suggestedPieces.len < peer.requestLimit:
        peer.suggestedPieces.add(evt.haveIndex.int)
      client.requestBlocks(peer)

  of pekRejectRequest:
    # Peer rejected our request - mark block as not requested.
    # Only decrement pendingRequests if the block was actually in activeRequests
    # to prevent desync from unsolicited reject messages.
    if key in client.peers and client.pieceMgr != nil:
      let peer = client.peers[key]
      let pi = evt.reqIndex.int
      let offset = evt.reqBegin.int
      # A cancellation response can cross a new request for the same tuple.
      if peer.consumeCancelledDownload(evt.reqIndex, evt.reqBegin, evt.reqLength): return
      if client.pieceMgr.blockLength(pi, offset) == evt.reqLength.int and
         peer.removeActiveRequest(pi, offset):
        client.unregisterRacer(pi, offset, key)
        let chokeReject = peer.peerSupportsFastExt and peer.peerChoking and
                          evt.reqIndex notin peer.allowedFastSet
        client.deferRequest(peer, pi, offset, chokeReject = chokeReject)
        if chokeReject and peer.allowedFastSet.len > 0: client.requestBlocks(peer)

  of pekAllowedFast:
    # Piece can be requested even when choked
    if key in client.peers:
      let peer = client.peers[key]
      if peer.allowedFastSet.len < MaxAllowedFastPieces and evt.haveIndex notin peer.allowedFastSet:
        peer.allowedFastSet.add(evt.haveIndex)
        if peer.silentTurns > 0 and peer.peerChoking and client.pieceMgr != nil:
          let pi = evt.haveIndex.int
          if pi < client.pieceMgr.totalPieces and client.isSelectedPiece(pi) and
              hasPiece(peer.peerBitfield, pi) and client.pieceMgr.pieces[pi].state in {psPartial, psEmpty}:
            peer.silentTurns = 0
      if peer.peerChoking:
        client.requestBlocks(peer)

  of pekHashRequest:
    await client.serveHashes(client.peers[key], evt.hashRequest)
  of pekHashes, pekHashReject:
    let window = client.layerExchange
    if window != nil:
      let now = epochTime()
      let payload = if evt.kind == pekHashes: evt.hashes else: ""
      let status = window.acceptLayerReply(client.metainfo.info, key, evt.connGeneration,
                                            evt.hashRequest, payload)
      if status == lrIgnored: return
      if status == lrRejected:
        client.peers[key].hashRetryAt = now + RequestRetrySec
      if client.metainfo.info.layersComplete:
        await client.finishMetainfo()
      else:
        client.requestLayers(now)
  of pekPort:
    client.offerDhtPort(client.peers[key], evt.dhtPort)

  if client.config.superSeeding and evt.kind in {pekHaveAll, pekBitfield, pekDisconnected}:
    client.refreshSeedOffers()
  if client.config.shareMode and
      (evt.kind in {pekHaveNone, pekHaveAll, pekBitfield, pekDisconnected, pekExtHandshake} or
       (evt.kind == pekHave and (firstAvailability or client.sharePiece == 0 or
                                client.sharePiece == evt.haveIndex.int + 1)) or
       (evt.kind == pekExtMessage and evt.extName in [ExtShareMode, ExtUploadOnly, ExtLtDontHave])):
    client.refreshShare(epochTime())

proc handlePeerEvent(client: TorrentClient, evt: sink PeerEvent): CpsVoidFuture =
  # Validate the connection generation before dispatching *any* message.
  # A late block, cancel or request must not act on a replacement socket.
  let peer = client.peers.getOrDefault(evt.peerAddr)
  if peer == nil or peer.connGeneration != evt.connGeneration:
    return cachedCompletedVoidFuture()
  # With the disk pipeline, these message handlers only move data to a
  # queue. Avoid creating a control coroutine and its locals on every block.
  # A non-nil result means a direct disk operation still needs to finish.
  case evt.kind
  of pekBlock:
    result = client.receivePeerBlock(peer, evt)
  of pekRequest:
    if peer.state != psDisconnected:
      result = client.requestPeerBlock(peer, evt)
  of pekCancel:
    if peer.state != psDisconnected and
        (client.cancelQueuedRead(peer, evt.reqIndex, evt.reqBegin, evt.reqLength) or
         peer.cancelUpload(evt.reqIndex, evt.reqBegin, evt.reqLength)):
      inc peer.timeline.cancelled
  else:
    return client.handleControlEvent(move(evt))
  if result == nil: result = cachedCompletedVoidFuture()

const
  MaxTrackerRequests = 8
  MaxScrapeRequests = 4  # Scrapes never occupy the announce permits.
  TrackerTimeoutMs = 30000
  TrackerScrapeSeconds = 120

proc pendingTracker(url: string): TrackerRuntime =
  # Zero is a reported swarm count. A tracker that has not answered yet
  # has no counts and no scheduled follow-up.
  TrackerRuntime(url: url, status: "updating", seeders: -1, leechers: -1, completed: -1)

proc publishTracker(client: TorrentClient, swarm: SwarmRoute, state: TrackerRuntime) =
  # Caller holds trackerLock. Keep a distinct lifecycle per (URL, hash).
  # Existing UI readers expect one row per URL. Counts are maxima since
  # a peer can belong to both swarms and must not be counted twice.
  let url = state.url
  client.trackerSwarms[swarm][url] = state
  let other = swarm.otherSwarm
  var row = state
  row.trackerId = ""  # An opaque session ID belongs only to its own route.
  client.trackerSwarms[other].withValue(url, prev):
    if prev.status == "working" or (prev.status == "updating" and row.status == "error"):
      row.status = prev.status
      row.errorText = prev.errorText
    if prev.scrapeError.len == 0 and prev.lastScrape > 0: row.scrapeError = ""
    if prev.externalIp.len > 0 and
        (row.externalIp.len == 0 or prev.lastAnnounce > row.lastAnnounce):
      row.externalIp = prev.externalIp
    row.announced = row.announced or prev.announced
    row.seeders = max(row.seeders, prev.seeders)
    row.leechers = max(row.leechers, prev.leechers)
    row.completed = max(row.completed, prev.completed)
    row.lastAnnounce = max(row.lastAnnounce, prev.lastAnnounce)
    row.lastScrape = max(row.lastScrape, prev.lastScrape)
    # A hybrid's other hash can still be active after this one has used
    # its retry budget. Zero on a live route means a request is underway.
    if row.exhausted: row.nextAnnounce = prev.nextAnnounce
    elif not prev.exhausted: row.nextAnnounce = min(row.nextAnnounce, prev.nextAnnounce)
    row.exhausted = row.exhausted and prev.exhausted
    row.nextScrape = min(row.nextScrape, prev.nextScrape)
  client.trackerRuntime[url] = move(row)

proc beginTracker(client: TorrentClient, url: string, swarm: SwarmRoute,
                  scrape: bool, exchanged = false) =
  withSpinLock(client.trackerLock):
    var tr = client.trackerSwarms[swarm].getOrDefault(url, pendingTracker(url))
    tr.infoHash = client.swarmHash(swarm)
    tr.exchanged = exchanged
    if scrape:
      tr.nextScrape = 0
    else:
      tr.status = "updating"
      tr.nextAnnounce = 0
    client.publishTracker(swarm, tr)

proc noteAnnounce(client: TorrentClient, url: string, event: TrackerEvent,
                  response: TrackerResponse, now: float, delay: int, swarm = srPrimary,
                  active = true, exhausted = false) =
  # Always merge into the latest record. The scrape may have finished while
  # the announce was in flight and owns completed and both scrape times.
  var retire = false
  withSpinLock(client.trackerLock):
    var tr = client.trackerSwarms[swarm].getOrDefault(url, pendingTracker(url))
    tr.infoHash = client.swarmHash(swarm)
    tr.lastAnnounce = now
    tr.exhausted = exhausted
    tr.nextAnnounce = if active and not exhausted: now + delay.float else: 0.0
    tr.errorText = response.failureReason
    if response.failureReason.len == 0:
      if event == teStarted: tr.announced = true
      if response.trackerId.len > 0: tr.trackerId = response.trackerId
      if not client.config.disableTrackerIpHints and response.externalIp.len > 0:
        tr.externalIp = response.externalIp
      tr.status = "working"
      if response.complete >= 0:
        tr.seeders = response.complete
        tr.seedersAnnouncedAt = now
      if response.incomplete >= 0:
        tr.leechers = response.incomplete
        tr.leechersAnnouncedAt = now
    else:
      tr.status = "error"
    client.publishTracker(swarm, tr)
    retire = exhausted and (not client.hasAlternate or
      client.trackerSwarms[swarm.otherSwarm].getOrDefault(url).exhausted)
  if active and event != teStopped and client.canExchangeTrackers:
    let success = response.failureReason.len == 0
    client.noteTexAnnounce(url, success, now, retire)
    if retire:
      client.updateTexList()
      if client.trackers != nil: client.trackers.changed.set()
    if success and client.texVerified.len < TexLimit and validTrackerUrl(url, exchange = true) and
        not client.texVerified.containsOrIncl(url):
      client.updateTexList()

proc noteScrape(client: TorrentClient, url: string, data: ScrapeInfo,
                error: string, started, now: float, delay = TrackerScrapeSeconds,
                swarm = srPrimary) =
  withSpinLock(client.trackerLock):
    var tr = client.trackerSwarms[swarm].getOrDefault(url, pendingTracker(url))
    tr.scrapeError = error
    tr.nextScrape = now + delay.float
    if error.len == 0:
      if data.downloaded >= 0: tr.completed = data.downloaded
      tr.lastScrape = now
      # Only a measurement returned by the overlapping announce supersedes
      # this scrape. A refusal or an omitted field carries no new count.
      if data.complete >= 0 and tr.seedersAnnouncedAt <= started:
        tr.seeders = data.complete
      if data.incomplete >= 0 and tr.leechersAnnouncedAt <= started:
        tr.leechers = data.incomplete
    client.publishTracker(swarm, tr)

proc reportTrackerResult(client: TorrentClient, added: int, success: bool) =
  # Keep the GUI's aggregate counts while delivering a fast tracker's
  # peers immediately, independently of other, potentially slow, trackers.
  var seeders, leechers = -1
  var allFailed = true
  withSpinLock(client.trackerLock):
    for tr in client.trackerRuntime.values:
      if tr.status != "error": allFailed = false
      if tr.announced:
        seeders = max(seeders, tr.seeders)
        leechers = max(leechers, tr.leechers)
  if success:
    discard client.events.trySend(ClientEvent(kind: cekTrackerResponse,
      newPeers: added, seeders: seeders, leechers: leechers))
  elif allFailed:
    discard client.events.trySend(ClientEvent(kind: cekError, retrying: true,
      errMsg: "tracker error: all announces failed"))

proc waitTrackerDelay(seconds: int, wake: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # Sleep in bounded chunks so a very long interval cannot overflow a
  # millisecond timer. Each sleep uses the runtime's monotonic clock.
  var remaining = seconds
  while remaining > 0 and not wake.finished:
    let chunk = min(remaining, 86400)
    await sleepOrSignal(chunk * 1000, wake)
    remaining -= chunk

proc activeRoute(client: TorrentClient, route: TrackerRoute): bool {.inline.} =
  client.state in {csDownloading, csSeeding} and not route.interrupted.finished

proc seedRefillDelay(seconds, minimum: int): int =
  # No explicit minimum means no automatic early request. Only check
  # when there is time for a useful extra round before the regular one.
  let earliest = max(300, minimum)
  if minimum > 0 and seconds - earliest >= 60: earliest else: seconds

proc takeSeedRefill(client: TorrentClient, swarm: SwarmRoute, now: MonoTime, interval: int): bool =
  # Re-evaluate the *current* demand under mtx. All public trackers for
  # this hash share a single extra opportunity per normal interval.
  if client.state != csSeeding or client.isPrivate or client.config.metadataOnly or
      client.freePeerSlots <= client.rendezvousSlots.len or client.halfOpenCount != 0 or
      client.pendingPeers.len >= MaxPendingPeers or now < client.nextSeedRefill[swarm]:
    return false
  for i in 0 ..< client.pendingPeers.len:
    let candidate {.cursor.} = client.pendingPeers[i]
    if candidate.swarm == swarm and not candidate.seedOnlyHint: return false
  for p in client.activePeers:
    if p.wasConnected and not p.slotDraining and client.swarmFor(p.infoHash) == swarm and
        (p.peerInterested or p.hasPendingUpload): return false
  client.nextSeedRefill[swarm] = now + initDuration(seconds = min(interval, 86400))
  true

proc waitAnnounce(client: TorrentClient, route: TrackerRoute, seconds, minimum: int,
                  watchCompletion: bool, allowRefill = false): CpsVoidFuture {.cps.} =
  # Completion, explicit reannounce, tracker removal and quit all wake the
  # same per-route task. Never start a second request to force a refresh.
  let start = getMonoTime()
  var regular = if allowRefill: seedRefillDelay(seconds, minimum) else: seconds
  while client.activeRoute(route):
    if watchCompletion and client.trackerCompleted != nil and client.trackerCompleted.finished:
      break
    let ms = (getMonoTime() - start).inMilliseconds
    let limit = if route.forced: minimum else: regular
    if ms div 1000 >= limit:
      if route.forced or regular == seconds or ms div 1000 >= seconds: break
      regular = seconds
      await lock(client.mtx)
      let refill = client.activeRoute(route) and
        client.takeSeedRefill(route.swarm, getMonoTime(), seconds)
      unlock(client.mtx)
      if refill: break
      continue
    if route.forced and minimum < seconds:
      # The forced request still owes the tracker's minimum interval.
      # Publish that deadline instead of the superseded regular interval.
      withSpinLock(client.trackerLock):
        var tr = client.trackerSwarms[route.swarm][route.url]
        tr.nextAnnounce = tr.lastAnnounce + minimum.float
        client.publishTracker(route.swarm, tr)
    let wait = min(limit - int(ms div 1000), 86400) * 1000 - int(ms mod 1000)
    route.delay = newCpsVoidFuture()
    route.delay.ensureShared()
    await sleepOrSignal(wait, route.delay)
  route.delay = nil
  route.forced = false

proc acquireAnnounce(group: TrackerGroup, route: TrackerRoute): CpsFuture[bool] {.cps.} =
  # Keep a single waiter per transport class on the shared FIFO. A new
  # WebSocket after a tracker edit must not sit behind hundreds of HTTP/UDP
  # requests, and a reconnect burst cannot take every turn from HTTP/UDP.
  let turn = group.announceTurns[route.url.isWebSocketTracker]
  var admitted, acquired: bool
  try:
    if not turn.tryAcquire():
      route.queued = turn.acquire()
      await route.queued
    admitted = true
    if not route.interrupted.finished:
      if not group.announceSlots.tryAcquire():
        route.queued = group.announceSlots.acquire()
        await route.queued
      acquired = true
  except CancellationError:
    discard # Removed while waiting. The semaphore skips cancelled waiters.
  finally:
    route.queued = nil
    if admitted: turn.release()
  return acquired

proc privateDelay(group: TrackerGroup, url: string, now: MonoTime): int =
  # Store the original interval, not a nanosecond deadline. Even an
  # unusually large tracker interval cannot overflow the monotonic clock.
  group.privateMinimums.withValue(url, limit):
    let elapsed = max(0'i64, (now - limit.received).inSeconds)
    if elapsed < limit.seconds: result = limit.seconds - int(elapsed)

proc advancePrivateTracker(group: TrackerGroup, now: MonoTime): bool =
  # Keep a refusal's minimum after its route retires. Count an unavailable
  # backup as visited so each round remains bounded, including forced retries.
  var index = group.privateIndex
  while group.privateAttempts + 1 < group.urls.len:
    inc group.privateAttempts
    index = (index + 1) mod group.urls.len
    if group.privateDelay(group.urls[index], now) > 0: continue
    group.privateIndex = index
    group.switchPrivate = true
    group.changed.set()
    return true
  group.privateAttempts = 0

proc announceTracker(client: TorrentClient, route: TrackerRoute, ipv6: string,
                     admission: TrackerGroup): CpsVoidFuture {.cps.} =
  let permits = admission.announceSlots
  let url = route.url
  let swarm = route.swarm
  var started = false
  var completed = false
  var retry = ReannounceIntervalMs div 1000
  var minimum = 0
  var failures = 0
  while client.activeRoute(route):
    client.beginTracker(url, swarm, false, route.exchanged)
    let acquired = await admission.acquireAnnounce(route)
    if not acquired: break
    if not client.activeRoute(route):
      permits.release()
      break

    var params = AnnounceParams()
    await lock(client.mtx)
    try:
      # Capture the event and byte counts together. A magnet still fetching
      # metadata is a leecher even though its total size is unknown.
      params = client.trackerParams(swarm)
      params.publicEndpointsOnly = client.config.publicTrackersOnly or route.exchanged or
        client.metainfo.sourceTrackerOnly(url)
      params.ipv6 = ipv6
      if client.pieceMgr != nil:
        params.downloaded = client.payloadBytesReceived
        params.uploaded = client.pieceMgr.uploaded
        params.left = client.pieceMgr.bytesRemaining
      else:
        params.left = 1
      let finishedDownload = client.trackerCompleted != nil and client.trackerCompleted.finished
      if not started:
        params.event = teStarted
        # A tracker first contacted when already a seed needs no completed event.
        completed = finishedDownload or client.state == csSeeding
      elif not completed and finishedDownload:
        params.event = teCompleted
        completed = true
      else:
        params.event = teNone
    finally:
      unlock(client.mtx)
    if not client.activeRoute(route):
      permits.release()
      break

    withSpinLock(client.trackerLock):
      params.trackerId = client.trackerSwarms[swarm][url].trackerId
      client.trackerSwarms[swarm][url].completionSent = completed

    var response = TrackerResponse()
    var request: CpsFuture[TrackerResponse]
    try:
      request = announce(url, params)
      await waitAllOrSignal([request], TrackerTimeoutMs, route.interrupted)
      # A completion can already own this route when the UI immediately
      # stops. Give it the same bounded grace as closeTracker, so stopped
      # cannot overtake the request or use a superseded tracker ID.
      if not request.finished and route.interrupted.finished and
          (params.event == teCompleted or (params.event == teStarted and not client.stopSignal.finished)):
        await waitAllOrTimeout([request], 500)
      if not request.finished:
        request.cancel()
        response.failureReason = "announce timed out"
      else:
        response = request.read()
    except CatchableError as e:
      response.failureReason = e.msg
    finally:
      # CPS locals survive the reannounce sleep. Release the transport
      # result now and the independent response once its peers are queued.
      request = nil
      permits.release()

    let success = response.failureReason.len == 0
    if not client.activeRoute(route):
      if success: client.noteAnnounce(url, params.event, response, epochTime(), 0, swarm, active = false)
      break
    var delay = 0
    if success:
      started = true
      failures = 0
      retry = ReannounceIntervalMs div 1000
      minimum = max(0, response.minInterval)
      delay = response.announceDelaySeconds(120)
    else:
      inc failures
      minimum = max(minimum, response.minInterval)
      delay = max(minimum, max(retry, response.announceDelaySeconds(retry)))
      retry = min(600, retry * 2)
    let exhausted = route.exchanged and failures >= 2
    client.noteAnnounce(url, params.event, response, epochTime(), delay, swarm, exhausted = exhausted)
    if exhausted:
      # Never retry untrusted suggestions indefinitely.
      if client.texCandidates.len > 0 or (client.trackers != nil and client.trackers.urls.len > 0):
        client.reportTrackerResult(0, false)
      break
    if client.isPrivate and client.trackers != nil:
      let group = client.trackers
      if success:
        group.privateAttempts = 0
      elif group.urls.len > 1 and not group.switchPrivate:
        let received = getMonoTime()
        # A hybrid's two routes may report different minima. The private
        # tracker is selected as a unit, so preserve the longer restriction.
        if minimum > group.privateDelay(url, received):
          group.privateMinimums[url] = (received, minimum)
        var allFailed = false
        withSpinLock(client.trackerLock):
          allFailed = client.trackerRuntime.getOrDefault(url).status == "error"
        if allFailed and group.advancePrivateTracker(received): break
    # Start the clock at the response, even if a disk check holds the
    # client lock while we deliver the returned peers.
    let next = client.waitAnnounce(route, delay, minimum, started and not completed,
      allowRefill = success and completed and not route.exchanged and
        not client.isPrivate and client.state == csSeeding)
    var added = 0
    if success and response.peers.len > 0:
      await lock(client.mtx)
      try:
        if client.activeRoute(route):
          for tp in response.peers:
            if (route.exchanged or client.metainfo.sourceTrackerOnly(url)) and
                not publicTrackerAddress(tp.ip): continue
            if client.queuePeerIfNeeded(tp.ip, tp.port, srcTracker, swarm = swarm):
              inc added
      finally:
        unlock(client.mtx)
    if not client.activeRoute(route): break
    client.reportTrackerResult(added, success)
    reset(response)

    # A true download completion wakes the next announce once, even during
    # a long tracker interval. Failed startup retries still observe backoff.
    await next

proc scrapeTracker(client: TorrentClient, route: TrackerRoute, permits: AsyncSemaphore,
                   delay: int): CpsVoidFuture {.cps.} =
  # Scrapes have their own permits and per-swarm response clocks.
  let url = route.url
  let swarm = route.swarm
  while client.activeRoute(route):
    client.beginTracker(url, swarm, true)
    await permits.acquire()
    if not client.activeRoute(route) or not client.trackerAllowed(url):
      permits.release()
      break
    let started = epochTime()
    var data = ScrapeInfo()
    var error = ""
    try:
      let request = scrape(url, client.swarmHash(swarm), route = client.config.route,
                           publicEndpointsOnly = client.config.publicTrackersOnly)
      await waitAllOrSignal([request], TrackerTimeoutMs, route.interrupted)
      if not request.finished:
        request.cancel()
        error = "scrape timed out"
      else:
        data = request.read()
    except CatchableError as e:
      error = e.msg
    finally:
      permits.release()
    if not client.activeRoute(route): break
    client.noteScrape(url, data, error, started, epochTime(), delay, swarm)
    await waitTrackerDelay(delay, route.interrupted)

proc preferredMetadataDial(client: TorrentClient): int =
  # Both swarms can supply the info dictionary. Only the v2 route can
  # serve missing piece layers. Never consume a referral that addPeer
  # will refuse because the previous owner of its IP hasn't drained.
  if client.pendingPeers.len == 0 and client.otherPeerRoutes.len == 0: return -1
  let spare = client.hasPeerSlot
  if not spare and client.metadataProbe: return -1  # fixed lifetime budget
  let layers = client.layerExchange != nil
  let single = not layers and not client.hasAlternate
  if single and spare and client.peerKeysCached.len == 0 and
      client.rendezvousSlots.len == 0 and client.pendingPeers.len > 0: return 0
  let now = epochTime()
  if client.rendezvousSlots.len > 0: client.refreshRendezvous(now)
  var ready = false
  if not layers:
    let window = client.metadataWindow
    ready = window.pending.len > 0
    if not ready:
      for source in window.sources:
        if source.retryAt <= now:
          ready = true
          break
    if ready and not spare: return -1

  var required = if layers: client.swarmFor(client.metainfo.info.infoHashV2.truncated)
                 else: client.nextMetadataSwarm
  var first = true
  var changing = client.halfOpenCount > 0
  var hosts: Table[string, tuple[count: int, victim: PeerConn]]
  var replaceable, retry: PeerConn
  for key in client.peerKeysCached:
    let peer = client.peers.getOrDefault(key)
    if peer == nil: continue
    let host = addr hosts.mgetOrPut(peerIpFromKey(key), (0, PeerConn(nil)))
    inc host.count
    if peer.state != psActive or peer.commands.isClosed or peer.slotDraining:
      changing = true
      continue
    if layers:
      if peer.usingV2 and peer.hashRetryAt <= now: ready = true
    else:
      if first and not single:
        required = client.swarmFor(peer.infoHash).otherSwarm
        first = false
      # Preserve the grace period for the extension handshake.
      if now - peer.transportStartedAt < MetadataTimeoutSec: continue
    host.victim = peer
    if replaceable == nil or not peer.usingV2: replaceable = peer
    if key in client.otherPeerRoutes and client.otherPeerRoutes[key].swarm == required:
      retry = peer

  var preferred = -1
  var blocked = -1
  var fallback = -1
  var layerOffer = false
  for i in 0 ..< client.pendingPeers.len:
    let p {.cursor.} = client.pendingPeers[i]
    if spare and client.rendezvousSlots.len > 0 and
        not client.fitsRendezvous(p.key, p.ip, p.tcpOnly): continue
    let wanted = not ready and (single or p.swarm == required or
      (layers and p.key in client.otherPeerRoutes and client.otherPeerRoutes[p.key].swarm == required))
    if wanted and layers: layerOffer = true
    let held = hosts.getOrDefault(p.ip)
    if held.count >= MaxPerIp:
      if not ready and (wanted or not layers) and held.count == MaxPerIp and
          held.victim != nil and (blocked < 0 or p < client.pendingPeers[blocked]):
        blocked = i
    elif wanted:
      if preferred < 0 or p < client.pendingPeers[preferred]: preferred = i
    elif fallback < 0 or p < client.pendingPeers[fallback]:
      fallback = i

  if spare and preferred >= 0: return preferred
  # Prefer any usable BEP 9 source to eviction. For piece layers keep the
  # slot for v2 even while its host is finishing an earlier handshake.
  if ready or (not layers and spare and fallback >= 0) or
      (layers and not layerOffer and retry == nil):
    return if spare: fallback else: -1

  # Only retire a peer if doing so can unlock one of the referrals.
  # Wait for the disconnect handler to finish the handoff before another.
  if changing or client.rendezvousSlots.len > 0: return -1
  if blocked >= 0:
    hosts[client.pendingPeers[blocked].ip].victim.retirePeer()
  elif (preferred >= 0 or (not layers and fallback >= 0)) and replaceable != nil:
    replaceable.retirePeer()
  elif retry != nil:
    retry.retirePeer()
  -1

proc nextDial(client: TorrentClient, deferred = default(HashSet[string])): int =
  if client.layerExchange != nil or client.metadataWindow != nil:
    return client.preferredMetadataDial()
  if client.pendingPeers.len == 0 or not client.hasPeerSlot: return -1
  if client.rendezvousSlots.len > 0: client.refreshRendezvous(epochTime())
  # Keep the blocked candidate in its heap position. With no spare slots
  # there is nothing to scan unless a new hint matches an exact target.
  if client.freePeerSlots <= client.rendezvousSlots.len:
    var match = false
    for slot in client.rendezvousSlots:
      if not slot.accepting and slot.key in client.pendingPeerKeys: match = true
    if not match: return -1
  if client.state == csSeeding: return client.preferredSeedDial(deferred = deferred)
  let reserved = client.rendezvousSlots.len > 0
  if not reserved and deferred.len == 0: return 0
  let top {.cursor.} = client.pendingPeers[0]
  if top.ip notin deferred and
      (not reserved or client.fitsRendezvous(top.key, top.ip, top.tcpOnly)): return 0
  result = -1
  for i in 1 ..< client.pendingPeers.len:
    let candidate {.cursor.} = client.pendingPeers[i]
    if candidate.ip notin deferred and
        (not reserved or client.fitsRendezvous(candidate.key, candidate.ip, candidate.tcpOnly)) and
        (result < 0 or candidate < client.pendingPeers[result]):
      result = i

proc nextPeer(client: TorrentClient, index: int): PendingPeer =
  result = client.popPendingPeer(index)
  if client.metadataWindow != nil: client.nextMetadataSwarm = result.swarm.otherSwarm
  if client.layerExchange != nil and result.key in client.otherPeerRoutes:
    let hint = client.otherPeerRoutes[result.key]
    if client.swarmHash(hint.swarm) == client.metainfo.info.infoHashV2.truncated:
      client.otherPeerRoutes[result.key] = PeerRoute(
        swarm: result.swarm, source: result.source, flags: result.pexFlags)
      result.swarm = hint.swarm
      result.source = hint.source
      result.pexFlags = hint.flags

proc enforcePeerLimit(client: TorrentClient) =
  # A lowered session or per-transfer limit can otherwise leave other
  # swarms starved for the lifetime of these sockets. Only do selection
  # under pressure, on the ordinary dial tick with the client lock held.
  let limit = max(0, client.config.maxPeers)
  if not client.drainingForLimit and client.connectedPeerCount + client.halfOpenCount <= limit:
    return
  var pending: HashSet[string]
  if client.disk != nil:
    for read in client.disk.uploads:
      if not read.cancelled: pending.incl(read.peer.cachedAddr)
  if client.metadataWindow != nil:
    for req in client.metadataWindow.pending:
      pending.incl(req.source.key)
      if req.alternate != nil: pending.incl(req.alternate.key)
  if client.layerExchange != nil:
    for slot in client.layerExchange.slots:
      if slot.source.len != 0: pending.incl(slot.source)

  let favorPex = client.state == csSeeding and client.config.enablePex and not client.isPrivate
  let now = epochTime()
  type Candidate = tuple[peer: PeerConn, busy: bool, rank: int]
  var candidates: seq[Candidate]
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    # Retired sockets stay charged until pekDisconnected. Counting them
    # again here would evict more peers on every tick under backpressure.
    if p == nil or p.state == psDisconnected or p.commands.isClosed: continue
    let busy = p.pendingRequests > 0 or p.localReadPaused or
      key in pending or p.hasPendingUpload or client.hp.hasRelayWork(key, now)
    let rank = if p.slotDraining: -2
               elif not p.wasConnected: -1
               elif not p.peerInterested and (p.peerChoking or not p.amInterested):
                 (if p.source == srcManual: 4
                  elif favorPex and p.usefulPex(now): 3
                  elif favorPex and p.usablePex: 2
                  elif client.state == csSeeding and p.markedSeedAt == 0: 1
                  else: 0)
               else: 1 + p.deliveryStats(0).score + (if p.peerInterested and not p.amChoking: 100 else: 0)
    candidates.add((p, busy, rank))
  let excess = candidates.len - limit
  if excess > 0:
    candidates.sort(proc(a, b: Candidate): int =
      result = cmp(a.busy, b.busy)
      if result == 0: result = cmp(a.rank, b.rank))
  var resumed = false
  client.drainingForLimit = false
  for i, candidate in candidates:
    let peer = candidate.peer
    if i >= excess:
      if peer.slotDraining:
        # A different peer left first, or the limit was raised again.
        peer.slotDraining = false
        resumed = true
    elif candidate.busy:
      peer.slotDraining = true
      client.drainingForLimit = true
    else:
      peer.slotRotated = true
      if peer.closeReason.len == 0: peer.closeReason = "Connection limit reduced"
      peer.retirePeer()
  if resumed:
    client.refillUploads()
    client.refillPeerQueues()

proc rotateStalePeer(client: TorrentClient, now: float, startup = false)

proc connectLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Start restored peers immediately and wake on discovery or freed capacity.
  ## The timer covers policy changes and expired rendezvous reservations.
  let deferred = new(HashSet[string])
  while client.state in {csDownloading, csSeeding}:
    var wake: CpsVoidFuture
    var more = false
    var delay = 1000
    await lock(client.mtx)
    if client.state notin {csDownloading, csSeeding}:
      unlock(client.mtx)
      return
    try:
      client.dialWake = nil
      client.enforcePeerLimit()
      if client.state == csDownloading and client.pendingPeers.len > 0 and
          client.connectedPeerCount == client.config.maxPeers and client.emptyReplacements < 4:
        client.rotateStalePeer(epochTime(), startup = true)
      let sliceStart = getMonoTime()
      var attempts = 0
      if deferred[].len > 0: deferred[].clear()
      while client.state in {csDownloading, csSeeding} and
          client.connectedPeerCount + client.halfOpenCount <= client.config.maxPeers:
        let index = client.nextDial(deferred[])
        if index < 0: break
        let plan = client.seedDialPlan(client.pendingPeers[index], getMonoTime())
        if plan.waitMs > 0:
          delay = min(delay, plan.waitMs)
          break
        let pp = client.nextPeer(index)
        let started = await client.addPeer(pp.ip, pp.port, pp.source, pp.pexFlags,
          swarm = pp.swarm, tcpOnly = pp.tcpOnly,
          deferred = (if client.metadataWindow == nil and client.layerExchange == nil: deferred else: nil))
        if started and client.state == csSeeding:
          # A reservation may be consumed by addPeer. Only count probes
          # identified before it ran, and only if a dial actually started.
          client.recordSeedDial(pp, getMonoTime(), plan.budget, plan.probe)
        if not started and pp.key notin client.peers:
          if pp.ip in deferred[]:
            # We still hold mtx. Restore the same rank and route evidence.
            # The next selection skips these hosts until a new dial slice.
            client.pendingPeers.push(pp)
            client.pendingPeerKeys[pp.key] = pp.swarm
          else:
            client.forgetPeerRoutes(pp.key)
        inc attempts
        if attempts >= 8 or (getMonoTime() - sliceStart).inMicroseconds >= 2000:
          # A blocked heap alone is not work for another immediate slice.
          more = client.pendingPeers.len > 0 and client.hasPeerSlot and
            (deferred[].len == 0 or client.nextDial(deferred[]) >= 0)
          break
      if client.exhaustedProbe:
        # A failed dial or the last disconnected peer would otherwise
        # occupy an index worker until its full wall-clock deadline.
        client.stop()
      elif not more:
        # Publish while still holding mtx so an address arriving between
        # the empty-queue check and the wait cannot lose its notification.
        wake = newCpsVoidFuture()
        wake.ensureShared()
        client.dialWake = wake
        if client.pendingPeers.len > 0 and
            (client.rendezvousSlots.len > 0 or client.metadataWindow != nil):
          delay = min(delay, 250)
    finally:
      unlock(client.mtx)
    if client.stopSignal.finished: return
    if more:
      # addPeer may send the first SYN inline. Yield between slices.
      await client.sleepOrStop(1)
    else:
      await waitAllOrSignal([wake], delay, client.stopSignal)
      if client.stopSignal != nil and client.stopSignal.finished: return

const ShutdownTrackerGraceMs = 500

proc closeTracker(url: string, params: AnnounceParams, complete: bool,
                  shutdown: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # A user may stop immediately after receiving cekCompleted, before the
  # regular announce task has resumed. Preserve ordering in that case.
  var stopped = params
  if complete:
    var finalParams = params
    finalParams.event = teCompleted
    try:
      let response = await withTimeout(announce(url, finalParams), 500)
      if response.failureReason.len == 0 and response.trackerId.len > 0:
        stopped.trackerId = response.trackerId
    except CatchableError:
      discard
  # Trigger the request even when shutdown is already signalled. A quit
  # during a pause uses the original send time and never restarts the grace.
  var request: CpsFuture[TrackerResponse]
  try:
    let started = getMonoTime()
    request = announce(url, stopped)
    if not shutdown.finished:
      await waitAllOrSignal([request], if complete: 950 else: 1450, shutdown)
    if not request.finished and shutdown.finished:
      let remaining = ShutdownTrackerGraceMs - (getMonoTime() - started).inMilliseconds.int
      if remaining > 0: await waitAllOrTimeout([request], remaining)
    if request.finished: discard request.read()
  except CatchableError:
    discard
  finally:
    # Cancel the transport-aware announce view, never its CPS parent.
    if request != nil and not request.finished: request.cancel()

when defined(cpsWebTorrent):
  include "./private/webtorrent_session.nim.inc"
include "./private/tracker_session.nim.inc"

proc trackerScrapeLoop(client: TorrentClient, delay = TrackerScrapeSeconds): CpsVoidFuture =
  if not client.config.enableTrackerScrape: return completedVoidFuture()
  let group = client.trackerGroup(collectTrackerUrls(client.metainfo))
  group.scraping = true
  group.scrapeDelay = delay
  client.runTrackers(group)

proc stopTrackers(client: TorrentClient, params: AnnounceParams): CpsVoidFuture {.cps.} =
  var targets: seq[TrackerRuntime] = @[]
  let downloaded = client.trackerCompleted != nil and client.trackerCompleted.finished
  withSpinLock(client.trackerLock):
    for swarm in SwarmRoute:
      for tr in client.trackerSwarms[swarm].values:
        if tr.announced and not tr.url.isWebSocketTracker: targets.add(tr)
  var closing: seq[CpsVoidFuture] = @[]
  for target in targets:
    var finalParams = params
    finalParams.infoHash = target.infoHash
    finalParams.trackerId = target.trackerId
    finalParams.publicEndpointsOnly = client.config.publicTrackersOnly or target.exchanged or
      client.metainfo.sourceTrackerOnly(target.url)
    closing.add(closeTracker(target.url, finalParams, downloaded and not target.completionSent,
      client.shutdownSignal))
  # Every route owns its deadline. Cancelling the CPS wrapper could skip
  # its finally block and leave DNS or a tracker socket alive during quit.
  if closing.len > 0: await waitAll(closing)

proc eventLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Main event processing loop.
  defer:
    if client.disk != nil and client.disk.pendingPressure[false]:
      client.disk.dropTicket(false)
  while client.state in {csDownloading, csSeeding}:
    var channelClosed: bool = false
    var evt: PeerEvent
    try:
      # Take ownership of a queued block directly. Reading it back through a
      # completed future copies the payload. Still suspend on an empty inbox.
      var queued = client.peerEvents.tryRecv()
      if queued.isSome:
        evt = move(queued.get())
      else:
        evt = await client.peerEvents.recv()
    except ChannelClosed:
      channelClosed = true
    if channelClosed:
      break
    await lock(client.mtx)
    if client.disk != nil and evt.kind == pekBlock:
      while true:
        let ready = client.pieceAdmission(evt.blockIndex.int, evt.blockData.len, false, evt)
        if ready == nil: break
        unlock(client.mtx)
        await ready
        await lock(client.mtx)
    try:
      if client.state in {csDownloading, csSeeding}:
        await client.handlePeerEvent(move(evt))
    finally:
      client.disk.refundCredit(false)
      discard tryUnlock(client.mtx)

proc nextCandidate(client: TorrentClient): OptimisticCandidate =
  # Transfer ownership of the buffer exactly once. The hashing job needs
  # neither the live piece manager nor the storage handles.
  while client.optimisticVerifyQueue.len > 0 and client.state == csDownloading:
    let pi = client.optimisticVerifyQueue.popFirst()
    let pm = client.pieceMgr
    if pm.pieces[pi].state != psOptimistic: continue
    if not client.isSelectedPiece(pi):
      client.discardCandidate(pi)
      continue
    result = OptimisticCandidate(pieceIndex: pi, expected: pm.info.pieceCheck(pi),
      data: move(pm.pieces[pi].data))
    client.verifying = result
    break
  if client.optimisticVerifyQueue.len == 0 or result == nil: client.verifyReady.clear()

proc hashCandidate(job: OptimisticCandidate): CpsFuture[bool] =
  proc check(): bool {.gcsafe.} =
    job.expected.checkPiece(job.data)
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      return spawnBlocking(check)
    completedFuture(check())
  except CatchableError as err:
    failedFuture[bool](err)

proc storeCandidate(client: TorrentClient, job: OptimisticCandidate): CpsFuture[bool] =
  let storage = client.storageMgr
  let stopped = client.stopSignal
  proc store(): bool {.gcsafe.} =
    storage.storeVerified(stopped, job.pieceIndex, job.data)
  try:
    if currentRuntime().runtimeFlavor == rfMultiThread:
      return spawnBlocking(store)
    completedFuture(store())
  except CatchableError as err:
    failedFuture[bool](err)

proc commitCandidate(client: TorrentClient, job: OptimisticCandidate,
                     matched: bool, hashError: string): CpsVoidFuture {.cps.} =
  # Every storage mutation is serialized under mtx. A skip, stop or
  # recheck during the hash can invalidate this exact job before any write.
  if client.verifying != job: return
  client.verifying = nil
  if job.abandoned: return
  let pi = job.pieceIndex
  if client.state != csDownloading or not client.isSelectedPiece(pi):
    client.discardCandidate(pi)
    return
  var stored = false
  var failure = hashError
  if matched:
    try:
      stored = await client.storeCandidate(job)
    except CatchableError as err:
      failure = err.msg
  await client.finishPiece(pi, "", stored, failure)

proc optimisticVerifyLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  # One job at a time. Leave the client mutex available to the scheduler,
  # progress sampler and priority changes until exclusive storage is needed.
  if not client.config.enableOptimisticVerification: return
  client.verifyReady = newAsyncEvent()
  if client.optimisticVerifyQueue.len > 0: client.verifyReady.set()
  while client.state in {csDownloading, csSeeding}:
    await client.verifyReady.wait()
    await lock(client.mtx)
    var job = client.nextCandidate()
    unlock(client.mtx)
    if job != nil:
      var matched = false
      var failure = ""
      try:
        matched = await job.hashCandidate()
      except CatchableError as err:
        failure = err.msg
      await lock(client.mtx)
      try:
        await client.commitCandidate(job, matched, failure)
      finally:
        job = nil  # No buffer retained by the idle CPS continuation.
        unlock(client.mtx)
  await lock(client.mtx)
  client.dropCandidates(all = true)
  unlock(client.mtx)

const
  StaleTableCleanupSec = 300.0  ## Sweep stale table entries every 5 min
  FailedPeerTtlSec = 1800.0    ## Expire failedPeers entries after 30 min
  FailedIpTtlSec = 1800.0      ## Expire failedIps entries after 30 min
  UtpReconnectCooldownTtlSec = 300.0  ## Expire uTP reconnect cooldown after 5 min

proc cleanupStaleTables(client: TorrentClient) =
  ## Remove expired entries from failedPeers, failedIps, knownSeeders,
  ## utpReconnectCooldown, and pexPeerFlags.
  ## Called periodically under the mutex to bound memory growth.
  let now = epochTime()

  # Sweep failedPeers: delete entries older than FailedPeerTtlSec
  for swarm in SwarmRoute:
    var expiredPeers: seq[string]
    for k, t in client.failedOn(swarm):
      if now - t > FailedPeerTtlSec:
        expiredPeers.add(k)
    for k in expiredPeers:
      client.failedOn(swarm).del(k)

  # Sweep failedIps: delete entries older than FailedIpTtlSec
  var expiredIps: seq[string]
  for k, v in client.failedIps:
    if now - v.lastFail > FailedIpTtlSec:
      expiredIps.add(k)
  for k in expiredIps:
    client.failedIps.del(k)

  client.expireSeedHistory(now)

  # Sweep utpReconnectCooldown: delete entries older than UtpReconnectCooldownTtlSec.
  # These accumulate with every uTP reconnect attempt and have no other expiration.
  var expiredUtp: seq[string]
  for k, t in client.utpReconnectCooldown:
    if now - t > UtpReconnectCooldownTtlSec:
      expiredUtp.add(k)
  for k in expiredUtp:
    client.utpReconnectCooldown.del(k)

  # Sweep orphaned utpReconnectState: entries for peers not in utpReconnectInProgress
  # are leftovers from abandoned reconnection attempts (e.g., torrent paused mid-reconnect).
  var orphanedSnaps: seq[string]
  for k in client.utpReconnectState.keys:
    if k notin client.utpReconnectInProgress:
      orphanedSnaps.add(k)
  for k in orphanedSnaps:
    client.utpReconnectState.del(k)

  # Discard only excess hints, preferring those without an active route.
  # Rendezvous and cooldown state have their own bounds and can outlive
  # these transport hints, including while a reply is in flight.
  if client.pexPeerFlags.len > MaxPexPeerFlags:
    let excess = client.pexPeerFlags.len - MaxPexPeerFlags
    var stalePex, routed: seq[string]
    for k in client.pexPeerFlags.keys:
      if k in client.peers: continue
      if client.hp.hasRelay(k) or k in client.pendingPeerKeys:
        if routed.len < excess: routed.add(k)
      else:
        stalePex.add(k)
        if stalePex.len == excess: break
    for k in stalePex: client.forgetPexTarget(k)
    for k in routed:
      if client.pexPeerFlags.len <= MaxPexPeerFlags: break
      client.forgetPexTarget(k)

const
  RotationScanSec = 5.0
  RotationCooldownSec = 30.0
  RotationBatch = 4

proc rotationOptions(client: TorrentClient, now: float,
                     onIp: Table[string, int]): tuple[any: bool, sameIp: HashSet[string]] =
  # Look past temporary backoffs without popping or reordering those hints.
  # The heap is capped at MaxPendingPeers. We only need proof of a usable
  # endpoint here; the regular dial loop still picks in priority order.
  let route {.cursor.} = client.config.route
  var i = 0
  var discarded = 0
  while i < client.pendingPeers.len and discarded < 16:
    let before = client.pendingPeers.len
    let next {.cursor.} = client.pendingPeers[i]
    let count = onIp.getOrDefault(next.ip)
    let failures = client.failedIps.getOrDefault(next.ip)
    if count > MaxPerIp or next.ip in result.sameIp or
        (client.state == csSeeding and next.source != srcManual and
         (next.seedOnlyHint or client.deferKnownSeed(next.key, now, next.downloaderHint))) or
        (client.rendezvousSlots.len > 0 and not client.fitsRendezvous(next.key, next.ip, next.tcpOnly)) or
        (next.key in client.failedOn(next.swarm) and
         now - client.failedOn(next.swarm)[next.key] < PeerBackoffSec) or
        (failures.count >= IpFailThreshold and now - failures.lastFail < IpFailBackoffSec):
      inc i
      continue
    let unreachable =
      not client.supportsPeerFamily(next.ip) or
      (route.constrained and next.source == srcLsd) or
      (route.isProxied and next.source in {srcDht, srcHolepunch})
    if not unreachable and next.key notin client.peers and
        client.peerSourceAllowed(next.source) and
        not client.peerIpBlocked(next.ip) and
        not client.queuedSelfDial(client.ownTransports(next.ip, next.port), next.key,
          next.source, next.pexFlags, next.tcpOnly) and
        (next.source != srcUnknown or client.config.peerCacheDir.len == 0 or
         client.historyDialAllowed(next.ip, next.port)):
      if count < MaxPerIp:
        result.any = true
        return
      # At the per-IP limit only retiring a peer at this IP frees a slot.
      result.sameIp.incl(next.ip)
      inc i
      continue
    # Expiry of a cached hint can already have removed this entry.
    if client.pendingPeers.len == before:
      let stale = client.popPendingPeer(i)
      if stale.key notin client.peers: client.forgetPeerRoutes(stale.key)
    inc discarded

proc servingPeer(client: TorrentClient, peer: PeerConn, now: float): bool =
  peer.hasPendingUpload or client.hp.hasRelayWork(peer.cachedAddr, now) or
    client.disk.hasUploadRead(peer)

proc protectedFromRotation(client: TorrentClient, peer: PeerConn, now: float): bool =
  if client.servingPeer(peer, now): return true
  # Protect a unique source until a local copy has been verified and written.
  for pi in 0 ..< min(client.availability.len, peer.peerBitfield.len * 8):
    if client.availability[pi] <= 1 and hasPiece(peer.peerBitfield, pi) and
       client.isSelectedPiece(pi) and client.pieceMgr.pieces[pi].state != psVerified:
      return true

proc rotateStalePeer(client: TorrentClient, now: float, startup: bool) =
  if client.state != csDownloading or client.pieceMgr == nil or
     client.config.maxPeers <= 0 or client.connectedPeerCount != client.config.maxPeers or
     client.halfOpenCount != 0 or client.pendingPeers.len == 0 or
     client.metadataWindow != nil or client.layerExchange != nil or
     client.storagePressure >= 0.5 or not client.needsBlocks: return
  if startup:
    # A first tracker can fill a small pool with empty bitfields. A
    # second tracker can supply several real sources. Give one a chance
    # per second for up to four slots, even after the first one delivers.
    if client.emptyScanUntil == 0: client.emptyScanUntil = now + 30
    if client.emptyReplacements >= 4 or now > client.emptyScanUntil or
        now - client.lastEmptyScan < 1 or client.config.shareMode: return
    client.lastEmptyScan = now
  else:
    if now - client.lastPeerRotation < RotationCooldownSec or
        now - client.lastRotationScan < RotationScanSec: return
    client.lastRotationScan = now

  type StalePeer = tuple[score: int, peer: PeerConn]
  var candidates: seq[StalePeer]
  var onIp: Table[string, int]
  var active = 0
  for peer in client.activePeers:
    inc active
    inc onIp.mgetOrPut(peer.ip, 0)
    # A prior close still owns its slot until pekDisconnected.
    if peer.commands.isClosed or peer.slotRotated: return
    if not peer.wasConnected or
       peer.pendingRequests > 0 or peer.localReadPaused or
       peer.peerInterested or not peer.amChoking or peer.uploadRetrySize > 0 or peer.slotDraining or
       peer.isSuperSeeder or peer.source in {srcHolepunch, srcManual} or
       peer.duringRendezvous or peer.cachedAddr in client.utpReconnectInProgress: continue
    let age = now - peer.transportStartedAt
    if startup:
      if age >= 3 and not peer.amInterested and peer.availabilityKnown and
          peer.bytesUploaded == 0 and peer.bytesDownloaded == 0 and not peer.usefulPex(now) and
          peer.peerPieceCount(client.pieceMgr.totalPieces) == 0:
        candidates.add((ord(peer.usablePex), peer))
      continue
    if age < 60 or now - peer.lastPieceTime < 30: continue
    let stats = peer.deliveryStats(0)
    let failing = stats.reliability <= 0.6 and (stats.rejected >= 3 or stats.timedOut >= 2)
    let idle = now - max(peer.transportStartedAt, peer.lastPieceTime) >= 120 and
      (peer.interestCandidate < 0 or peer.peerChoking)
    if failing or idle: candidates.add((stats.score, peer))
  if candidates.len == 0 or active < client.connectedPeerCount: return
  let options = client.rotationOptions(now, onIp)
  if not options.any:
    candidates.keepItIf(it.peer.ip in options.sameIp)
  if candidates.len == 0: return
  candidates.sort(proc(a, b: StalePeer): int = cmp(a.score, b.score))
  # Bound full piece scans and keep moving through a protected prefix.
  # Restart at the weakest after a successful rotation or a complete pass.
  if client.rotationCursor >= candidates.len: client.rotationCursor = 0
  let stop = min(candidates.len, client.rotationCursor + RotationBatch)
  for i in client.rotationCursor ..< stop:
    let peer = candidates[i].peer
    if startup:
      # Its inventory is known empty. No need to traverse the piece map.
      if client.servingPeer(peer, now): continue
      inc client.emptyReplacements
    elif client.protectedFromRotation(peer, now): continue
    client.rotationCursor = 0
    client.lastPeerRotation = now
    peer.slotRotated = true
    if peer.closeReason.len == 0:
      peer.closeReason = if startup: "Made room for a source" else: "Replaced stale peer"
    client.failedOn(client.swarmFor(peer.infoHash))[peer.cachedAddr] = now
    peer.retirePeer()
    return
  client.rotationCursor = if stop < candidates.len: stop else: 0

proc refreshRequests(client: TorrentClient, now: float) =
  # Called with mtx held. The live queues and race tracker cover all peer
  # requests. HTTP reservations have their own timeout and cleanup path.
  if client.state notin {csDownloading, csSeeding}: return
  if client.stallUntil.ticks != 0:
    let expired = getMonoTime() >= client.stallUntil
    if expired or client.stallDecision(client.stallReceived) == keepDownloading:
      client.abandonStallDrain(expired)
  if client.config.superSeeding: client.refreshSeedOffers()
  if client.config.shareMode: client.refreshShare(now)
  if client.config.enableTrackerExchange: client.refreshExchange(now)
  for peer in client.activePeers:
    if peer.amInterested and peer.interestCandidate < 0:
      peer.retireInterest()
  if client.state != csDownloading: return
  if client.layerExchange != nil:
    client.requestLayers(now)
    return
  let window = client.metadataWindow
  if window != nil:
    for i in countdown(window.pending.high, 0):
      let req = window.pending[i]
      if now - req.sentAt >= MetadataTimeoutSec:
        req.source.retryAt = now + RequestRetrySec
        if req.alternate != nil and now - req.alternateAt >= MetadataTimeoutSec:
          req.alternate.retryAt = now + RequestRetrySec
          window.releaseMetadata(i)
        else:
          window.releaseMetadata(i, failed = req.source)
    client.requestMetadata(now)
    return
  let pm = client.pieceMgr
  if pm == nil: return
  var refill = false
  # Bound best-source searches even if many active peers skipped work at
  # once. Each affected connection also observes the ordinary retry cooldown.
  var recoveries = 16
  let keys = client.snapshotPeerKeys()
  for key in keys:
    let p = client.peers.getOrDefault(key)
    if p == nil: continue
    p.pendingRequests = p.activeRequests.len
    if p.requestRetryAt > 0 and now >= p.requestRetryAt:
      p.requestRetryAt = 0
      refill = true
    # A full disk queue can park eventLoop after a complete block arrived.
    # Let that event validate or reject its request before timing it out.
    if p.pendingRequests == 0 or p.inboxBlocks > 0: continue
    if p.state != psActive:
      discard client.releaseRequests(p, key)
      refill = true
    elif p.requestClock(now) - p.requestProgressAt >= StaleRequestTimeoutSec:
      client.recordPeer(key, "Block requests timed out", p.connGeneration)
      if not p.localReadPaused and p.silentTurns < SilentTurnLimit: inc p.silentTurns
      p.recordRequestFailure(timeout = true)
      p.reduceRequestDepth(client.networkTarget(p))
      discard client.releaseRequests(p, key, cancel = true)
      p.requestRetryAt = now + RequestRetrySec
      refill = true
    elif recoveries > 0 and p.requestRetryAt == 0:
      let index = p.skippedRequest(now, StaleRequestTimeoutSec)
      if index >= 0:
        let req = p.activeRequests[index]
        client.withdrawRequest(p, key, index, cancel = true)
        client.deferRequest(p, req.pieceIdx, req.offset, timedOutAt = now)
        dec recoveries
        refill = true
  client.rotateStalePeer(now)
  if client.streamPending:
    client.scheduleStream(now, refresh = true)
    return
  if refill or client.streamHistory.dispatching: client.refillPeerQueues()
  else: client.resumePartialWaiters()
  if client.config.shareMode or not client.config.enableRacing or pm.raceTracker.maxRacers <= 1 or
     pm.raceTracker.raced.len == 0: return

  let canPreempt = client.playback.window.active and client.storagePressure < 0.5
  var recipients: seq[PeerConn]
  var spare = 0
  for key in keys:
    let p = client.peers.getOrDefault(key)
    if p != nil and p.state == psActive and p.interestCandidate >= 0 and p.requestRetryAt == 0 and
       not p.localReadPaused and not p.commands.isClosed and p.peerBitfield.len > 0 and
       (not p.peerChoking or p.allowedFastSet.len > 0):
      let target = client.requestTarget(p)
      if p.pendingRequests < target or
          (canPreempt and target >= 2 and p.pendingRequests == target):
        if p.pendingRequests < target: inc spare
        recipients.add(p)
  if recipients.len == 0: return

  # Race old requests from quiet peers. A peer can also keep making progress
  # while skipping one particular block, so include overdue individual blocks.
  var slow: seq[BlockKey]
  var urgent: BlockKey = (-1, 0)
  # A busy but very slow peer can own the last blocks of every active
  # piece for many refreshes. Help one nearly complete piece without
  # opening another buffer or taking a slot from an urgent playback race.
  let assistSlots =
    if (client.partialWaiters or client.extraWaiters) and pm.atPartialLimit and
        client.storagePressure < 0.5: max(0, 4 - pm.raceTracker.extraOwners)
    else: 0
  var assist: seq[BlockKey]
  var fastestByPiece: Table[int, float]
  var fewestBytes = high(int)
  for req, info in pm.raceTracker.raced:
    if info.requesters.len == 0 or info.requesters.len >= pm.raceTracker.maxRacers or
       not client.isSelectedPiece(req.pieceIdx) or
       pm.pieces[req.pieceIdx].blockAt(blockIndex(req.offset)).state != bsRequested:
      continue
    let lead = client.peers.getOrDefault(info.requesters[0])
    if lead == nil or lead.localReadPaused: continue
    let age = lead.requestClock(now) - info.firstRequestTime
    # A lagging source may still deliver other blocks on schedule. Compare
    # its estimated finish against this block's own playback deadline.
    # Early rescue spends one backup per tick, never a third copy.
    if info.requesters.len == 1 and client.inPlayback(req.pieceIdx):
      let eta = lead.deliveryEstimate
      if age >= clamp(eta * 0.5, 0.125, 0.8) and
         now + eta + 0.1 >= client.pieceDeadline(req.pieceIdx):
        # A rare first piece can have no alternative source. Do not let
        # it consume the only early rescue for the rest of the window.
        if urgent.pieceIdx < 0 or req < urgent:
          for backup in recipients:
            if backup != lead and hasPiece(backup.peerBitfield, req.pieceIdx) and
                (not backup.peerChoking or req.pieceIdx.uint32 in backup.allowedFastSet):
              urgent = req
              break
        if age < client.config.raceSlowPeerSec or req == urgent: continue
    if spare > 0 and age >= client.config.raceSlowPeerSec:
      var quiet = true
      for owner in info.requesters:
        let source = client.peers.getOrDefault(owner)
        if source != nil and source.requestClock(now) - source.requestProgressAt < client.config.raceSlowPeerSec:
          quiet = false
          break
      if quiet or age >= StaleRequestTimeoutSec:
        slow.add(req)
        continue
      if assistSlots > 0 and info.requesters.len == 1 and
          pm.pieces[req.pieceIdx].unrequestedBlockCount == 0:
        let piece = addr pm.pieces[req.pieceIdx]
        let missing = piece.totalLength - piece.receivedBytes
        if piece.receivedBytes > 0 and (missing < fewestBytes or
            (assist.len in 1 ..< assistSlots and assist[0].pieceIdx == req.pieceIdx)):
          # A rare piece with no alternate source must not hide another
          # active piece. Check each piece's potential helpers just once
          # even when hundreds of blocks are outstanding.
          if req.pieceIdx notin fastestByPiece:
            var fastest = high(float)
            for other in recipients:
              if hasPiece(other.peerBitfield, req.pieceIdx) and
                  (not other.peerChoking or req.pieceIdx.uint32 in other.allowedFastSet) and
                  other.pendingRequests < client.requestTarget(other):
                fastest = min(fastest, other.deliveryEstimate)
            fastestByPiece[req.pieceIdx] = fastest
          if fastestByPiece[req.pieceIdx] >= lead.deliveryEstimate * 0.5: continue
          if missing < fewestBytes:
            fewestBytes = missing
            assist.setLen(0)
          assist.add(req)
  if urgent.pieceIdx < 0 and slow.len == 0 and assist.len == 0: return
  recipients.sort(sourceOrder)
  if urgent.pieceIdx >= 0: slow.insert(urgent, 0)
  let ordinary = slow.len
  slow.add(assist)
  # Add at most one duplicate per block per tick; never mutate raced while
  # traversing it. Queueing starts a fresh timeout for each idle recipient.
  var budget = 16
  for i, req in slow:
    if budget == 0 or (req != urgent and spare == 0): break
    var maxDelay = 0.0
    if i >= ordinary:
      if pm.raceTracker.extraOwners >= 4: break
      let owners = pm.getRacingPeers(req.pieceIdx, req.offset)
      if owners.len != 1: continue
      let lead = client.peers.getOrDefault(owners[0])
      if lead == nil: continue
      maxDelay = lead.deliveryEstimate * 0.5
    for p in recipients:
      let key = p.cachedAddr
      if (i >= ordinary and p.deliveryEstimate >= maxDelay) or
         not hasPiece(p.peerBitfield, req.pieceIdx) or
         (p.peerChoking and req.pieceIdx.uint32 notin p.allowedFastSet) or
         not pm.isBlockEligibleForRacing(req.pieceIdx, req.offset, key):
        continue
      let target = client.requestTarget(p)
      let full = p.pendingRequests >= target
      if full:
        # A seek can land behind a full background pipeline. Release at
        # most one request, keeping a background share even at reqq=2.
        if req != urgent or not canPreempt or p.pendingRequests != target or
           target < 2 or p.inboxBlocks != 0: continue
        var background = 0
        for r in p.activeRequests:
          if not client.inPlayback(r.pieceIdx): inc background
        if background <= (target + 3) div 4 or client.releaseBackground(p, 1) == 0:
          continue
      if client.queueBlock(p, key, req.pieceIdx, req.offset,
                           pm.blockLength(req.pieceIdx, req.offset)):
        if not full and p.pendingRequests >= target: dec spare
        dec budget
        break

proc refreshSecureDhtIdentity(client: TorrentClient)

proc waitForRefresh(client: TorrentClient): CpsVoidFuture =
  var signal: CpsVoidFuture
  withSpinLock(client.requestWakeLock):
    if client.state in {csDownloading, csSeeding}:
      if client.requestWake == nil:
        client.requestWake = newCpsVoidFuture()
        client.requestWake.ensureShared()
      signal = client.requestWake
  if signal == nil: return completedVoidFuture()
  let playing = client.playback.window.active and client.state == csDownloading and
    not client.config.shareMode
  var intervalMs = if playing: 250 else: 5000
  let window = client.metadataWindow
  if window != nil and window.wakeAt > 0:
    intervalMs = min(intervalMs, max(1, int(ceil((window.wakeAt - epochTime()) * 1000))))
  sleepOrSignal(intervalMs, signal)

proc requestRefreshLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  var lastCleanupTime = epochTime()
  var lastPort = client.publicListenPort()
  var lastIp = if client.natMgr != nil: client.natMgr.externalIp else: ""
  var wait = client.waitForRefresh()
  while client.state in {csDownloading, csSeeding}:
    await wait
    await lock(client.mtx)
    try:
      let now = epochTime()
      if client.natMgr != nil and client.state in {csDownloading, csSeeding}:
        if client.natMgr.externalIp != lastIp:
          lastIp = client.natMgr.externalIp
          client.refreshSecureDhtIdentity()
        let current = client.publicListenPort()
        if current != lastPort:
          var sent = true
          for peer in client.activePeers:
            if not client.refreshPeerPort(peer): sent = false
          if sent: lastPort = current
      if now - lastCleanupTime > StaleTableCleanupSec:
        lastCleanupTime = now
        client.cleanupStaleTables()
      client.refreshRequests(now)
      wait = client.waitForRefresh()
    finally:
      unlock(client.mtx)

type
  TransferRate = object
    previous: int64
    smoothed, lastEmitted: float

  ProgressSnapshot = object
    at: MonoTime
    wireDown, wireUp, payloadDown, payloadUp: int64
    peers, completed, total: int

proc progressWeight(elapsed: float): float {.inline.} =
  # A delayed interim update can run just before the scheduled heartbeat.
  # A minimum weight would exaggerate a few milliseconds of payload.
  min(1.0 - exp(-elapsed / 2.0), 0.8)

proc sample(rate: var TransferRate, total: int64, elapsed, weight: float) =
  let instant = float(total - rate.previous) / elapsed
  rate.previous = total
  rate.smoothed += weight * (instant - rate.smoothed)
  if instant == 0.0 and rate.smoothed < 100.0:
    rate.smoothed = 0.0

proc changed(rate: TransferRate): bool =
  abs(rate.smoothed - rate.lastEmitted) >= 1.0

const
  ProgressTick = initDuration(milliseconds = 500)
  ProgressInterval = initDuration(seconds = 1)
  MinProgressInterval = initDuration(milliseconds = 950)

proc nextProgressDelay(beat, now: MonoTime): int =
  # Wake once between heartbeats for responsive peer/rate updates. If work
  # ran across that tick, skip it. Round up to avoid firing just before beat.
  let interim = beat - ProgressTick
  let wake = if now < interim: interim else: beat
  int((max(0'i64, (wake - now).inNanoseconds) + 999_999) div 1_000_000)

proc takeProgressBeat(beat: var MonoTime, now: MonoTime): MonoTime =
  # A change in the middle of a second must never postpone the heartbeat.
  # Absorb small wake-up errors on the next beat. After a long stall start
  # a fresh interval and skip missed ticks.
  if now >= beat:
    result = beat
    beat = max(beat + ProgressInterval, now + MinProgressInterval)

proc progressSnapshot(client: TorrentClient): ProgressSnapshot =
  # The counters belong to the client executor. Copy only scalars, without
  # walking peers or waiting on the transfer mutex. Magnets start without a
  # piece manager.
  result = ProgressSnapshot(at: getMonoTime(), wireDown: client.wireDownloaded,
    wireUp: client.wireUploaded, payloadDown: client.payloadBytesReceived,
    peers: client.connectedPeerCount)
  let pm = client.pieceMgr
  if pm != nil:
    result.payloadUp = pm.uploaded
    result.completed = pm.verifiedCount
    result.total = pm.totalPieces

proc captureProgress(client: TorrentClient, beat: MonoTime): CpsFuture[ProgressSnapshot] =
  # A sleep continuation can sit behind another batch of socket callbacks.
  # Measure on the owning reactor when the timer fires, then resume normally.
  let reading = newCpsFuture[ProgressSnapshot]()
  reading.pinFutureRuntime()
  let timer = getEventLoop().registerTimer(nextProgressDelay(beat, getMonoTime()), proc() =
    if reading.finished: return
    if client.state in {csDownloading, csSeeding}:
      reading.complete(client.progressSnapshot())
    else:
      reading.complete(default(ProgressSnapshot))
  )
  reading.addCallback(proc() = timer.cancel())
  reading

proc progressLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Smooth wire and file payload rates separately. A downloading peer can
  ## send requests and acknowledgements without uploading any piece data.
  let initial = client.progressSnapshot()
  var wireDl = TransferRate(previous: initial.wireDown)
  var wireUl = TransferRate(previous: initial.wireUp)
  var payloadDl = TransferRate(previous: initial.payloadDown)
  var payloadUl = TransferRate(previous: initial.payloadUp)
  # Wall clock corrections must never suspend heartbeats or distort rates.
  var lastTime = initial.at
  var nextBeat = lastTime + ProgressTick
  var lastCompleted = -1
  var lastPeerCount = -1

  while client.state in {csDownloading, csSeeding}:
    let reading = await client.captureProgress(nextBeat)
    let now = reading.at
    let elapsed = (now - lastTime).inNanoseconds.float / 1e9
    if elapsed > 0 and client.state in {csDownloading, csSeeding}:
      # Adjust the two-second moving average to the actual sample interval.
      let weight = progressWeight(elapsed)
      wireDl.sample(reading.wireDown, elapsed, weight)
      wireUl.sample(reading.wireUp, elapsed, weight)
      payloadDl.sample(reading.payloadDown, elapsed, weight)
      payloadUl.sample(reading.payloadUp, elapsed, weight)
      lastTime = now

      let changed =
        reading.completed != lastCompleted or
        reading.peers != lastPeerCount or
        wireDl.changed or wireUl.changed or payloadDl.changed or payloadUl.changed
      let due: MonoTime = takeProgressBeat(nextBeat, now)
      if changed or due.ticks != 0:
        discard client.events.trySend(ClientEvent(kind: cekProgress,
          progressSampledAt: now, progressDueAt: due,
          completedPieces: reading.completed,
          totalPieces: reading.total,
          downloadRate: wireDl.smoothed,
          uploadRate: wireUl.smoothed,
          payloadDownloadRate: payloadDl.smoothed,
          payloadUploadRate: payloadUl.smoothed,
          peerCount: reading.peers))
        lastCompleted = reading.completed
        lastPeerCount = reading.peers
        wireDl.lastEmitted = wireDl.smoothed
        wireUl.lastEmitted = wireUl.smoothed
        payloadDl.lastEmitted = payloadDl.smoothed
        payloadUl.lastEmitted = payloadUl.smoothed

      # Only redundant HAVEs (pieces the remote already has) are batched.
      # Retry on the next tick if a recheck or peer task owns the mutex.
      if client.havesPending and client.mtx.tryLock():
        try:
          client.flushAnnouncements()
        finally:
          unlock(client.mtx)

proc nextDhtTransId(client: DhtService): string =
  ## One transaction namespace for all torrents sharing the socket.
  var id: uint32
  withSpinLock(client.dhtSpinLock):
    inc client.dhtTransIdCounter
    id = client.dhtTransIdCounter
  result.writeUint32BE(id)

proc dhtPendingKey*(transId, ip: string, port: int): string =
  ## Composite key for dhtPendingQueries keyed by (transactionId, sender endpoint).
  transId & "|" & ip & ":" & $port

proc isZeroNodeId(id: NodeId): bool =
  for b in id:
    if b != 0:
      return false
  true

proc generateDhtSecret(client: DhtService)  # forward decl for dhtRotateSecret

# ---------------------------------------------------------------------------
# DHT spinlock helpers — wrap dhtSpinLock acquire/release for MT safety.
# These are regular procs (not CPS), called only from CPS tasks (never reactor).
# The reactor enqueues raw datagrams without accessing the DHT state.
# ---------------------------------------------------------------------------

proc sortByXorDistance(nodes: var seq[DhtNode], target: NodeId, limit: int = 0) =
  ## Selection sort nodes by XOR distance to target (closest first).
  ## If limit > 0, partial sort and truncate to that many entries.
  # Pre-compute distances to avoid redundant xorDistance calls in inner loop.
  var dists = newSeq[NodeId](nodes.len)
  var di = 0
  while di < nodes.len:
    dists[di] = xorDistance(nodes[di].id, target)
    di += 1
  let sortLen = if limit > 0: min(limit, nodes.len) else: nodes.len
  var si = 0
  while si < sortLen and si < nodes.len - 1:
    var minIdx = si
    var mi = si + 1
    while mi < nodes.len:
      if dists[mi] < dists[minIdx]:
        minIdx = mi
      mi += 1
    if minIdx != si:
      swap(nodes[si], nodes[minIdx])
      swap(dists[si], dists[minIdx])
    si += 1
  if limit > 0 and nodes.len > limit:
    nodes.setLen(limit)

proc addNodeIfEndpointNew(nodes: var seq[DhtNode], node: DhtNode) =
  ## Append node if no existing entry shares the same endpoint (ip, port).
  for n in nodes:
    if n.ip == node.ip and n.port == node.port:
      return
  nodes.add(node)

proc includeOtherFamily(nodes: var seq[DhtNode], count: int) =
  # Use one slot for the less represented family when it would otherwise
  # get no probes in this pass. Keep the bounded KRPC fanout unchanged.
  if count < 2 or nodes.len <= count: return
  let v6 = isIpv6(nodes[0].ip)
  for i in 1 ..< count:
    if isIpv6(nodes[i].ip) != v6: return
  for i in count ..< nodes.len:
    if isIpv6(nodes[i].ip) != v6:
      swap(nodes[count - 1], nodes[i])
      return

proc shortlist(nodes: var seq[DhtNode], target: NodeId, count: int) =
  if count <= 0:
    nodes.setLen(0)
    return
  if nodes.len > count:
    # Keep the nearest node in each family even when the closest K IDs
    # happen to be exclusively IPv4.
    var closest4, closest6: DhtNode
    for node in nodes:
      if isIpv6(node.ip):
        if closest6.port == 0 or xorDistance(node.id, target) < xorDistance(closest6.id, target):
          closest6 = node
      elif closest4.port == 0 or xorDistance(node.id, target) < xorDistance(closest4.id, target):
        closest4 = node
    sortByXorDistance(nodes, target, count)
    if count > 1 and closest4.port != 0 and closest6.port != 0:
      let family = isIpv6(nodes[0].ip)
      for node in nodes:
        if isIpv6(node.ip) != family: return
      nodes[^1] = if family: closest4 else: closest6
  else: sortByXorDistance(nodes, target, count)

proc dhtFindClosest(client: DhtService, target: NodeId, count: int): seq[DhtNode] =
  ## Find closest nodes from BOTH routing tables, merged by XOR distance.
  var v4: seq[DhtNode]
  var v6: seq[DhtNode]
  withSpinLock(client.dhtSpinLock):
    v4 = client.dhtRoutingTable.findClosest(target, count)
    v6 = client.dhtRoutingTable6.findClosest(target, count)
  var merged = v4
  merged.add(v6)
  shortlist(merged, target, count)
  result = merged

proc dhtAddNode(client: DhtService, node: DhtNode): bool =
  var confirmed = node
  confirmed.lastQueried = node.lastSeen
  withSpinLock(client.dhtSpinLock):
    if node.id == client.dhtNodeId or node.port == 0: return false
    client.lastResponse = max(client.lastResponse, confirmed.lastSeen)
    client.rememberContact(confirmed)
    if isIpv6(node.ip):
      result = client.dhtRoutingTable6.addNode(confirmed)
    else:
      result = client.dhtRoutingTable.addNode(confirmed)
    if result: inc client.revision

proc dhtMarkFailed(client: DhtService, node: DhtNode) =
  withSpinLock(client.dhtSpinLock):
    client.recentByEndpoint.withValue(peerKey(node.ip, node.port), entry):
      if entry[].value.id == node.id and entry[].value.lastQueried <= node.lastQueried:
        entry[].value.failCount = 1
    if isIpv6(node.ip):
      if client.dhtRoutingTable6.markFailed(node): inc client.revision
    elif client.dhtRoutingTable.markFailed(node):
      inc client.revision

proc dhtRegisterPending(client: DhtService, key: string, fut: CpsFuture[DhtMessage]) =
  withSpinLock(client.dhtSpinLock):
    client.dhtPendingQueries[key] = fut

proc dhtRemovePending(client: DhtService, key: string) =
  withSpinLock(client.dhtSpinLock):
    client.dhtPendingQueries.del(key)

proc dhtTotalNodes(client: DhtService): int = client.dhtNodeCount

proc dhtRotateSecret(client: DhtService) =
  withSpinLock(client.dhtSpinLock):
    client.generateDhtSecret()

proc dhtExpirePeers(client: DhtService, ttlSec: float) =
  withSpinLock(client.dhtSpinLock):
    client.dhtPeerStore.expirePeers(ttlSec)
    if not client.features.disableItems: client.dhtItems.expireItems()

proc generateDhtSecret(client: DhtService) =
  ## Generate a new DHT token secret.
  var s = newString(8)
  for i in 0 ..< 8:
    s[i] = char(btRandU32() and 0xFF)
  client.dhtPrevSecret = client.dhtSecret
  client.dhtSecret = s

proc refreshSecureDhtIdentity(client: TorrentClient) =
  ## BEP 42: derive secure node ID when a public IPv4 endpoint is known.
  if not client.dhtEnabled:
    return
  var publicIp = ""
  if client.natMgr != nil:
    if isPublicIpv4(client.natMgr.externalIp):
      publicIp = client.natMgr.externalIp
    elif isPublicIpv4(client.natMgr.localIp):
      publicIp = client.natMgr.localIp
  if publicIp.len == 0 or client.dht == nil: return
  let service = client.dht
  try:
    # Discovery can finish after bootstrap. Bucket ranges are absolute,
    # so retain the known nodes and use the new ID for future splits.
    withSpinLock(service.dhtSpinLock):
      service.publicIp = publicIp
      if not service.dhtNodeId.isValidSecureNodeId(publicIp):
        let updated = generateSecureNodeId(publicIp)
        service.dhtNodeId = updated
        service.dhtRoutingTable.ownId = updated
        service.dhtRoutingTable6.ownId = updated
        inc service.revision
  except CatchableError:
    discard

proc extractIpPort(srcAddr: Sockaddr_storage, addrLen: SockLen): tuple[ip: string, port: uint16] =
  ## Extract IP and port from a Sockaddr_storage.
  ## Handles both IPv4 (AF_INET) and IPv6 (AF_INET6) address families.
  ## IPv4-mapped IPv6 addresses (::ffff:x.x.x.x) are returned as plain IPv4.
  if srcAddr.ss_family.cint == toInt(AF_INET6):
    let sa6 = cast[ptr Sockaddr_in6](unsafeAddr srcAddr)
    let addrBytes = cast[ptr array[16, byte]](unsafeAddr sa6.sin6_addr)
    result.port = ntohs(sa6.sin6_port)
    # Check for IPv4-mapped IPv6 (::ffff:x.x.x.x): first 10 bytes zero, bytes 10-11 = 0xFF
    var isV4Mapped = true
    for i in 0 ..< 10:
      if addrBytes[i] != 0:
        isV4Mapped = false
        break
    if isV4Mapped and addrBytes[10] == 0xFF and addrBytes[11] == 0xFF:
      result.ip = $addrBytes[12] & "." & $addrBytes[13] & "." & $addrBytes[14] & "." & $addrBytes[15]
    else:
      var parts: array[8, uint16]
      for i in 0 ..< 8:
        parts[i] = (uint16(addrBytes[i*2]) shl 8) or uint16(addrBytes[i*2 + 1])
      var expanded = ""
      for i in 0 ..< 8:
        if i > 0: expanded.add(':')
        expanded.add(parts[i].int.toHex(4).toLowerAscii())
      result.ip = canonicalizeIpv6(expanded)
  else:
    let sa = cast[ptr Sockaddr_in](unsafeAddr srcAddr)
    let addrBytes = cast[ptr array[4, byte]](addr sa.sin_addr)
    result.ip = $addrBytes[0] & "." & $addrBytes[1] & "." & $addrBytes[2] & "." & $addrBytes[3]
    result.port = ntohs(sa.sin_port)

proc setupDhtSocket(client: DhtService): bool =
  ## Create UDP socket with persistent onRecv callback for DHT messages.
  ## Handles both outgoing query responses and incoming queries from other nodes.
  ## Try dual-stack IPv6 first, fall back to IPv4.
  ## Returns false if socket creation fails (fd exhaustion, etc).
  if client.route.isProxied: return false
  client.generateDhtSecret()
  var sockReady = false
  # Bind only the requested interface when supplied.
  if client.bindAddress.len == 0 or client.bindAddress.isIpv6:
    try:
      client.dhtSock = newUdpSocket(AF_INET6)
      if client.bindAddress.len == 0:
        client.dhtSock.fd.setSockOptInt(toInt(IPPROTO_IPV6), IPV6_V6ONLY, 0)
      if client.route.isBound: client.route.bindDatagram(client.dhtSock, AF_INET6)
      else: client.dhtSock.bindLocalDatagram(if client.bindAddress.len > 0: client.bindAddress else: "::")
      sockReady = true
    except CatchableError:
      if client.dhtSock != nil: client.dhtSock.close()
      if client.bindAddress.len > 0: return false
  # Fall back to IPv4
  if not sockReady:
    try:
      client.dhtSock = newUdpSocket()
      if client.route.isBound: client.route.bindDatagram(client.dhtSock, AF_INET)
      else: client.dhtSock.bindLocalDatagram(if client.bindAddress.len > 0: client.bindAddress else: "0.0.0.0")
      sockReady = true
    except CatchableError:
      if client.dhtSock != nil: client.dhtSock.close()
      return false
  # Copy directly from the reusable UDP buffer into the bounded inbox.
  let input = client.inbox
  client.dhtSock.onRecvBorrowed(MaxDiscoveryDatagram + 1,
    proc(data: openArray[byte], srcAddr: Sockaddr_storage, addrLen: SockLen) =
      discard input[].pushDatagram(data, srcAddr, addrLen)
  )
  return true

const
  DhtBootstrapHosts = ["router.bittorrent.com", "dht.transmissionbt.com",
                       "router.utorrent.com", "dht.aelitis.com",
                       "dht.libtorrent.org"]
  DhtBootstrapPort = 6881
  DhtLookupIntervalMs = 30000   ## Re-query DHT every 30s
  DhtInitialLookupMs = 5000     ## First few lookups at 5s interval for fast discovery
  DhtIterativeMaxRounds = 6
  DhtIterativeWidth = 2 * Alpha
  DhtRoundTimeoutMs = 1500
  DhtPreviewReplyMs = 425

proc dhtActive(client: TorrentClient): bool {.inline.} =
  client.state in {csDownloading, csSeeding} and client.dhtEnabled and
    not client.isPrivate and not client.stopSignal.finished and not client.dhtStop.finished

proc dhtActive(client: DhtService): bool {.inline.} =
  not client.stopSignal.finished

include "./private/dht_lookup.nim.inc"
include "./private/dht_rpc.nim.inc"

type
  BootstrapResolver = proc(host: string, family: Domain): CpsFuture[seq[string]] {.closure.}
  BootstrapSender = proc(data, ip: string, port: int): bool {.closure.}
  BootstrapEventKind = enum beLookup, bePing, beEnd
  BootstrapEvent = tuple[kind: BootstrapEventKind, index: int]
  BootstrapPing = tuple[ip, key: string, response: CpsFuture[DhtMessage]]
  BootstrapAttempt = ref object
    ready: AsyncChannel[BootstrapEvent]
    lookups: seq[CpsFuture[seq[string]]]
    pings: seq[BootstrapPing]
    grace: TimerHandle

proc bootstrapNotify(ready: AsyncChannel[BootstrapEvent], kind: BootstrapEventKind,
                     index = 0): proc() {.closure.} =
  # Capture the index by value. Callbacks may run on different workers, but
  # only the collector touches the attempt's lists or starts a ping.
  result = proc() =
    discard ready.trySend((kind, index))

proc finishBootstrap(client: DhtService, attempt: BootstrapAttempt) =
  attempt.ready.close()
  attempt.grace.cancel()
  for lookup in attempt.lookups:
    if not lookup.finished: lookup.cancel()
  for ping in attempt.pings:
    client.dhtRemovePending(ping.key)
    if not ping.response.finished: ping.response.cancel()

proc startBootstrapPing(client: DhtService, attempt: BootstrapAttempt,
                        ip: string, send: BootstrapSender): bool =
  let tid = client.nextDhtTransId()
  let key = dhtPendingKey(tid, ip, DhtBootstrapPort)
  let response = newCpsFuture[DhtMessage]()
  response.pinFutureRuntime()
  client.dhtRegisterPending(key, response)
  var sent = false
  try:
    let data = encodePingQuery(tid, client.dhtIdentity(), client.readOnly)
    sent = if send != nil: send(data, ip, DhtBootstrapPort)
           else: client.dhtSock.trySendToAddr(data, ip, DhtBootstrapPort)
  except CatchableError:
    discard
  if not sent:
    client.dhtRemovePending(key)
    response.cancel()
    return false
  let index = attempt.pings.len
  attempt.pings.add((ip, key, response))
  response.addCallback(bootstrapNotify(attempt.ready, bePing, index))
  true

proc collectBootstrap(client: DhtService, attempt: BootstrapAttempt,
                      send: BootstrapSender): CpsFuture[bool] {.cps, nosinks.} =
  var pending = attempt.lookups.len
  var seen: HashSet[string]
  var probes4, probes6: int
  var seeded = false
  while pending > 0 and client.dhtActive:
    let event = await attempt.ready.recv()
    if event.kind == beEnd or not client.dhtActive: break
    dec pending
    if event.kind == beLookup:
      let lookup = attempt.lookups[event.index]
      if lookup.hasError: continue
      let addresses = lookup.read()
      for address in addresses:
        if address.len == 0: continue
        let host = unmapIpv4(address)
        let ip = if isIpv6(host): canonicalizeIpv6(host) else: host
        if ip in seen or seen.len >= 16: continue
        # A long A record list must leave room for later AAAA answers.
        if isIpv6(ip):
          if probes6 >= 12: continue
          inc probes6
        else:
          if probes4 >= 12: continue
          inc probes4
        seen.incl(ip)
        if client.startBootstrapPing(attempt, ip, send):
          inc pending
    else:
      let ping = attempt.pings[event.index]
      if ping.response.hasError: continue
      let msg = ping.response.read()
      if msg.isQuery or msg.errorCode != 0 or isZeroNodeId(msg.responderId):
        continue
      if not client.shouldAcceptDhtNode(msg.responderId, ping.ip): continue
      discard client.dhtAddNode(DhtNode(id: msg.responderId, ip: ping.ip,
        port: DhtBootstrapPort.uint16, lastSeen: epochTime()))
      if not seeded:
        seeded = true
        # Collect other prompt dual-stack replies without waiting for a
        # missing AAAA record or a silent router to exhaust the deadline.
        attempt.grace = getEventLoop().registerTimer(100, bootstrapNotify(attempt.ready, beEnd))
  return seeded and client.dhtActive

proc dhtBootstrap(client: DhtService, resolver: BootstrapResolver = nil,
                  send: BootstrapSender = nil, timeoutMs = 5000,
                  fresh = false): CpsFuture[bool] =
  ## One deadline covers concurrent A/AAAA lookups and all router probes.
  ## On a failed attempt bypass stale cached addresses on the next try.
  if not client.dhtActive: return completedFuture(false)
  let attempt = BootstrapAttempt(ready: newAsyncChannel[BootstrapEvent]())
  let done = newCpsFuture[bool]()
  done.ensureShared()
  done.pinFutureRuntime()
  # A caller can cancel its wait. Wake the collector to finish its own
  # cleanup instead of mutating its lists concurrently from a callback.
  let deadline = waitAllOrSignal([done], timeoutMs, client.stopSignal)
  deadline.addCallback(bootstrapNotify(attempt.ready, beEnd))
  # resolve() already queries DNS on a cache miss. The runtime's shared
  # cache is unsynchronized, so MT workers use its uncached resolver.
  let uncached = fresh or currentRuntime().runtimeFlavor == rfMultiThread
  for host in DhtBootstrapHosts:
    for family in [AF_INET, AF_INET6]:
      if client.bindAddress.len > 0 and client.bindAddress.isIpv6 != (family == AF_INET6): continue
      if client.dhtSock != nil and client.dhtSock.domain == AF_INET and family == AF_INET6: continue
      var lookup: CpsFuture[seq[string]]
      try:
        if resolver != nil: lookup = resolver(host, family)
        elif client.route.constrained: lookup = client.route.resolveRouted(host, family)
        elif uncached: lookup = asyncResolve(host, Port(0), family)
        else: lookup = resolve(host, Port(0), family)
      except CatchableError:
        continue
      let index = attempt.lookups.len
      attempt.lookups.add(lookup)
      lookup.addCallback(bootstrapNotify(attempt.ready, beLookup, index))
  let collector = client.collectBootstrap(attempt, send)
  collector.addCallback(proc() =
    client.finishBootstrap(attempt)
    if not done.finished:
      if collector.hasError: done.fail(collector.getError())
      else: done.complete(collector.read())
  )
  result = done

const
  DhtSecretRotationMs = 300000   ## Rotate token secret every 5 min
  DhtPeerStoreTtlSec = DhtPeerTtl

proc dhtCleanup(client: DhtService) =
  if not client.stopSignal.finished: client.stopSignal.complete()
  if client.portHints != nil: client.portHints.close()
  client.dhtInbox.closeInbox()
  # Cancellations wake callbacks that may need the same lock for cleanup.
  var pending: Table[string, CpsFuture[DhtMessage]]
  withSpinLock(client.dhtSpinLock):
    swap(pending, client.dhtPendingQueries)
    client.bootstrapped = false
    client.boundPort = 0
    client.portCooldown.clear()
    client.sampleRefill = nil
    client.pruneRecentContacts(epochTime(), limit = 0)
    # Keep advertised sampling intervals over a transient last departure.
    # A pending operation belongs to the old transport and cannot finish.
    var discardKeys: seq[string]
    let now = epochTime()
    for key, until in client.sampleCooldown:
      if client.closed or until == Inf or until <= now: discardKeys.add(key)
    for key in discardKeys: client.sampleCooldown.del(key)
    client.dhtItems = DhtItemStore()
    client.dhtPeerStore = DhtPeerStore()
  for fut in pending.values:
    if not fut.finished: fut.cancel()
  if client.dhtSock != nil:
    client.dhtSock.close()

include "./private/dht_responses.nim.inc"

proc replyToDhtQuery(client: DhtService, response, ip: string, port: uint16) =
  # A failed UDP reply must not terminate the sole receive loop.
  if client.dhtSock == nil or client.dhtSock.closed: return
  try:
    discard client.dhtSock.trySendToAddr(response, ip, port.int)
  except AsyncIoError:
    discard

proc dhtProcessRecvBatch(client: DhtService, batch: openArray[RawDatagram]) =
  ## Handle incoming queries and complete matching outbound transactions.
  for item in batch:
    if client.dhtInbox.isClosed: return
    var msg: DhtMessage
    try:
      msg = decodeDhtMessage(item.data)
    except CatchableError:
      continue
    if msg.isQuery:
      if client.readOnly: continue
      let (senderIp, senderPort) = extractIpPort(item.srcAddr, item.addrLen)
      # Update correct routing table (BEP 32: separate IPv4/IPv6 tables)
      var accepted: bool
      withSpinLock(client.dhtSpinLock):
        accepted = client.shouldAcceptDhtNode(msg.queryerId, senderIp)
        if accepted and not msg.readOnly:
          let senderNode = DhtNode(
            id: msg.queryerId, ip: senderIp, port: senderPort, lastSeen: epochTime())
          if isIpv6(senderIp):
            discard client.dhtRoutingTable6.addNode(senderNode)
          else:
            discard client.dhtRoutingTable.addNode(senderNode)
      let reply = client.queryReply(msg, senderIp, senderPort)
      # BEP 44 permits a 1000-byte value plus an Ed25519 envelope.
      let limit = if msg.queryType == "get": MaxDiscoveryDatagram else: DhtPacketLimit
      if reply.len in 1..limit: client.replyToDhtQuery(reply, senderIp, senderPort)
    else:
      # Response to our outgoing query — match by (transactionId, sender endpoint)
      let (respIp, respPort) = extractIpPort(item.srcAddr, item.addrLen)
      let pendingKey = dhtPendingKey(msg.transactionId, respIp, respPort.int)
      var fut: CpsFuture[DhtMessage] = nil
      withSpinLock(client.dhtSpinLock):
        if pendingKey in client.dhtPendingQueries:
          fut = client.dhtPendingQueries[pendingKey]
          client.dhtPendingQueries.del(pendingKey)
      if fut != nil and not fut.finished:
        # Any valid response proves the node is alive — update lastSeen.
        let accepted = client.shouldAcceptDhtNode(msg.responderId, respIp)
        if accepted:
          let respNode = DhtNode(
            id: msg.responderId, ip: respIp, port: respPort, lastSeen: epochTime())
          discard client.dhtAddNode(respNode)
        fut.complete(msg)

proc dhtRecvDrainLoop(client: DhtService): CpsVoidFuture {.cps.} =
  ## Sleep until the first datagram and yield between bounded processing slices.
  while client.dhtActive and not client.dhtInbox.isClosed:
    await client.dhtInbox.ready.wait()
    if not client.dhtActive or client.dhtInbox.isClosed: break
    var batch = client.dhtInbox.drainDatagrams()
    var i = 0
    while i < batch.len and client.dhtActive and not client.dhtInbox.isClosed:
      let stop = min(i + DhtBatchSize, batch.len)
      client.dhtProcessRecvBatch(batch.toOpenArray(i, stop - 1))
      i = stop
      if i < batch.len: await cpsYield()
    batch.setLen(0)
    if client.dhtInbox.ready.isSet: await cpsYield()

include "./private/dht_service.nim.inc"
include "./private/dht_scrape.nim.inc"
include "./private/dht_sampling.nim.inc"

include "./private/upload_slots.nim.inc"

proc unchokeLoop(client: TorrentClient, intervalMs = UnchokeIntervalMs,
                 probeMs = UploadProbeMs): CpsVoidFuture {.cps.} =
  var first = true
  while true:
    var wake: CpsVoidFuture
    await lock(client.mtx)
    try:
      client.uploadWake = nil
      if client.state notin {csDownloading, csSeeding}: return
      let now = getMonoTime().ticks.float / 1e9
      if first:
        client.startUploadSampling(now)
        first = false
      else:
        client.refreshUnchokes(now)
      if intervalMs > probeMs and not client.uploadCheckSoon:
        wake = newCpsVoidFuture()
        wake.ensureShared()
        client.uploadWake = wake
    finally:
      unlock(client.mtx)
    if wake != nil:
      # Use the normal timer unless a seed has waiters or a new trade is possible.
      # Start a single observation window, regardless of how many peers join.
      await waitAllOrSignal([wake], intervalMs, client.stopSignal)
      if wake.finished and not client.stopSignal.finished:
        await client.sleepOrStop(probeMs)
    else:
      await client.sleepOrStop(min(probeMs, intervalMs))

proc updateSharedPeerListener*(client: TorrentClient, listener: TcpListener) =
  ## Replace the app-owned TCP listener on the network executor without
  ## disrupting established peers, the UDP manager or outbound dials.
  if client.config.route.isProxied or client.metadataProbe: return
  let disabling = listener == nil and not client.config.disableIncomingPeers
  client.config.disableIncomingPeers = listener == nil
  client.config.sharedListener = listener
  client.listener = listener
  let udp = client.config.sharedUtpMgr
  client.config.listenPort = if listener != nil: listener.localPort.uint16
                             elif udp != nil: udp.port.uint16
                             else: 0'u16
  # A relay may have sent CONNECT just before Save, with the first SYN
  # still on the wire. Carry its original deadline across the transition.
  if disabling and udp != nil and client.utpMgr == udp and client.holepunchEnabled and
      client.state in {csDownloading, csSeeding}:
    for (key, swarm) in client.hp.confirmedIntroductions(epochTime()):
      let ip = peerIpFromKey(key)
      if not client.peerIpBlocked(ip):
        client.admitIntroducedSyn(ip, peerPortFromKey(key), swarm)

proc handleIncomingPeer*(client: TorrentClient, stream: AsyncStream,
                         ip: string = "incoming", port: uint16 = 0,
                         transport: TransportKind = ptTcp,
                         negotiatedCrypto: uint32 = 0,
                         incomingSynAt: float = 0,
                         routedHash: array[20, byte] = default(array[20, byte]),
                         introducedOnly = false) =
  ## Inject an incoming connection into this client. Non-CPS.
  ## A shared listener passes the selected MSE mode and the original
  ## uTP SYN time when its routing handshake wraps the transport.
  if client.metadataProbe or client.config.route.isProxied or client.state notin {csDownloading, csSeeding} or
     transport == ptWebRtc or (transport == ptUtp and not client.config.enableUtp) or
     not client.supportsPeerFamily(unmapIpv4(ip)) or client.peerIpBlocked(ip):
    stream.close()
    return
  # Reject self-connections early (before allocating PeerConn)
  if transport in client.ownTransports(ip, port):
    stream.close()
    return
  # Apply the same bounded idle-seed cooldown as outbound dials.
  let key = peerKey(ip, port)
  if client.deferKnownSeed(key):
    stream.close()
    return
  # A BEP 55 simultaneous-open winner replaces its outbound reservation.
  let existing = client.peers.getOrDefault(key)
  let syn = if transport != ptUtp: 0.0
            elif stream of UtpStream: UtpStream(stream).incomingSynAt
            else: incomingSynAt
  let canMatch = transport == ptUtp and client.holepunchEnabled
  let restricted = client.config.disableIncomingPeers or introducedOnly
  if restricted:
    # Check before displacing a dial, reserving a slot or consuming an
    # invitation. The same endpoint can appear in more than one swarm.
    var allowed = false
    if canMatch and syn > 0 and syn <= epochTime():
      for route in SwarmRoute:
        if route == srAlternate and not client.hasAlternate: continue
        let hash = client.swarmHash(route)
        if routedHash != default(array[20, byte]) and hash != routedHash: continue
        let window = client.hp.introductionWindow(key, hash)
        if syn >= window.since and syn < window.until:
          allowed = true
          break
    if not allowed:
      stream.close()
      return
  let expected = canMatch and client.hp.expectedIncoming(key, syn)
  let replacesDial = expected and existing != nil and
    not existing.inbound and not existing.wasConnected and not existing.handshakeComplete and
    not existing.closedByPolicy and not existing.slotRotated and existing.handshakeAt == 0 and
    (if existing.duringRendezvous:
       # The TCP retry may start before a slow listener hands off the
       # winning uTP stream. Keep the same slot until a greeting wins.
       existing.state in {psConnecting, psHandshaking, psDisconnected} and
         client.hp.expectedOn(key, existing.requestedSwarm) and
         (existing.dialingUtp or (syn > 0 and
           (existing.connectionStep == stepTcpConnect or existing.transport == ptTcp)))
     else:
       existing.state in {psConnecting, psDisconnected} and client.hp.isInFlight(key))
  if not replacesDial and (existing != nil or
      not client.canAdmitPeer(key, tcpOnly = transport != ptUtp, incoming = expected)):
    stream.close()
    return
  let peer = newPeerConn(ip, port, client.metainfo.info.infoHash,
                         client.peerId, client.peerEvents,
                         client.localExtensions)
  if not client.metainfo.info.usesV1Fallback:
    peer.infoHashV2 = client.metainfo.info.infoHashV2
    peer.alternateHash = client.metainfo.info.alternateInfoHash()
  client.nextConnGeneration += 1
  peer.connGeneration = client.nextConnGeneration
  peer.transport = transport
  peer.inbound = true
  peer.requireIntroduction = restricted
  if syn > 0 and syn <= peer.connectedAt: peer.incomingSynAt = syn
  peer.source = srcIncoming
  peer.priority = client.endpointPriority(peer.ip, port, srcIncoming)
  peer.localMetadataSize = client.rawInfoDict.len
  peer.localDhtPort = client.currentDhtPort(peer.ip)
  peer.bandwidthLimiter = client.bandwidthLimiter
  peer.torrentWireDownloaded = addr client.wireDownloaded
  peer.torrentWireUploaded = addr client.wireUploaded
  peer.encryptionMode = client.config.encryptionMode
  peer.localUtpPort = client.advertisedPort(ip)
  # A crossed SYN replaces the same DHT dial and its reserved slot.
  # Transfer the pending outcome, never the discovery label or relay credit.
  if replacesDial and existing.pendingDhtDial and client.hp.expectedOn(key, existing.requestedSwarm):
    peer.pendingDhtDial = true
    peer.pendingDhtAlternate = client.swarmFor(existing.requestedSwarm) == srAlternate
    existing.pendingDhtDial = false
  elif expected and existing == nil:
    for route in SwarmRoute:
      if client.hp.claimDhtDial(key, client.swarmHash(route)):
        peer.pendingDhtDial = true
        peer.pendingDhtAlternate = route == srAlternate
        break
  # Check if this incoming connection is from a holepunch target we're expecting.
  # This survives the outgoing peer's disconnect cleanup.
  if canMatch and not expected:
    peer.pendingIntroductions = client.hp.takeDeferredConnects(key, acceptedAt = syn)
  if (expected and not client.hp.needsConfirmation(key)) or peer.pendingIntroductions.len != 0:
    peer.source = srcHolepunch
    btDebug "[HP] Incoming peer matched relay introduction: ", key
    if expected: client.beginHolepunch(key, owner = peer)
    else: client.takeHolepunchTarget(key)
    client.hp.clearExpected(key)
  if replacesDial:
    btDebug "[HP] Simultaneous-open race won by incoming for ", key
    client.halfOpenCount = max(0, client.halfOpenCount - 1)
  client.setPeer(key, peer)
  client.halfOpenCount += 1
  # Cancelling the old dial can deliver pekDisconnected inline. Publish
  # the winner's generation first so that event cannot retire its relay.
  if replacesDial: existing.retirePeer()
  discard runIncoming(peer, stream, negotiatedCrypto)

proc acceptLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Accept incoming TCP peer connections.
  ## Skipped when using a shared listener (bridge runs its own dispatcher).
  if client.listener == nil or client.config.sharedListener != nil:
    return
  while client.state in {csDownloading, csSeeding}:
    let tcpStream: TcpStream = await client.listener.accept()
    let ep = tcpStream.peerEndpoint()
    await lock(client.mtx)
    try:
      if ep.ip.len > 0 and ep.port > 0:
        client.handleIncomingPeer(tcpStream.AsyncStream, ep.ip, ep.port, ptTcp)
      else:
        client.handleIncomingPeer(tcpStream.AsyncStream, "incoming", 0, ptTcp)

    finally:
      unlock(client.mtx)
proc utpAcceptLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Accept incoming uTP peer connections.
  ## Skipped when using a shared uTP manager (bridge runs its own dispatcher).
  if client.utpMgr == nil or client.config.sharedUtpMgr != nil:
    return
  while client.state in {csDownloading, csSeeding}:
    let utpStream: UtpStream = await utpAccept(client.utpMgr)
    await lock(client.mtx)
    try:
      client.handleIncomingPeer(utpStream.AsyncStream,
                                utpStream.remoteIp, utpStream.remotePort.uint16,
                                ptUtp)

    finally:
      unlock(client.mtx)

proc reserveWebPiece(client: TorrentClient): int =
  if client.discoveryStandby or client.config.shareMode or not client.needsBlocks: return -1
  # Skip the verified prefix only once per priority and disk generation.
  # Never advance past a busy piece. A peer can return its blocks at any
  # time, including on disconnect or a failed hash check.
  let pm = client.pieceMgr
  var playback = -1
  var sameFile = -1
  if client.playback.window.active:
    for pi in pm.requestablePieces(client.playback.first, client.playback.past, urgent = true):
      if not client.isSelectedPiece(pi): continue
      if client.playback.window.streaming: return pi
      playback = pi
      let burst = if client.playbackDue(pi, epochTime()): 3 else: 1
      if client.playback.webBurst < burst:
        inc client.playback.webBurst
        return pi
      break
    if client.streamPending: return -1
  if pm.atPartialLimit and not client.canOverlapWork:
    # Keep HTTP reservations inside the same admission bound as peer work.
    for pi in pm.requestablePieces:
      if client.isSelectedPiece(pi) and not client.inPlayback(pi): return pi
    return playback
  let highest = if client.sequentialPiecesMask.len > 0: 2
                elif client.filePriorities.len > 0: 1
                else: 0
  for tier in countdown(highest, 0):
    var first = pm.totalPieces
    for pi in client.webSearchStart[tier] ..< pm.totalPieces:
      if not client.isSelectedPiece(pi) or pm.pieces[pi].state == psVerified: continue
      let priority = if pi < client.sequentialPiecesMask.len and client.sequentialPiecesMask[pi]: 2
                     elif client.highPriorityPiecesMask[pi]: 1
                     else: 0
      if priority != tier: continue
      if first == pm.totalPieces: first = pi
      if client.inPlayback(pi): continue
      if pm.pieces[pi].state in {psEmpty, psPartial}:
        for b in pm.pieces[pi].blockEntries:
          if b.state == bsEmpty:
            if client.preferOtherFiles and client.inPlaybackFile(pi):
              if sameFile < 0: sameFile = pi
              break
            client.webSearchStart[tier] = first
            client.playback.webBurst = 0
            return pi
    client.webSearchStart[tier] = first
  if sameFile >= 0:
    client.playback.webBurst = 0
    return sameFile
  playback

const MaxWebRange = 1024 * 1024

proc webRanges(client: TorrentClient, seed: WebSeed, pi: int,
               offsets: var seq[int], assembled: var int): seq[WebSeedRange] =
  # Coalesce consecutive missing blocks, splitting at gaps and file boundaries.
  let pm = client.pieceMgr
  var start = 0
  var stop = 0
  template flushRange() =
    while start < stop:
      let r = buildRangeUrl(seed, pm.info, pi, start, stop - start)
      result.add(r)
      start += int(r.rangeEnd - r.rangeStart + 1)
  for b in pm.pieces[pi].blockEntries:
    if b.state != bsEmpty: continue
    if b.offset != stop or stop - start >= MaxWebRange:
      flushRange()
      start = b.offset
    offsets.add(b.offset)
    assembled += b.length
    stop = b.offset + b.length
  flushRange()
  for offset in offsets:
    pm.markBlockRequested(pi, offset, web = true)
  if client.playback.window.streaming and client.inPlayback(pi):
    discard client.streamHistory.starts.hasKeyOrPut(pi, epochTime())
  client.webSeedPiece = pi + 1

proc webRangeQuantum(client: TorrentClient): int =
  # At most ~50 ms of shared budget per turn, in full peer block units.
  let rate = client.bandwidthLimiter.effectiveRate(Download)
  if rate <= 0: return MaxWebRange
  let bytes = int(min(MaxWebRange.float, rate * 0.05))
  max(1, bytes div BlockSize) * BlockSize

proc nextWebRange(client: TorrentClient, ranges: var seq[WebSeedRange],
                  index: var int, piece: int): WebSeedRange =
  # Re-evaluate the live limit before each request, including after a
  # file boundary or a change to the shared limiter.
  let quantum = client.webRangeQuantum()
  if ranges[index].kind == wskHttpSeed:
    return nextHttpSeedRange(client.pieceMgr.info, piece, ranges, index, quantum)
  result = ranges[index]
  if result.rangeEnd - result.rangeStart >= quantum:
    result.rangeEnd = result.rangeStart + quantum - 1
    ranges[index].rangeStart = result.rangeEnd + 1
    ranges[index].pieceOffset += quantum
  else:
    inc index

proc stillWanted(client: TorrentClient, pi, generation: int): bool =
  client.state == csDownloading and generation == client.storageGeneration and
    not client.webSeedInterrupted and client.config.canUseSeed(client.webSeedOwner) and
    client.isSelectedPiece(pi)

proc fetchWebRange(client: TorrentClient, r: WebSeedRange, pi, generation: int,
                   charge: BandwidthReservation): CpsFuture[string] {.cps.} =
  # A server may have closed a previously healthy connection between GETs.
  # Retry that one transport failure on a fresh socket under the same grant.
  while true:
    await lock(client.mtx)
    let active = charge == client.webSeedCharge and client.stillWanted(pi, generation)
    var conn = client.webSeedConn
    let reused = conn.canReuse()
    var opening: CpsFuture[WebSeedConn] = nil
    try:
      if active and not reused:
        conn.close()
        client.webSeedConn = nil
        opening = openWebSeedConn(r.url, route = client.config.route,
          publicOnly = client.metainfo.trackersFromMagnet, filter = client.config.peerFilter)
        client.webSeedOpening = opening
    finally:
      unlock(client.mtx)
    if not active: return ""
    if opening != nil:
      conn = await withTimeout(opening, 30000)
      await lock(client.mtx)
      let valid = client.webSeedOpening == opening and client.stillWanted(pi, generation)
      if client.webSeedOpening == opening:
        client.webSeedOpening = nil
        if valid: client.webSeedConn = conn
        else: conn.close()
      unlock(client.mtx)
      if not valid: return ""
    try:
      return await withTimeout(conn.fetchRange(r.url, r.rangeStart, r.rangeEnd, r.kind), 30000)
    except CatchableError as err:
      conn.close()
      if not reused or err of WebSeedError: raise err

proc downloadWebPiece(client: TorrentClient, ws: WebSeed,
                      keepAlive: bool = false): CpsFuture[bool] {.cps.} =
  var pi = -1
  var generation = 0
  var offsets: seq[int] = @[]
  var assembled = 0
  var ranges: seq[WebSeedRange] = @[]
  await lock(client.mtx)
  try:
    if client.state == csDownloading and client.config.canUseSeed(ws) and
        client.pieceMgr != nil and client.webSeedPiece == 0:
      generation = client.storageGeneration
      pi = client.reserveWebPiece()
      if pi < 0 or client.webSeedOwner != ws:
        client.closeWebSeed()
      if pi >= 0:
        ranges = client.webRanges(ws, pi, offsets, assembled)
        client.webSeedInterrupted = false
        client.webSeedOwner = ws
        client.webSeedActiveUrl = ws.url
        ws.state = wssDownloading
        if client.stallUntil.ticks != 0: client.abandonStallDrain()
  finally:
    unlock(client.mtx)
  if pi < 0: return false

  defer:
    if client.disk != nil and client.disk.pendingPressure[true]:
      client.disk.dropTicket(true)
  let pm = client.pieceMgr
  var data: string
  var failure = ""
  var retryAfter = 0
  var received = 0
  var fetchedAll = false
  var rangeIndex = 0
  try:
    while rangeIndex < ranges.len:
      await lock(client.mtx)
      var r: WebSeedRange
      var length = 0
      var wanted = false
      var charge: BandwidthReservation = nil
      try:
        wanted = client.stillWanted(pi, generation)
        if wanted:
          r = client.nextWebRange(ranges, rangeIndex, pi)
          length = int(r.rangeEnd - r.rangeStart + 1)
          charge = client.bandwidthLimiter.reserveBandwidth(length, Download)
          client.webSeedCharge = charge
      finally:
        unlock(client.mtx)
      if not wanted: break
      if charge != nil: await charge.waitForBudget()
      var body = await client.fetchWebRange(r, pi, generation, charge)
      if body.len == 0: break
      if body.len != length:
        raise newException(WebSeedError, "incorrect range length")
      if charge != nil:
        await lock(client.mtx)
        if client.webSeedCharge == charge: client.webSeedCharge = nil
        unlock(client.mtx)
      if length == pm.pieces[pi].totalLength:
        data = move(body)
      else:
        if data.len == 0: data = newString(pm.pieces[pi].totalLength)
        r.copyRange(data, body)
      received += length
      fetchedAll = rangeIndex == ranges.len
  except CatchableError as e:
    failure = e.msg
    if e of WebSeedError: retryAfter = (ref WebSeedError)(e).retryAfterSeconds

  var progress = false
  var locked = true
  await lock(client.mtx)
  if client.disk != nil and fetchedAll:
    while client.stillWanted(pi, generation):
      # Use the block geometry we are about to submit. HTTP requests can
      # span file boundaries and omit synthetic alignment suffixes.
      let ready = client.pieceAdmission(pi, assembled, true)
      if ready == nil: break
      unlock(client.mtx)
      await ready
      await lock(client.mtx)
  try:
    client.webSeedBytes += int64(received)
    client.wireDownloaded += int64(received)
    if generation == client.storageGeneration:
      client.webSeedActiveUrl = ""
      client.webSeedPiece = 0
      if fetchedAll and failure.len == 0 and client.stillWanted(pi, generation):
        let before = pm.downloaded
        var complete = false
        if offsets.len == pm.pieces[pi].blockCount and pm.pieces[pi].state == psEmpty:
          # An HTTP response already supplies the contiguous verification
          # buffer. Never split and reassemble it in the all-web case.
          complete = pm.receiveWholePiece(pi, move(data))
        else:
          for offset in offsets:
            let length = pm.blockLength(pi, offset)
            if pm.receiveBlock(pi, offset, data.substr(offset, offset + length - 1), sample = false):
              complete = true
        data = ""
        progress = pm.downloaded > before
        if complete:
          if client.streamHistory.starts.len > 0: client.finishStreamPiece(pi, epochTime())
          if client.playback.window.automatic and client.playback.first == pi:
            client.advanceStreamPriority()
          if client.disk != nil:
            let committed = client.queueDiskPiece(pi, "", web = true)
            locked = false
            unlock(client.mtx)
            await committed
            await lock(client.mtx)
            locked = true
          else:
            await client.commitPiece(pi, "")
          if generation == client.storageGeneration and pm.pieces[pi].state != psVerified:
            failure = "piece verification or storage failed"
            progress = false
      else:
        for offset in offsets: pm.cancelBlockRequest(pi, offset, web = true)
        # A failed HTTP reservation can be the only remaining work.
        if client.state == csDownloading: client.refillPeerQueues()
      if client.state == csDownloading: client.resumePartialWaiters()
      if not keepAlive or not progress or not client.stillWanted(pi, generation) or
          not client.needsBlocks or not client.webSeedConn.canReuse():
        client.closeWebSeed()
      if failure.len > 0 and not client.webSeedInterrupted and
          client.state notin {csStopping, csStopped}:
        ws.recordFailure(failure, retryAfter)
        inc client.webSeedFailures
      elif progress:
        ws.recordSuccess()
      else:
        ws.state = wssIdle
  finally:
    client.disk.refundCredit(true)
    if locked: unlock(client.mtx)
  return progress

proc webSeedLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## One reserved piece at a time, with the mutex released for HTTP I/O.
  if client.metadataExchange != nil and client.metainfo.urlList.len > 0:
    # The file base and private flag must come from verified metadata.
    await client.routesKnown
  if client.webSeeds.len == 0: return
  client.webSeedWake = newAsyncEvent()
  while client.state in {csDownloading, csSeeding}:
    client.webSeedWake.clear()
    var downloadedAny = false
    var waitMs = 5000
    for ws in client.webSeeds:
      if client.config.canUseSeed(ws) and client.state == csDownloading:
        if ws.retryDelayMs() == 0:
          let progress = await client.downloadWebPiece(ws, keepAlive = true)
          if progress: downloadedAny = true
        let delay = ws.retryDelayMs()
        if delay > 0: waitMs = min(waitMs, delay)
    if not downloadedAny:
      await lock(client.mtx)
      if client.webSeedPiece == 0: client.closeWebSeed()
      let idle = client.discoveryStandby or client.state == csSeeding or
        (client.pieceMgr != nil and not client.needsBlocks)
      unlock(client.mtx)
      if client.state notin {csDownloading, csSeeding}: return
      if idle:
        # A failed candidate, selection change or recheck wakes this worker.
        await client.webSeedWake.wait()
      elif not client.webSeedWake.isSet():
        await client.sleepOrStop(waitMs)

var
  LsdJoinGroup {.importc: "IP_ADD_MEMBERSHIP", header: "<netinet/in.h>".}: cint
  LsdSetInterface {.importc: "IP_MULTICAST_IF", header: "<netinet/in.h>".}: cint
  LsdSetTtl {.importc: "IP_MULTICAST_TTL", header: "<netinet/in.h>".}: cint

type
  LsdMembership {.importc: "struct ip_mreq", header: "<netinet/in.h>".} = object
    imr_multiaddr, imr_interface: InAddr

proc openLsdSocket(port: int, interfaceIp: string): UdpSocket =
  # Multicast listeners on macOS need SO_REUSEPORT before the bind. Closing
  # the descriptor also releases the kernel's multicast group membership.
  if port notin 0 .. 65535: raise newException(ValueError, "invalid LSD port")
  var membership: LsdMembership
  if inet_pton(AF_INET.cint, LsdMulticastAddr.cstring, addr membership.imr_multiaddr) != 1 or
     inet_pton(AF_INET.cint, interfaceIp.cstring, addr membership.imr_interface) != 1:
    raise newException(ValueError, "invalid LSD IPv4 interface")
  let sock = newUdpSocket()
  try:
    sock.fd.setSockOptInt(SOL_SOCKET, SO_REUSEPORT, 1)
    sock.bindAddr("0.0.0.0", port)
    let ipLevel = toInt(IPPROTO_IP)
    if interfaceIp != "0.0.0.0" and
       setsockopt(sock.fd, ipLevel, LsdSetInterface, addr membership.imr_interface,
                  sizeof(InAddr).SockLen) != 0:
      raiseOSError(osLastError(), "cannot set LSD multicast interface")
    var ttl = if interfaceIp.startsWith("127."): 0'u8 else: 1'u8
    if setsockopt(sock.fd, ipLevel, LsdSetTtl, addr ttl, sizeof(ttl).SockLen) != 0:
      raiseOSError(osLastError(), "cannot set LSD multicast hop limit")
    if setsockopt(sock.fd, ipLevel, LsdJoinGroup, addr membership,
                  sizeof(membership).SockLen) != 0:
      raiseOSError(osLastError(), "cannot join LSD multicast group")
    result = sock
  except CatchableError:
    sock.close()
    raise

proc lsdReceiveActive(client: TorrentClient): bool {.inline.} =
  client.state in {csStarting, csDownloading, csSeeding} and client.config.enableLsd and
    not client.isPrivate and not client.config.route.constrained and
    not client.metadataProbe and not client.lsdInbox.isClosed

proc acceptsLsd(client: TorrentClient, ann: LsdAnnounce): bool {.inline.} =
  client.lsdReceiveActive and ann.port > 0 and
    (ann.infoHash == client.metainfo.info.infoHash or
     ann.infoHash == client.metainfo.info.alternateInfoHash) and
    (ann.cookie.len == 0 or ann.cookie != client.lsdCookie)

proc validLsdSource(ip: string, loopback: bool): bool =
  # Multicast arrives from a unicast source. Reject unspecified,
  # multicast and reserved ranges before they can consume a queue slot.
  let first = parseIpv4(ip)[0]
  first in 1'u8 .. 223'u8 and (not loopback or first == 127)

proc lsdLocalAddresses(interfaceIp: string): seq[string] =
  # Cache at socket setup. Same-port announcements can arrive in bursts,
  # and each getifaddrs() call enumerates all interfaces.
  if interfaceIp != "0.0.0.0": return @[interfaceIp]
  try:
    for binding in availableBindings():
      if not binding.address.isIpv6: result.add(binding.address)
  except RouteError:
    discard

proc localLsdEndpoint(client: TorrentClient, ip: string, port: uint16): bool =
  # Listening ports commonly match across machines. Only suppress a
  # matching port at one of our own addresses, including before NAT setup.
  if port != client.config.listenPort: return false
  if client.config.sharedLsd != nil: return ip in client.config.sharedLsd.localIps
  ip in client.lsdLocal

include "./private/lsd_service.nim.inc"

proc routeLsdDatagram*(dispatcher: LsdDispatcher, packet: RawDatagram): int =
  ## Route one BEP 14 datagram on the client's event loop. Returns the number
  ## of matching client inboxes that accepted it. A busy client can drain its
  ## own queue later without blocking discovery for other torrents.
  if dispatcher == nil or dispatcher.inbox.isClosed or dispatcher.socket.closed or
     packet.data.len == 0 or packet.data.len > MaxDiscoveryDatagram:
    return
  let sender = extractIpPort(packet.srcAddr, packet.addrLen)
  if not validLsdSource(sender.ip, dispatcher.loopback): return
  var delivered: seq[TorrentClient]
  for ann in decodeLsdAnnounce(packet.data):
    if ann.port == 0 or dispatcher.inbox.isClosed: return
    if ann.cookie == dispatcher.cookie: return
    var tc = dispatcher.byHash.getOrDefault(ann.infoHash)
    if tc == nil and dispatcher.lookup != nil: tc = dispatcher.lookup(ann.infoHash)
    if tc != nil and tc.config.sharedLsdSock == dispatcher.socket and tc.acceptsLsd(ann) and
        not tc.peerIpBlocked(sender.ip) and tc notin delivered:
      if tc.lsdInbox.pushDatagram(packet.data.toOpenArrayByte(0, packet.data.high),
                                  packet.srcAddr, packet.addrLen):
        delivered.add(tc)
        inc result

proc routeLsdBatch(dispatcher: LsdDispatcher) =
  for packet in dispatcher.inbox.drainDatagrams():
    try:
      discard dispatcher.routeLsdDatagram(packet)
    except CatchableError as err:
      btDebug "[LSD] lookup failed: ", err.msg

proc lsdDispatchLoop(dispatcher: LsdDispatcher): CpsVoidFuture {.cps.} =
  while not dispatcher.inbox.isClosed:
    await dispatcher.inbox.ready.wait()
    if dispatcher.inbox.isClosed: break
    dispatcher.routeLsdBatch()
    if dispatcher.inbox.ready.isSet: await cpsYield()
  dispatcher.lookup = nil

proc close*(dispatcher: LsdDispatcher) =
  ## Stop shared local discovery and release multicast membership. Call on
  ## the owning event loop after stopping the clients that use this socket.
  if dispatcher == nil or dispatcher.inbox.isClosed: return
  dispatcher.inbox.closeInbox()
  dispatcher.byHash.clear()
  dispatcher.wakeLsd()
  dispatcher.socket.close()

proc join*(dispatcher: LsdDispatcher): CpsVoidFuture =
  ## Join the receive and announcement workers after closing the dispatcher.
  if dispatcher == nil: return completedVoidFuture()
  waitAll(dispatcher.worker, dispatcher.announcer)

proc newLsdDispatcher*(lookup: LsdClientLookup, port = LsdPort,
                       interfaceIp = "0.0.0.0"): LsdDispatcher =
  ## Join the BEP 14 IPv4 multicast group and start a shared receiver.
  ## Use ClientConfig.sharedLsd for automatic hash registration and paced
  ## announcements. Pass nil for lookup when all clients use that API.
  ## A lookup callback supports legacy clients borrowing only sharedLsdSock.
  ## The default interface follows the OS multicast route. A loopback interface
  ## keeps test traffic on this host. Setup errors close the socket and raise.
  let dispatcher = LsdDispatcher(socket: openLsdSocket(port, interfaceIp), lookup: lookup,
    cookie: toHex(btRandU32(), 8), loopback: interfaceIp.startsWith("127."))
  dispatcher.inbox.initInbox(LsdDispatcherLimit)
  try:
    dispatcher.groupPort = dispatcher.socket.localPort()
    dispatcher.localIps = lsdLocalAddresses(interfaceIp)
    # Receive one extra byte so oversized datagrams are dropped, never parsed
    # as a valid truncated announcement. The reactor only copies into the inbox.
    dispatcher.socket.onRecvBorrowed(MaxDiscoveryDatagram + 1,
      proc(data: openArray[byte], srcAddr: Sockaddr_storage, addrLen: SockLen) =
        discard dispatcher.inbox.pushDatagram(data, srcAddr, addrLen)
    )
    dispatcher.worker = dispatcher.lsdDispatchLoop()
    dispatcher.announcer = dispatcher.lsdAnnounceLoop()
    result = dispatcher
  except CatchableError:
    dispatcher.close()
    raise

proc setupLsdSocket(client: TorrentClient, port = LsdPort,
                    interfaceIp = "0.0.0.0"): bool =
  if not client.lsdReceiveActive: return false
  if client.config.sharedLsd != nil:
    if not client.registerLsd(): return false
  elif client.lsdCookie.len == 0:
    client.lsdCookie = toHex(btRandU32(), 8)
  if client.config.sharedLsdSock != nil:
    if client.config.sharedLsdSock.closed:
      client.lsdLastError = "Shared LSD socket is closed"
      return false
    client.lsdSock = client.config.sharedLsdSock
    client.lsdLastError = ""
    return true
  try:
    client.lsdLoopback = interfaceIp.startsWith("127.")
    client.lsdLocal = lsdLocalAddresses(interfaceIp)
    client.lsdSock = openLsdSocket(port, interfaceIp)
    client.lsdSock.onRecvBorrowed(MaxDiscoveryDatagram + 1,
      proc(data: openArray[byte], srcAddr: Sockaddr_storage, addrLen: SockLen) =
        discard client.lsdInbox.pushDatagram(data, srcAddr, addrLen)
    )
    client.lsdLastError = ""
    return true
  except CatchableError as err:
    client.lsdLastError = err.msg
    if client.lsdSock != nil:
      client.lsdSock.close()
      client.lsdSock = nil
    return false

proc processLsdBatch(client: TorrentClient, batch: openArray[RawDatagram]) =
  for item in batch:
    if not client.lsdReceiveActive: return
    try:
      let sender = extractIpPort(item.srcAddr, item.addrLen)
      if not validLsdSource(sender.ip, client.lsdLoopback) or client.peerIpBlocked(sender.ip): continue
      for ann in decodeLsdAnnounce(item.data):
        if client.acceptsLsd(ann):
          if not client.localLsdEndpoint(sender.ip, ann.port) and
              client.queuePeerIfNeeded(sender.ip, ann.port, srcLsd,
              swarm = client.swarmFor(ann.infoHash)):
            client.lsdPeersDiscovered += 1
    except CatchableError:
      discard

proc lsdRecvDrainLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## One bounded batch under the mutex, then yield if more packets arrived.
  while client.lsdReceiveActive:
    await client.lsdInbox.ready.wait()
    if not client.lsdReceiveActive: break
    await lock(client.mtx)
    try:
      if client.lsdReceiveActive:
        client.processLsdBatch(client.lsdInbox.drainDatagrams())
    finally:
      unlock(client.mtx)
    if client.lsdInbox.ready.isSet: await cpsYield()

proc announceLsd(client: TorrentClient, port = LsdPort) =
  if not client.lsdMaySend: return
  if client.lsdSock == nil or client.lsdSock.closed:
    client.lsdLastError = "LSD socket is closed"
    return
  if client.config.sharedLsd != nil:
    if client.registerLsd(): client.config.sharedLsd.wakeLsd()
    return
  let now = lsdNow()
  if now < client.lsdDue: return
  var problem = ""
  try:
    let data = encodeLsdAnnounce(client.swarmHash(srPrimary), client.config.listenPort,
                                 client.lsdCookie, client.swarmHash(srAlternate))
    if not client.lsdSock.trySendToAddr(data, LsdMulticastAddr, port):
      problem = "LSD send buffer is full"
  except CatchableError as err:
    problem = err.msg
  client.lsdResult(now, problem)

proc lsdLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## BEP 14: Local Service Discovery loop.
  while client.lsdReceiveActive:
    if client.lsdSock == nil or client.lsdSock.closed:
      if not client.setupLsdSocket():
        # A missing route during startup must not permanently seal the
        # inbox. Never substitute a different interface for a shared one.
        if client.config.sharedLsd != nil or client.config.sharedLsdSock != nil: return
        client.lsdResult(lsdNow(), client.lsdLastError)
        await client.sleepOrStop(client.lsdRetryMs)
        continue
    client.announceLsd()
    if client.config.sharedLsd != nil: return
    if client.metadataExchange != nil and client.routesKnown != nil and not client.routesKnown.finished:
      # Resolution also wakes on stop. A failed initial send after metadata
      # must retry on its own short deadline, not the next periodic tick.
      await client.routesKnown
      continue
    let remaining = client.lsdDue - lsdNow()
    let delay = if remaining > 0: int(remaining) else: LsdAnnounceInterval * 1000
    await client.sleepOrStop(delay)
  client.releaseLsdSocket()

proc pexFlagsFor(client: TorrentClient, peer: PeerConn): uint8 =
  if peer == nil: return
  # Advertise the remote peer's preferences and inventory independently
  # of our encryption policy and whether we are evicting other seeds.
  if peer.extensions.prefersEncryption:
    result = result or uint8(pexEncryption)
  if peer.peerUploadOnly or client.peerIsSeed(peer):
    result = result or uint8(pexSeedOnly)
  if peer.transport == ptUtp or peer.pexHasUtp:
    result = result or uint8(pexUtp)
  if client.holepunchEnabled and peer.extensions.supportsExtension(UtHolepunchName):
    result = result or uint8(pexHolepunch)
  if not peer.inbound: result = result or uint8(pexOutgoing)

proc pexBuildFlags(client: TorrentClient, peers: seq[CompactPeer]): seq[uint8] =
  ## Build BEP 11 added.f flags for an explicit list of advertised endpoints.
  for address in peers:
    result.add(client.pexFlagsFor(client.findConnectedPeerByEndpoint(address.ip, address.port)))

type PexUpdate = object
  message: PexMessage
  payload: string
  more: bool

proc pexUpdateFor(previous, current: PexHistory): PexUpdate =
  # Prioritize withdrawals. An expired endpoint left in the receiver's
  # relay list sends needless rendezvous requests to a disconnected peer.
  var remaining = MaxPexPeers
  if previous.roster != nil:
    for address in previous.roster.entries.keys:
      if address == previous.excluded or address == current.excluded or
          address in current.roster.entries: continue
      if remaining == 0:
        result.more = true
        break
      if isIpv6(address.ip): result.message.dropped6.add(address)
      else: result.message.dropped.add(address)
      dec remaining
  for address, flags in current.roster.entries:
    if address == current.excluded: continue
    if previous.roster != nil and address != previous.excluded and
        address in previous.roster.entries and previous.roster.entries[address] == flags:
      continue
    if remaining == 0:
      result.more = true
      break
    if isIpv6(address.ip):
      result.message.added6.add(address)
      result.message.added6Flags.add(flags)
    else:
      result.message.added.add(address)
      result.message.addedFlags.add(flags)
    dec remaining
  if remaining < MaxPexPeers:
    let msg = addr result.message
    result.payload = encodePexMessage(msg.added, msg.addedFlags, msg.dropped,
                                     msg.added6, msg.added6Flags, msg.dropped6)

proc partialPex(previous, current: PexHistory, msg: PexMessage): PexHistory =
  # Keep exactly the changes that fitted in this message. The next
  # interval can then reconcile a newer swarm against this partial view.
  result = PexHistory(roster: PexRoster(swarm: current.roster.swarm), excluded: current.excluded)
  if previous.roster != nil:
    result.roster.entries = previous.roster.entries
    result.roster.entries.del(previous.excluded)
  for address in msg.dropped: result.roster.entries.del(address)
  for address in msg.dropped6: result.roster.entries.del(address)
  for i, address in msg.added: result.roster.entries[address] = msg.addedFlags[i]
  for i, address in msg.added6: result.roster.entries[address] = msg.added6Flags[i]

proc withoutRecipient(update: PexUpdate, own: CompactPeer): string =
  # In a shared batch this recipient is still in the current roster. Only
  # the additions can contain its endpoint. Keep flag bytes aligned.
  if own.port == 0: return update.payload
  let ipv6 = isIpv6(own.ip)
  let index = if ipv6: update.message.added6.find(own) else: update.message.added.find(own)
  if index < 0: return update.payload
  var msg = update.message
  if ipv6:
    msg.added6.delete(index)
    msg.added6Flags.delete(index)
  else:
    msg.added.delete(index)
    msg.addedFlags.delete(index)
  if msg.added.len + msg.added6.len + msg.dropped.len + msg.dropped6.len > 0:
    result = encodePexMessage(msg.added, msg.addedFlags, msg.dropped,
                              msg.added6, msg.added6Flags, msg.dropped6)

type PexRound = object
  now, next: MonoTime
  fixedClock: bool

proc sendSwarmPex(client: TorrentClient, swarm: SwarmRoute, round: var PexRound) =
  let previous = client.lastPex[swarm]
  var current = PexRoster(swarm: swarm)
  var recipients: seq[PeerConn]
  for peer in client.activePeers:
    # A transport can be active while pekConnected is still queued.
    # Let that event enqueue the initial availability message first.
    if not peer.wasConnected or peer.transport == ptWebRtc or
        client.swarmFor(peer.infoHash) != swarm: continue
    let port = peer.holepunchPort
    if port != 0 and peer.ip != "incoming":
      current.entries[(peer.ip, port)] = client.pexFlagsFor(peer)
    if peer.peerSupportsExtensions and peer.extensions.remoteId(UtPexName) != 0:
      let due = client.sentPex.getOrDefault(peer.cachedAddr).nextSend
      if due > round.now:
        round.next = min(round.next, due)
      else:
        recipients.add(peer)
    elif peer.cachedAddr in client.sentPex:
      client.sentPex[peer.cachedAddr].roster = nil

  if previous != nil and current.entries == previous.entries: current = previous
  client.lastPex[swarm] = current
  # Consecutive recipients with the same baseline share one delta and one
  # partial roster. This keeps initial catch-up linear in a large swarm.
  var baseline, next: PexRoster
  var common: PexUpdate
  for peer in recipients:
    let own: CompactPeer = (peer.ip, peer.holepunchPort)
    var before = client.sentPex.getOrDefault(peer.cachedAddr)
    if before.roster != nil and before.roster.swarm != swarm: before.roster = nil
    if before.roster == current and before.excluded == own: continue
    var after = PexHistory(roster: current, excluded: own)
    var payload: string
    if recipients.len == 1 or (before.roster != nil and before.excluded != own):
      # On a port change the old, hidden endpoint must not appear in drops.
      let update = pexUpdateFor(before, after)
      payload = update.payload
      if update.more: after = partialPex(before, after, update.message)
    else:
      if next == nil or before.roster != baseline:
        baseline = before.roster
        let prior = PexHistory(roster: baseline)
        let full = PexHistory(roster: current)
        common = pexUpdateFor(prior, full)
        next = if common.more: partialPex(prior, full, common.message).roster else: current
      payload = common.withoutRecipient(own)
      after.roster = next
    after.nextSend = before.nextSend
    if payload.len > 0:
      if not peer.commands.trySend(
          extendedMsg(peer.extensions.remoteId(UtPexName), move payload)):
        if not peer.commands.isClosed:
          round.next = min(round.next, round.now + initDuration(seconds = 1))
        continue
      let sent = if round.fixedClock: round.now else: getMonoTime()
      after.nextSend = sent + initDuration(milliseconds = PexIntervalMs)
    client.sentPex[peer.cachedAddr] = after

proc runPexUpdate(client: TorrentClient, now = MonoTime()): int {.discardable.} =
  # Peer exchange carries no hash. Only advertise endpoints belonging to
  # the swarm negotiated by this recipient. Wait for magnet metadata to
  # confirm both the public status and the swarm identities before sharing.
  if client.isPrivate or not client.config.enablePex or client.metadataWindow != nil:
    return PexIntervalMs
  var round = PexRound(now: now, fixedClock: now != MonoTime())
  if not round.fixedClock: round.now = getMonoTime()
  round.next = round.now + initDuration(milliseconds = PexIntervalMs)
  client.sendSwarmPex(srPrimary, round)
  if client.hasAlternate: client.sendSwarmPex(srAlternate, round)
  # Do not postpone a pending update when other peers keep connecting.
  result = max(1, (round.next - round.now).inMilliseconds.int)

const PexBatchMs = 200

proc pexLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Batch connection and negotiation events, including the first contact
  ## for a previously isolated peer. Keep just one timer per torrent.
  while client.state in {csDownloading, csSeeding} and
      not client.isPrivate and client.config.enablePex:
    await client.sleepOrStop(PexBatchMs)
    if client.stopSignal.finished: return
    var delay: int
    let wake = newCpsVoidFuture()
    wake.ensureShared()
    await lock(client.mtx)
    try:
      if client.state in {csDownloading, csSeeding} and
          not client.isPrivate and client.config.enablePex:
        delay = client.runPexUpdate()
        client.pexWake = wake
      else:
        delay = 0
    finally:
      unlock(client.mtx)
    if delay == 0: return
    await waitAllOrSignal([wake], delay, client.stopSignal)

const
  HolepunchIntervalMs = 5000

proc scheduleHolepunches(client: TorrentClient, now: float) =
  # One fresh, non-suspending pass under the client mutex. The ordinary
  # direct-dial cooldown must not postpone a relay-assisted connection.
  if not client.holepunchEnabled or not client.config.enablePex or
      client.state notin {csDownloading, csSeeding} or
      client.utpMgr == nil or client.utpMgr.closed or not client.hasPeerSlot:
    return
  client.refreshRendezvous(now)
  var slots = min(MaxCandidatesPerCycle, client.freePeerSlots) - client.rendezvousSlots.len
  if slots <= 0: return
  # A CONNECT cannot start a second dial to an occupied IP. Index the
  # live and half-open peers once instead of rescanning for each hint.
  var ips: CountTable[string]
  var indexed = false
  for key in client.hp.relayTargets:
    # Only negotiated relays advertising bit 0x08 populate this index.
    if key in client.peers or key in client.pendingPeerKeys or not client.hp.hasRelay(key) or
        client.hp.isInFlight(key) or client.hp.isBackedOff(key, now):
      continue
    let ip = peerIpFromKey(key)
    let port = peerPortFromKey(key)
    if not indexed:
      # Use the same canonical IP as addPeer, including expanded IPv6.
      for activeKey in client.peerKeysCached: ips.inc(peerIpFromKey(activeKey))
      for slot in client.rendezvousSlots: ips.inc(slot.ip)
      indexed = true
    if port == 0 or not client.supportsPeerFamily(ip) or
        client.peerIpBlocked(ip) or ptUtp in client.ownTransports(ip, port) or
        client.deferKnownSeed(key, now) or
        ips[ip] >= MaxPerIp:
      continue
    var selected: string
    for relayKey in client.hp.relaysFor(key, now):
      let relay = client.peers.getOrDefault(relayKey)
      if relay != nil and validRelayEndpoint(ip, port, relay) and
          client.askRelay(relay, key, ip, port, now):
        selected = relayKey
        break
    if selected.len > 0:
      let via: RelayRef = (selected, client.peers[selected].connGeneration)
      client.hp.recordAttempt(key, selected, now, via.generation, client.peers[selected].infoHash)
      client.rendezvousSlots.add((key, ip, via, now, false))
      client.recordPeer(key, "Requested holepunch", 0, selected, phase = "Advertised by relay via PEX")
      ips.inc(ip)
      dec slots
      if slots == 0: break

proc holepunchLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Request relay rendezvous for eligible PEX candidates.
  if not client.holepunchEnabled or client.utpMgr == nil: return
  var cleanupCounter = 0
  while client.state in {csDownloading, csSeeding} and client.holepunchEnabled:
    await client.sleepOrStop(HolepunchIntervalMs)
    await lock(client.mtx)
    try:
      inc cleanupCounter
      if cleanupCounter >= 12:
        cleanupCounter = 0
        client.hp.cleanupExpired()
      client.scheduleHolepunches(epochTime())
    finally:
      unlock(client.mtx)

const
  EvictionIntervalMs = 30000        ## Seeder eviction check interval (30s)
  SeederGracePeriodSec = 120.0      ## Minimum time before a seeder can be evicted (PEX exchange)
  InactiveDownloaderSec = 300.0     ## Allow partial peers time to request or swap pieces

proc evictIdleSeeders(client: TorrentClient, now: float): int =
  # Fill free slots first. An outstanding dial or close can free a slot
  # without any intervention. Retry at the next normal eviction interval.
  let limit = client.config.maxPeers
  if client.state != csSeeding or limit <= 0 or client.connectedPeerCount != limit or
      client.halfOpenCount != 0 or client.pendingPeers.len == 0 or
      (client.lastSeedRotation > 0 and now - client.lastSeedRotation < EvictionIntervalMs.float / 1000):
    return
  client.refreshRendezvous(now)
  if client.rendezvousSlots.len > 0: return
  let favorPex = client.config.enablePex and not client.isPrivate
  var contacts: array[SwarmRoute, int]
  var active, totalPex: int
  var onIp: Table[string, int]
  var eligible: seq[PeerConn]
  for peer in client.activePeers:
    if not peer.wasConnected or peer.commands.isClosed or peer.slotRotated or peer.slotDraining: return
    inc active
    inc onIp.mgetOrPut(peer.ip, 0)
    if favorPex and peer.usablePex:
      inc contacts[client.swarmFor(peer.infoHash)]
      inc totalPex
    if peer.markedSeedAt > 0 and not peer.peerUploadOnly and not client.peerIsSeed(peer):
      client.clearSeedMark(peer)
      continue
    if peer.markedSeedAt > 0:
      if now - peer.markedSeedAt < SeederGracePeriodSec: continue
    elif not peer.availabilityKnown or now - peer.transportStartedAt < InactiveDownloaderSec:
      continue
    if peer.source == srcManual or peer.peerInterested or peer.pendingRequests > 0 or
        peer.localReadPaused or peer.uploadRetrySize > 0 or peer.usefulPex(now) or
        peer.cachedAddr in client.utpReconnectInProgress or
        now - peer.lastSentBlockAt < SeederGracePeriodSec or client.servingPeer(peer, now):
      continue
    eligible.add(peer)
  if active != limit or eligible.len == 0: return
  let options = client.rotationOptions(now, onIp)
  var victim: PeerConn
  var best = high(int)
  for peer in eligible:
    if not options.any and peer.ip notin options.sameIp: continue
    var rank = if peer.markedSeedAt > 0: 0 else: 2
    if favorPex and peer.usablePex:
      # Prefer two independent contacts on each hybrid route, even with
      # trackers. A very small pool still needs a slot to find a downloader.
      let count = contacts[client.swarmFor(peer.infoHash)]
      if count <= SeedPexTarget and (totalPex < limit or (count == 1 and totalPex > 1)):
        continue
      rank += (if count > SeedPexTarget: 1 else: 4)
    if rank < best or (rank == best and peer.transportStartedAt < victim.transportStartedAt):
      best = rank
      victim = peer
  if victim == nil: return
  if victim.markedSeedAt > 0:
    client.rememberRetiredSeed(victim, now)
  else:
    client.failedOn(client.swarmFor(victim.infoHash))[victim.cachedAddr] = now
  client.lastSeedRotation = now
  victim.slotRotated = true
  if victim.closeReason.len == 0: victim.closeReason = "Made room for another peer"
  victim.retirePeer()
  return 1

proc seederEvictionLoop(client: TorrentClient): CpsVoidFuture {.cps.} =
  ## Free idle seeder slots after allowing time for PEX.
  while client.state in {csDownloading, csSeeding}:
    await client.sleepOrStop(EvictionIntervalMs)
    if client.stopSignal.finished: return
    await lock(client.mtx)
    try:
      discard client.evictIdleSeeders(epochTime())
    finally:
      unlock(client.mtx)

proc mappingAllowed(client: TorrentClient): bool =
  if client.state notin {csDownloading, csSeeding} or client.natMgr == nil:
    return false
  when declared(isShuttingDown):
    if client.natMgr.isShuttingDown: return false
  client.natMgr.protocol != npNone

proc mapPorts(client: TorrentClient, discovery: CpsVoidFuture): CpsVoidFuture {.cps.} =
  # Standalone clients own their gateway. Never delay peer discovery or
  # launch the next mapping after a stop during an earlier gateway request.
  try:
    await discovery
  except CatchableError:
    return
  if not client.mappingAllowed: return
  if client.listener != nil:
    try:
      let port = client.config.listenPort
      discard await addMapping(client.natMgr, mpTcp, port, port, 7200)
    except CatchableError:
      discard
  if client.mappingAllowed and client.utpMgr != nil:
    try:
      # Use the same external port even when UDP needed a different bind.
      discard await addMapping(client.natMgr, mpUdp, client.utpMgr.port.uint16,
                               client.publicListenPort(), 7200)
    except CatchableError:
      discard
  if client.mappingAllowed and client.natMgr.mappings.len > 0:
    discard startRenewal(client.natMgr)

include "./private/magnet_session.nim.inc"

proc prepareSession(client: TorrentClient): CpsVoidFuture {.cps.} =
  if client.state != csStarting: return
  if client.magnetSource != nil:
    await client.resolveExactSources()
    if client.state != csStarting: return
  # Do not lose the only announcement for five minutes while verifying
  # storage. Packets wait in this client's bounded inbox until activation.
  if client.config.sharedLsd != nil: discard client.registerLsd()
  if client.config.metadataOnly and (client.pieceMgr != nil or
      (client.metadataExchange == nil and client.rawInfoDict.len > 0)):
    discard client.events.trySend(ClientEvent(kind: cekStarted))
    discard client.events.trySend(ClientEvent(kind: cekMetadataReady))
    client.stop()
    return
  # Set up storage (skip for magnet links — no metadata yet)
  if client.pieceMgr != nil:
    await lock(client.mtx)
    try:
      if client.state == csStarting:
        let verified = await client.scanStorage(initialize = true)
        if client.state == csStarting:
          client.restoreVerifiedPieces(verified)
    finally:
      unlock(client.mtx)

  if client.state != csStarting: return
  client.state = if client.pieceMgr != nil and client.pieceMgr.isComplete:
                   csSeeding
                 else:
                   csDownloading
  await client.events.send(ClientEvent(kind: cekStarted))
  if client.state == csStopping or client.metadataProbe: return

  # Start listener for incoming connections.
  # Use shared listener if provided, otherwise create own.
  # Try dual-stack IPv6 first (accepts both IPv4 and IPv6), fall back to IPv4.
  var listenerError: string = ""
  if client.config.disableIncomingPeers or client.config.route.isProxied:
    client.listener = nil
  elif client.config.sharedListener != nil:
    client.listener = client.config.sharedListener
  elif client.config.route.isBound:
    client.listener = client.config.route.openRouteListener(client.config.listenPort.int)
  else:
    try:
      client.listener = tcpListen("::", client.config.listenPort.int,
                                  domain = AF_INET6, dualStack = true)
    except CatchableError:
      try:
        client.listener = tcpListen("0.0.0.0", client.config.listenPort.int)
      except CatchableError:
        try:
          client.listener = tcpListen("0.0.0.0", 0)
        except CatchableError as e:
          listenerError = e.msg
  if listenerError.len > 0:
    await client.events.send(ClientEvent(kind: cekError,
      errMsg: "Failed to create TCP listener: " & listenerError))
  # Update config to reflect the actual bound port (important for tracker/DHT)
  if client.listener != nil:
    let actualPort = client.listener.localPort()
    if actualPort > 0:
      client.config.listenPort = actualPort.uint16

  # Start uTP manager for BEP 29 transport.
  # Use shared manager if provided, otherwise create own.
  # Try dual-stack IPv6 first, fall back to IPv4.
  var utpError: string = ""
  if client.config.enableUtp:
    if client.config.sharedUtpMgr != nil:
      client.utpMgr = client.config.sharedUtpMgr
    elif client.config.route.isBound:
      client.utpMgr = newUtpManager(client.config.listenPort.int, route = client.config.route)
      client.utpMgr.start()
    else:
      try:
        client.utpMgr = newUtpManager(client.config.listenPort.int, AF_INET6)
        client.utpMgr.start()
      except CatchableError:
        try:
          client.utpMgr = newUtpManager(client.config.listenPort.int)
          client.utpMgr.start()
        except CatchableError:
          try:
            client.utpMgr = newUtpManager(0)
            client.utpMgr.start()
          except CatchableError as e:
            utpError = e.msg
  else:
    client.utpMgr = nil
  if client.config.disableIncomingPeers:
    # A missing shared listener must never trigger a private TCP bind. The
    # UDP endpoint may have fallen back to a port chosen by the OS.
    client.config.listenPort = if client.utpMgr == nil: 0'u16 else: client.utpMgr.port.uint16
    if client.config.sharedUtpMgr == nil and client.utpMgr != nil:
      client.utpMgr.setIncomingPeersEnabled(false)
  if utpError.len > 0:
    client.config.enableHolepunch = false
    client.localExtensions.unregisterExtension(UtHolepunchName)
    await client.events.send(ClientEvent(kind: cekError,
      errMsg: "Failed to create uTP manager: " & utpError))

  if client.state == csStopping: return
  # Set up NAT port forwarding (best-effort, non-blocking).
  # Use shared NAT manager if provided (e.g. from GUI bridge), else create own.
  if client.config.route.constrained:
    client.natMgr = nil
  elif client.config.sharedNatMgr != nil:
    client.natMgr = client.config.sharedNatMgr
  elif client.natMgr == nil:
    try:
      client.natMgr = newNatManager()
      client.natDiscovery = client.mapPorts(discover(client.natMgr))
    except CatchableError:
      discard

  if client.state != csStopping:
    client.refreshSecureDhtIdentity()

include "./private/magnet_peers.nim.inc"

proc startWorkers(client: TorrentClient): seq[CpsVoidFuture] =
  client.dhtWorker = client.dhtLoop()
  if client.metadataProbe:
    return @[requestRefreshLoop(client), connectLoop(client)]
  result = client.startMagnetPeers()
  result.add([trackerScrapeLoop(client), progressLoop(client),
    requestRefreshLoop(client), connectLoop(client),
    acceptLoop(client), utpAcceptLoop(client), unchokeLoop(client),
    webSeedLoop(client), lsdLoop(client), lsdRecvDrainLoop(client), pexLoop(client),
    holepunchLoop(client), seederEvictionLoop(client)])

proc checkpointStorage(client: TorrentClient): CpsVoidFuture =
  # Capture the committed bitfield on the executor. The worker never reads
  # live scheduler state and the destination stays reserved until it returns.
  let storage = client.storageMgr
  let verified = client.pieceMgr.generateBitfield()
  if currentRuntime().runtimeFlavor == rfMultiThread:
    try:
      return spawnBlocking(proc() {.gcsafe.} = storage.closeWithResume(verified))
    except CatchableError:
      return completedVoidFuture()
  storage.closeWithResume(verified)
  completedVoidFuture()

proc retireTransferWriters(client: TorrentClient) =
  # A stopped client no longer processes disconnect events. Close active
  # web seeds, handshakes and peer streams and detach their wire counters.
  client.invalidateTransfers()
  for key in client.peerKeysCached:
    let p = client.peers.getOrDefault(key)
    if p != nil: p.retirePeer()
  client.peers.clear()
  when defined(cpsWebTorrent): client.webHandshakes.clear()
  client.peerKeysCached.setLen(0)
  client.connectedPeerCount = 0
  client.halfOpenCount = 0

proc releaseTransfers(client: TorrentClient, retired = false) =
  if not retired: client.retireTransferWriters()
  if client.pieceMgr != nil: client.pieceMgr.discardUnfinished()
  client.metadataWindow = nil
  client.metadataExchange = nil
  client.layerExchange = nil
  reset(client.peerHints)
  reset(client.excludedHistory)
  client.historyDirty = false
  client.seedClaims.clear()
  client.seedOffered.setLen(0)
  client.sharePiece = 0
  reset(client.lastPex)
  client.sentPex.clear()
  client.pexWake = nil
  client.pendingPeers.clear()
  client.pendingPeerKeys.clear()
  client.otherPeerRoutes.clear()
  client.rendezvousSlots.setLen(0)
  if client.storageMgr != nil: client.storageMgr.closeFiles()
  client.releaseDestination()

proc releaseNetwork(client: TorrentClient) =
  # Only close resources we own (not shared ones)
  if client.listener != nil and client.config.sharedListener == nil:
    client.listener.close()
  if client.utpMgr != nil and client.config.sharedUtpMgr == nil:
    client.utpMgr.close()
  client.releaseLsdSocket()
  # Cancel any remaining pending DHT queries to avoid dangling futures
  client.dhtCleanup()
  client.lsdInbox.closeInbox()
  # Clear reconnect state tables to prevent orphaned entries
  client.utpReconnectCooldown.clear()
  client.utpReconnectState.clear()
  client.utpReconnectInProgress.clear()
  client.pexPeerFlags.clear()
  client.pexReports.clear()
  client.pexTargets.clear()
  client.hp.clearPending()

proc finishAnnouncements(client: TorrentClient, started: bool,
                         pending: CpsVoidFuture = nil): CpsVoidFuture {.cps.} =
  # A quit may already have started the final requests beside checkpoint I/O.
  if pending != nil:
    await waitAll(pending)
  elif started:
    await client.stopTrackers(client.stopParams())

  # Clean up NAT port mappings (only if we own it, not shared)
  if client.natMgr != nil and client.config.sharedNatMgr == nil:
    try:
      await shutdown(client.natMgr)
    except CatchableError:
      discard
    let task = client.natDiscovery
    if task != nil and not task.finished:
      # Current runtimes wake pending gateway requests during shutdown.
      # Bound the wait for older runtimes with uninterruptible probes.
      await waitAllOrTimeout([task], 1000)
      if not task.finished: task.cancel()
    client.natDiscovery = nil

proc runSession(client: TorrentClient): CpsVoidFuture {.cps.} =
  # Route setup errors and failures in the event consumer through the same
  # teardown path. The GUI consumes events, API callers also get the error.
  var failure: ref CatchableError = nil
  var workers: seq[CpsVoidFuture] = @[]
  var announcements: CpsVoidFuture = nil
  var verifier: CpsVoidFuture = nil
  try:
    await client.prepareSession()
    if client.state in {csDownloading, csSeeding} and client.peerHistoryEnabled():
      await client.restorePeerHistory()
    if client.state in {csDownloading, csSeeding}:
      if not client.metadataProbe: announcements = client.trackerLoop()
      workers = client.startWorkers()
      if client.config.enableOptimisticVerification and client.disk == nil:
        verifier = client.optimisticVerifyLoop()
      await eventLoop(client)
  except CatchableError as e:
    failure = e
    discard client.events.trySend(ClientEvent(kind: cekError, errMsg: e.msg))
  client.stop()
  # Join the per-route sessions before taking the stopped-event snapshot.
  # Other requests wake on stop, only an in-flight completion gets grace.
  if announcements != nil: await waitAll(announcements)
  # Let the DHT subscription retire its own transactions and return any
  # outstanding slot before the rest of the transfer graph is released.
  if client.dhtWorker != nil:
    await waitAll(client.dhtWorker)
    client.dhtWorker = nil
  # A background hash owns a detached buffer. Join it before closing files
  # or publishing the stopped snapshot, without starting any queued work.
  if verifier != nil:
    try:
      await verifier
    except CatchableError as e:
      if failure == nil: failure = e
  await client.drainDisk()
  var stoppedAnnounces: CpsVoidFuture
  # Wait for any in-flight scan before closing files. Cancelling lock
  # waiters first can strand the mutex when ownership is handed to them.
  await lock(client.mtx)
  try:
    let quitting = client.shutdownSignal.finished
    if quitting:
      # Disk completions are committed and the upload writers can no
      # longer change the final byte counts once their peers retire.
      # Let the tracker grace run during durable checkpoint and history
      # writes. Keep the destination reserved until all I/O has joined.
      client.retireTransferWriters()
      if announcements != nil:
        stoppedAnnounces = client.stopTrackers(client.stopParams())
    if client.config.resumeDir.len > 0 and client.initialCheckComplete and
        client.storageMgr != nil and client.pieceMgr != nil and
        failure == nil and client.storageFailure == nil:
      await waitAll(client.checkpointStorage())
    if client.peerHistoryEnabled(): await client.savePeerHistory()
    client.releaseTransfers(retired = quitting)
  finally:
    unlock(client.mtx)
  for worker in workers: worker.cancel()
  client.releaseNetwork()
  await client.finishAnnouncements(announcements != nil, stoppedAnnounces)
  client.markStopped()
  if client.storageFailure != nil: raise client.storageFailure
  if failure != nil:
    raise failure

proc start*(client: TorrentClient): CpsVoidFuture =
  ## Start once. The returned future resolves after cleanup. Cancelling
  ## the future requests a cooperative stop. Observe cekStopped for teardown.
  if client.state != csIdle: return completedVoidFuture()
  client.stopSignal.pinFutureRuntime()
  client.shutdownSignal.pinFutureRuntime()
  client.state = csStarting
  client.startTime = epochTime()
  let running = completionView(client.runSession())
  running.addCallback(proc() =
    if running.isCancelled: client.stop()
  )
  running
