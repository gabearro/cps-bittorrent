## BEP 55 reader, inbox and race adapter. Only memory streams are started.
include cps/bittorrent/client
from std/importutils import privateAccess

const
  RelayIp = "::1"
  RelayPort = 5901'u16
  TargetIp = "127.0.0.1"
  TargetPort = 5902'u16
  TargetKey = "127.0.0.1:5902"

type Fixture = object
  tc: TorrentClient
  relay, target: PeerConn
  control, incoming: BufferStream
  buffered: seq[PeerEvent]
  wire: ref int
  now: float

proc memoryPeer(input: BufferStream, wire: ref int = nil): AsyncStream =
  # The peer's outgoing bytes must never be fed back to its own reader.
  result = AsyncStream()
  result.readProc = proc(s: AsyncStream, size: int): CpsFuture[string] = input.read(size)
  result.writeProc = proc(s: AsyncStream, data: string): CpsVoidFuture =
    # The writer emits each extension in a separate length-prefixed frame.
    if wire != nil and data.len >= 6 and data[4].byte == msgExtended.byte:
      let frame = decodeMessage(data[4..^1])
      if frame.extId == 17:
        let hp = decodeHolepunchMsg(frame.extPayload)
        if hp.msgType == HpRendezvous and hp.ip == TargetIp and hp.port == TargetPort:
          inc wire[]
    completedVoidFuture()
  result.closeProc = proc(s: AsyncStream) = input.close()

proc consume(tc: TorrentClient, event: PeerEvent) =
  let task = tc.handlePeerEvent(event)
  runCps(task)
  task.read()

proc receive(tc: TorrentClient, kind: PeerEventKind): PeerEvent =
  result = runCps(withTimeout(tc.peerEvents.recv(), 1000))
  doAssert result.kind == kind, "Wanted " & $kind & " but received " & $result.kind

proc feed(input: BufferStream, data: string) =
  let task = input.write(data)
  runCps(task)
  task.read()

proc greet(f: Fixture, stream: BufferStream, id: byte) =
  var remote = f.tc.peerId
  remote[0] = remote[0] xor id
  stream.feed(encodeHandshake(f.tc.metainfo.info.infoHash, remote))
  f.tc.consume(f.tc.receive(pekHandshake))
  f.tc.consume(f.tc.receive(pekConnected))

proc extension(f: Fixture, id: int): PeerEvent =
  let frame = extendedMsg(ExtHandshakeId, "d1:md12:ut_holepunchi" & $id & "e6:ut_pexi9eee")
  f.control.feed(encodeMessage(frame))
  f.tc.receive(pekExtHandshake)

proc openRelay(f: var Fixture) =
  f.control = newBufferStream()
  f.tc.handleIncomingPeer(memoryPeer(f.control, f.wire), RelayIp, RelayPort, ptTcp)
  f.relay = f.tc.peers[peerKey(RelayIp, RelayPort)]
  f.greet(f.control, 1)
  f.tc.consume(f.extension(17))

proc fixture(): Fixture =
  var config = defaultConfig()
  config.enableHolepunch = true
  config.enableUtp = true
  config.enablePex = true
  config.enableDht = false
  config.enableLsd = false
  config.encryptionMode = emPreferPlaintext
  config.listenPort = 0
  config.maxPeers = 2
  let info = TorrentInfo(name: "sample", totalLength: 4, pieceLength: 4,
    files: @[FileEntry(path: "sample", length: 4)], pieces: repeat('x', 20))
  result.tc = newTorrentClient(TorrentMetainfo(info: info), config)
  result.tc.state = csDownloading
  result.tc.dhtEnabled = true
  result.tc.utpMgr = UtpManager()  # Capability marker. No socket or network loop.
  new(result.wire)
  result.openRelay()
  result.now = epochTime()

proc dial(f: var Fixture) =
  # Supply the direct transport's initial condition at raceIntroduction,
  # before the real engine would start a network operation.
  privateAccess(PeerConn)
  let tc = f.tc
  let p = newPeerConn(TargetIp, TargetPort, tc.metainfo.info.infoHash,
    tc.peerId, tc.peerEvents, tc.localExtensions)
  inc tc.nextConnGeneration
  p.connGeneration = tc.nextConnGeneration
  p.source = srcDht
  p.pendingDhtDial = true
  inc tc.dhtDials.attempts
  p.utpManager = tc.utpMgr
  p.pendingUtp = newCpsFuture[UtpStream]()
  tc.raceIntroduction(p, epochTime())
  tc.setPeer(p.cachedAddr, p)
  inc tc.halfOpenCount
  f.target = p

proc crossed(f: var Fixture) =
  privateAccess(PeerConn)
  if f.target != nil:
    f.target.yieldedUtp = true
    f.target.closeStream()
    f.tc.consume(PeerEvent(kind: pekDisconnected, peerAddr: TargetKey,
      connGeneration: f.target.connGeneration))
  f.incoming = newBufferStream()
  f.tc.handleIncomingPeer(memoryPeer(f.incoming), TargetIp, TargetPort, ptUtp,
    incomingSynAt = epochTime())
  f.target = f.tc.peers[TargetKey]

proc finish(f: var Fixture, transport: TransportKind) =
  privateAccess(PeerConn)
  if f.incoming != nil:
    f.greet(f.incoming, 2)
  else:
    let p = f.target
    p.pendingUtp = nil
    p.transport = transport
    p.state = psActive
    p.handshakeComplete = true
    p.handshakeAt = epochTime()
    f.tc.consume(PeerEvent(kind: pekConnected, peerAddr: TargetKey, connGeneration: p.connGeneration))

proc response(f: var Fixture, msg: HolepunchMsg) =
  # Each CONNECT trace already owns the target slot. Never ask addPeer to dial.
  if msg.msgType == HpConnect: doAssert TargetKey in f.tc.peers
  let id = f.tc.localExtensions.localId(UtHolepunchName)
  f.control.feed(encodeMessage(extendedMsg(id, encodeHolepunchMsg(msg))))
  f.buffered.add(f.tc.receive(pekExtMessage))

proc runTrace(trace: string): string =
  var f = fixture()
  let tc = f.tc
  defer: tc.releaseTransfers()
  for token in trace.splitWhitespace:
    if token.startsWith("later"):
      f.now += float(parseInt(token[5..^1]))
      continue
    case token
    of "ask":
      tc.processPexPeers(@[(TargetIp, TargetPort)], @[uint8(pexHolepunch)], f.relay.cachedAddr, f.now)
      tc.scheduleHolepunches(f.now)
    of "dht": f.dial()
    of "syn": f.crossed()
    of "tcp": f.finish(ptTcp)
    of "utp": f.finish(ptUtp)
    of "connect": f.response(connectMsg(TargetIp, TargetPort))
    of "decline": f.response(errorMsg(TargetIp, TargetPort, HpErrNotConnected))
    of "other": f.response(errorMsg(TargetIp, TargetPort + 1, HpErrNotConnected))
    of "eof":
      f.control.signalEof()
      f.buffered.add(tc.receive(pekDisconnected))
    of "withdraw": f.buffered.add(f.extension(0))
    of "drain":
      for msg in f.buffered: tc.consume(msg)
      f.buffered.setLen(0)
    of "reopen": f.openRelay()
    of "enable": tc.consume(f.extension(17))
    else: raise newException(ValueError, "Unknown event " & token)
  tc.refreshRendezvous(f.now)
  let e = tc.hp.exchange
  let live = tc.peers.getOrDefault(f.relay.cachedAddr)
  let credited = if live == nil: 0 else: live.relayedConnections
  result = "asked=" & $e.requests & " wire=" & $f.wire[] & " refused=" & $e.declines &
    " matched=" & $e.connects & " introduced=" & $tc.hp.successes &
    " credited=" & $credited & " direct=" & $e.directWins & " held=" & $tc.rendezvousSlots.len

discard getEventLoop()
for line in stdin.lines:
  echo runTrace(line)
