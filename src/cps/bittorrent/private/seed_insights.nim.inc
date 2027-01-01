## Live seeding signals. All routines run under the torrent lock. The
## snapshot contains no endpoints, raw bitfields, peer IDs or tracker data.
type SeedStats* = object
  ## observedCopies counts distinct live peer IDs explicitly advertising
  ## every piece. It excludes ourselves, absent IDs and unconfirmed cached
  ## availability. Peer reports cannot establish physical independence.
  sampled*, accepting*, diskPressure*, writerPressure*, usableWebSeed*: bool
  connected*, incoming*, connecting*, maxPeers*, knownPeers*, observedCopies*: int
  usefulPeers*, readyPeers*: int
  retryPeers*: int  ## Ready grants that have repeatedly timed out without delivering a block.
  interested*, waiting*, granted*, pending*, paced*, diskReads*, slotLimit*: int
  uploadLimit*: float
  recent*, scarce*, contribution*: int

const
  SeedReceiptSeconds* = 10.0  ## Last successful PIECE write per live receiver.
  SuggestionInterval = 30.0
  SuggestionScan = 128

proc scarcePiece(client: TorrentClient, index: int): bool {.inline.} =
  index >= 0 and index < client.availability.len and client.availability[index] <= 1

proc pendingReadPiece(client: TorrentClient, peer: PeerConn): int {.inline.} =
  result = -1
  if client.disk == nil or client.disk.uploads.len == 0: return
  let turn = client.disk.uploads.peers.getOrDefault(cast[pointer](peer))
  if turn == nil: return
  # Only an in-flight head can remain in the FIFO after cancellation.
  let first = ord(turn.value.peekFirst().cancelled)
  if turn.value.len > first: result = turn.value[first].index

proc servingScarce(client: TorrentClient, peer: PeerConn, sent: bool): bool =
  # Use an actual, accepted request before the last receipt. A remote
  # bitfield alone is no evidence that the peer wants a particular piece.
  let work = peer.uploadDemand
  if work.queued >= 0: return client.scarcePiece(work.queued)
  let read = client.pendingReadPiece(peer)
  if read >= 0: return client.scarcePiece(read)
  sent and client.scarcePiece(work.delivered)

proc usefulDownloadSource(p: PeerConn): bool {.inline.} =
  p.pendingRequests > 0 or (p.amInterested and p.interestCandidate > 0 and not p.slotDraining)

proc readyDownloadSource(client: TorrentClient, p: PeerConn): bool =
  # Standby deliberately gives every peer a request target of zero. Test
  # the remote authorization directly so a new allowed-fast grant can wake
  # that transfer without turning an unrelated piece into a ready source.
  if p.pendingRequests > 0: return true
  if not p.usefulDownloadSource or p.requestRetryAt > 0 or client.pieceMgr == nil or
      not p.uploadOpen:
    return false
  if not p.peerChoking: return true
  if p.allowedFastSet.len == 0: return false
  if client.config.shareMode:
    let pi = client.sharePiece - 1
    return pi >= 0 and pi < client.pieceMgr.totalPieces and pi.uint32 in p.allowedFastSet and
      client.isSelectedPiece(pi) and hasPiece(p.peerBitfield, pi) and
      client.pieceMgr.pieces[pi].state in {psPartial, psEmpty}
  client.allowedFastTarget(p, 1) > 0

proc suggestScarcePiece(client: TorrentClient, peer: PeerConn, now: float) =
  # BEP 6 suggestions are advisory. A recipient can ignore them or request
  # any other available piece. Never reveal a BEP 16 seed's hidden pieces.
  if client.state != csSeeding or client.pieceMgr == nil or
      not peer.peerSupportsFastExt or not peer.peerInterested or peer.amChoking or
      not peer.availabilityKnown or peer.peerUploadOnly or peer.superSeedHidden or
      peer.slotDraining or not peer.uploadOpen: return
  let history = addr peer.uploadHistory
  # Compare clock deadlines directly. Subtracting fractional timestamps
  # can make a suggestion due now look just short of its cooldown.
  if history.suggestedAt > 0 and now >= history.suggestedAt and
      now < history.suggestedAt + SuggestionInterval: return
  let count = min(client.availability.len, client.pieceMgr.totalPieces)
  if count <= 0 or (peer.pieceInventory.total == count and peer.pieceInventory.have == count): return
  # Limit work even if peers repeatedly toggle INTERESTED, including scans
  # that found no candidate. Continue at the next range on large torrents.
  if client.suggestionWindow <= 0 or now < client.suggestionWindow or
      now >= client.suggestionWindow + UnchokeIntervalMs.float / 1000:
    client.suggestionWindow = now
    client.suggestionBudget = MaxUploadSlots
  if client.suggestionBudget <= 0: return
  dec client.suggestionBudget
  # Stagger the first scan, then advance independently. A shared cursor
  # alone can repeatedly give each peer the same range it already owns.
  if history.suggestedAt <= 0: history.suggestionCursor = client.suggestionCursor
  history.suggestedAt = now
  var best = -1
  for step in 0 ..< min(count, SuggestionScan):
    let pi = history.suggestionCursor mod count
    history.suggestionCursor = pi + 1
    if not client.scarcePiece(pi) or pi + 1 == history.suggestedPiece or
        hasPiece(peer.peerBitfield, pi) or client.pieceMgr.pieces[pi].state != psVerified:
      continue
    if best < 0: best = pi
    if client.availability[pi] == 0:
      best = pi
      break
  if best >= 0 and peer.commands.trySend(suggestPieceMsg(best.uint32)):
    history.suggestedPiece = best + 1
    if count <= SuggestionScan: history.suggestionCursor = best + 1
  client.suggestionCursor = history.suggestionCursor

proc seedStats*(client: TorrentClient, now = epochTime()): SeedStats =
  ## Hold client.mtx. One bounded observation per connection, independent of
  ## torrent size. No rescans of availability maps or inspector histories.
  ## readyPeers includes work already in flight. While parked, repeatedly
  ## silent grants count only in retryPeers until a new grant arrives.
  if client == nil or client.state notin {csDownloading, csSeeding} or
      client.pieceMgr == nil or client.pieceMgr.totalPieces <= 0: return
  result.sampled = true
  result.accepting = not client.config.disableIncomingPeers and
    not client.config.route.isProxied
  result.connecting = client.halfOpenCount
  result.maxPeers = client.config.maxPeers
  result.uploadLimit = client.bandwidthLimiter.effectiveRate(Upload)
  result.slotLimit = client.uploadSlotLimit(result.uploadLimit)
  result.writerPressure = client.uploadBudget.queuedBytes >= MaxQueuedUploadBytes * 3 div 4
  if client.disk != nil:
    result.diskReads = client.disk.uploads.len
    if result.diskReads > 0 and client.disk.reading != nil:
      let head = client.disk.uploads.peekFirst()
      if head.cancelled:
        # The disk worker still owns this read. No receiver is waiting on it.
        dec result.diskReads
      elif head.requestedAt > 0 and now - head.requestedAt >= 2.0:
        result.diskPressure = true
    if result.diskReads >= DiskReadPressure: result.diskPressure = true
  let needed = client.state == csDownloading and client.needsBlocks
  # Standby does not run HTTP requests, so a first attempt may have no
  # success or failure counters yet. Preserve each server's retry delay.
  if needed and client.config.enableWebSeed and not client.config.shareMode and
      not client.config.metadataOnly:
    for seed in client.webSeeds:
      if client.config.canUseSeed(seed) and seed.retryDelayMs() == 0:
        result.usableWebSeed = true
        break
  let total = client.pieceMgr.totalPieces
  var copies: HashSet[array[20, byte]]
  var demand = 0
  for key in client.peerKeysCached:
    let p {.cursor.} = client.peers.getOrDefault(key)
    if p == nil or p.state != psActive: continue
    inc result.connected
    if p.inbound: inc result.incoming
    # Keep connection totals aligned with the rate sample until the
    # disconnect event drains. A closed writer cannot provide live demand.
    if not p.uploadOpen: continue
    if p.availabilityKnown:
      inc result.knownPeers
      if p.pieceInventory.total == total and p.pieceInventory.have == total and
          not p.pendingHaveAll and not p.slotDraining and not p.availabilityInherited and
          p.remotePeerId != default(array[20, byte]) and p.remotePeerId != client.peerId:
        copies.incl(p.remotePeerId)
    if needed and p.usefulDownloadSource:
      inc result.usefulPeers
      if client.readyDownloadSource(p):
        let retry = p.silentTurns >= SilentTurnLimit
        if retry: inc result.retryPeers
        if not (retry and client.discoveryStandby): inc result.readyPeers
    if p.peerInterested:
      inc result.interested
      if p.amChoking: inc result.waiting
    if not p.amChoking: inc result.granted
    let work = p.uploadDemand
    let pending = work.queued >= 0 or client.disk.hasUploadRead(p)
    if pending: inc result.pending
    if work.paced: inc result.paced
    let served = work.sentAt > 0 and now >= work.sentAt and now - work.sentAt <= SeedReceiptSeconds
    if served or p.peerInterested or pending: inc demand
    if served:
      inc result.recent
      if p.availabilityKnown and client.scarcePiece(work.delivered): inc result.scarce
  result.observedCopies = copies.len
  # An estimate of current contribution, never an input to automatic stop.
  # Do not reward grants, queued bytes or failed writes. Count each receiver
  # once even if they lose interest immediately after their final block.
  if result.recent > 0:
    result.contribution = 60 * result.recent div demand + 40 * result.scarce div result.recent
