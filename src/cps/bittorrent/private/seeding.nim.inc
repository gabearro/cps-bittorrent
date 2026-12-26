## Optional BEP 16 distribution and libtorrent-style selective sharing.
## All mutations run with the client mutex held.

proc initialSeed(client: TorrentClient): bool {.inline.} =
  client.config.superSeeding and client.state == csSeeding and
    client.pieceMgr != nil and client.pieceMgr.isComplete

proc offerSeedPiece(client: TorrentClient, peer: PeerConn, baseline = false) =
  # Never retract an ordinary BITFIELD. Only peers which joined an already
  # complete seed can be restricted to a single advertised piece.
  if not peer.superSeedHidden or not client.initialSeed or not peer.uploadOpen: return
  let count = client.pieceMgr.totalPieces
  let previous = peer.superSeedOffer - 1
  if previous >= 0:
    if not hasPiece(peer.peerBitfield, previous): return
    # A peer's initial bitfield may cross our first HAVE on the wire. That
    # piece was already present and cannot be distributed to this peer.
    if (not baseline or peer.bytesUploaded > 0) and client.availability[previous] < 2: return
    client.seedClaims.del(previous)
    peer.superSeedOffer = 0
  if peer.markedSeedAt > 0 or client.seedClaims.len >= count: return
  if client.seedOffered.len == 0: client.seedOffered = newBitfield(count)
  var best = -1
  var rarity = high(int)
  var recycled = true
  for step in 0 ..< count:
    let pi = (client.seedCursor + step) mod count
    if hasPiece(peer.peerBitfield, pi) or pi in client.seedClaims: continue
    # A previous recipient may have left without spreading its piece.
    # Prefer the fewest reported copies, then a fresh offer, then cursor order.
    let copies = client.availability[pi]
    let offered = hasPiece(client.seedOffered, pi)
    if best < 0 or copies < rarity or (copies == rarity and recycled and not offered):
      best = pi
      recycled = offered
      rarity = copies
      if rarity == 0 and not recycled: break
  if best >= 0 and peer.commands.trySend(haveMsg(best.uint32)):
    peer.superSeedOffer = best + 1
    client.seedClaims[best] = peer
    setPiece(client.seedOffered, best)
    client.seedCursor = (best + 1) mod count

proc refreshSeedOffers(client: TorrentClient) =
  if not client.initialSeed: return
  for peer in client.activePeers:
    client.offerSeedPiece(peer)

proc shareTotal(prior, current: int64): int64 {.inline.} =
  min(max(prior, 0), high(int64) - current) + current

proc shareTarget(client: TorrentClient): int =
  if client.config.shareModeTarget <= 0: 3 else: max(2, client.config.shareModeTarget)

proc shareDemand(client: TorrentClient, pi: int): bool =
  # A source may keep us choked for a while after we express interest.
  # Require demand until the first request, then finish the committed piece.
  let target = client.shareTarget
  var waiting = 0
  for peer in client.activePeers:
    if client.sharePiece == pi + 1 and peer.pendingRequests > 0: return true
    if peer.availabilityKnown and not peer.peerShareMode and not peer.peerUploadOnly and
        not hasPiece(peer.peerBitfield, pi):
      inc waiting
      if waiting >= target: return true

proc pickSharePiece(client: TorrentClient, now: float): int =
  # Only one piece may consume starter credit. All subsequent picks must
  # be backed by actual uploads, including on resume. Division avoids
  # multiplying an untrusted target by lifetime byte counters.
  let target = client.shareTarget
  let pm = client.pieceMgr
  let used = shareTotal(client.config.shareModeDownloaded, client.payloadBytesReceived)
  let sent = shareTotal(client.config.shareModeUploaded, pm.uploaded)
  if sent div target < used: return -1
  var known, eligible = 0
  for peer in client.activePeers:
    if not peer.availabilityKnown: continue
    inc known
    if not peer.peerShareMode and not peer.peerUploadOnly: inc eligible
  if eligible < target or known <= target: return -1
  # A share_mode or upload_only update changes eligible demand even when
  # the connected peer count stays constant.
  if now < client.shareNextPick and eligible == client.shareLastPeers: return -1
  client.shareNextPick = now + 1
  client.shareLastPeers = eligible
  var least = high(int)
  var checks = 0
  result = -1
  let start = if pm.totalPieces > 0: btRand(pm.totalPieces) else: 0
  for step in 0 ..< pm.totalPieces:
    let pi = (start + step) mod pm.totalPieces
    let copies = client.availability[pi]
    if copies == 0 or copies >= least or known - copies < target: continue
    if not client.isSelectedPiece(pi) or pm.pieces[pi].state notin {psPartial, psEmpty} or
        not pm.canStartPiece(pi): continue
    # A selective uploader may be our source. In the ambiguous case count
    # the actual recipients, bounding full peer scans per picker pass.
    if eligible - copies < target:
      if checks >= 16: break
      inc checks
      if not client.shareDemand(pi): continue
    result = pi
    least = copies
    if copies == 1: break

proc refreshShare(client: TorrentClient, now: float) =
  if not client.config.shareMode or client.state != csDownloading or
      client.pieceMgr == nil: return
  let pm = client.pieceMgr
  let current = client.sharePiece - 1
  if current >= 0 and (pm.pieces[current].state == psVerified or
      not client.isSelectedPiece(current) or
      (pm.pieces[current].state == psEmpty and
       (client.availability[current] == 0 or not client.shareDemand(current)))):
    client.sharePiece = 0
  if client.sharePiece == 0 and client.needsBlocks:
    client.sharePiece = client.pickSharePiece(now) + 1
  if client.sharePiece == 0 and current < 0: return
  for peer in client.activePeers:
    if client.peerHasNeededSelectedPiece(peer):
      if not peer.amInterested and peer.commands.trySend(interestedMsg()):
        peer.amInterested = true
      if peer.amInterested: client.requestBlocks(peer)
    elif peer.amInterested:
      peer.retireInterest()

proc refreshExchange(client: TorrentClient, now: float) =
  if not client.canExchangeTrackers or client.texPublic.len == 0: return
  for peer in client.activePeers: client.sendTex(peer, now)
