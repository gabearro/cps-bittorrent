## BitTorrent peer wire protocol (BEP 3).
##
## Handles message framing, handshake, and message types.

import utils
import merkle

const
  ProtocolString* = "BitTorrent protocol"
  HandshakeLength* = 68  # 1 + 19 + 8 + 20 + 20

type
  MessageId* = enum
    msgChoke = 0
    msgUnchoke = 1
    msgInterested = 2
    msgNotInterested = 3
    msgHave = 4
    msgBitfield = 5
    msgRequest = 6
    msgPiece = 7
    msgCancel = 8
    msgPort = 9              # DHT port (BEP 5)
    msgSuggestPiece = 13     # BEP 6: Fast Extension
    msgHaveAll = 14          # BEP 6: Fast Extension
    msgHaveNone = 15         # BEP 6: Fast Extension
    msgRejectRequest = 16    # BEP 6: Fast Extension
    msgAllowedFast = 17      # BEP 6: Fast Extension
    msgExtended = 20         # Extension protocol (BEP 10)
    msgHashRequest = 21      # File Merkle tree exchange (BEP 52)
    msgHashes = 22
    msgHashReject = 23

  PeerMessage* = object
    keepAlive*: bool  ## Local queue marker. A zero-length frame carries no ID.
    case id*: MessageId
    of msgChoke, msgUnchoke, msgInterested, msgNotInterested:
      discard
    of msgHave:
      pieceIndex*: uint32
      startsHaveBatch*: bool  ## Local queue hint only. The wire frame is unchanged.
    of msgBitfield:
      bitfield*: seq[byte]
    of msgRequest, msgCancel, msgRejectRequest:
      reqIndex*: uint32
      reqBegin*: uint32
      reqLength*: uint32
    of msgPiece:
      blockIndex*: uint32
      blockBegin*: uint32
      blockData*: string
    of msgPort:
      dhtPort*: uint16
    of msgSuggestPiece, msgAllowedFast:
      fastPieceIndex*: uint32
    of msgHaveAll, msgHaveNone:
      discard
    of msgExtended:
      extId*: uint8
      texUrlCount*: uint8  ## Local write receipt only. Never encoded on the wire.
      extPayload*: string
    of msgHashRequest, msgHashes, msgHashReject:
      hashRequest*: HashRequest
      hashes*: string

  PeerHandshakeError* = object of ValueError
    ## An invalid peer greeting. Only local diagnostic text is included.

  Handshake* = object
    infoHash*: array[20, byte]
    peerId*: array[20, byte]
    reserved*: array[8, byte]

# Handshake encoding/decoding
proc encodeHandshake*(infoHash: array[20, byte], peerId: array[20, byte],
                      supportExtensions: bool = true, upgradeV2 = false,
                      supportDht = false): string =
  ## Encode a BitTorrent handshake message.
  result = newStringOfCap(HandshakeLength)
  result.add(char(ProtocolString.len))
  result.add(ProtocolString)
  var reserved: array[8, byte]
  if supportExtensions:
    reserved[5] = 0x10  # BEP 10 extension protocol
  reserved[7] = 0x04    # BEP 6 fast extension
  if supportDht: reserved[7] = reserved[7] or 0x01
  if upgradeV2: reserved[7] = reserved[7] or 0x10
  let pos = result.len
  result.setLen(pos + 48)  # 8 + 20 + 20
  copyMem(addr result[pos], unsafeAddr reserved[0], 8)
  copyMem(addr result[pos + 8], unsafeAddr infoHash[0], 20)
  copyMem(addr result[pos + 28], unsafeAddr peerId[0], 20)

proc decodeHandshake*(data: string): Handshake =
  ## Decode a BitTorrent handshake message.
  if data.len < HandshakeLength:
    raise newException(PeerHandshakeError, "Incomplete BitTorrent handshake (received " &
      $data.len & " of " & $HandshakeLength & " bytes)")
  if data[0].ord != ProtocolString.len:
    raise newException(PeerHandshakeError, "Peer sent an invalid BitTorrent handshake " &
      "(protocol name length " & $data[0].ord & ", expected " & $ProtocolString.len & ")")
  for i in 0 ..< ProtocolString.len:
    if data[i + 1] != ProtocolString[i]:
      raise newException(PeerHandshakeError, "Peer sent an unrecognized BitTorrent handshake")
  copyMem(addr result.reserved[0], unsafeAddr data[20], 8)
  copyMem(addr result.infoHash[0], unsafeAddr data[28], 20)
  copyMem(addr result.peerId[0], unsafeAddr data[48], 20)

proc supportsExtensions*(h: Handshake): bool =
  ## Check if peer supports BEP 10 extension protocol.
  (h.reserved[5] and 0x10) != 0

proc supportsUpgrade*(h: Handshake): bool =
  ## A hybrid initiator offers a v2 info hash in the responder's handshake.
  (h.reserved[7] and 0x10) != 0

proc supportsDht*(h: Handshake): bool =
  ## The final reserved handshake bit advertises BEP 5 port exchange.
  (h.reserved[7] and 0x01) != 0

proc payloadSize(msg: PeerMessage): int {.inline.} =
  # Framing and upload pacing must agree on every message's length.
  if msg.keepAlive: return 0
  case msg.id
  of msgChoke, msgUnchoke, msgInterested, msgNotInterested,
     msgHaveAll, msgHaveNone: 1
  of msgHave, msgSuggestPiece, msgAllowedFast: 5
  of msgBitfield: 1 + msg.bitfield.len
  of msgRequest, msgCancel, msgRejectRequest: 13
  of msgPiece: 9 + msg.blockData.len
  of msgPort: 3
  of msgExtended: 2 + msg.extPayload.len
  of msgHashRequest, msgHashes, msgHashReject: 49 + msg.hashes.len

proc writeFrame(dst: var string, msg: PeerMessage, payloadLen: int) =
  dst.writeUint32BE(uint32(payloadLen))
  if payloadLen == 0: return
  dst.add(char(msg.id.byte))
  case msg.id
  of msgChoke, msgUnchoke, msgInterested, msgNotInterested,
     msgHaveAll, msgHaveNone:
    discard
  of msgHave:
    dst.writeUint32BE(msg.pieceIndex)
  of msgBitfield:
    if msg.bitfield.len > 0:
      let pos = dst.len
      dst.setLen(pos + msg.bitfield.len)
      copyMem(addr dst[pos], unsafeAddr msg.bitfield[0], msg.bitfield.len)
  of msgRequest, msgCancel, msgRejectRequest:
    dst.writeUint32BE(msg.reqIndex)
    dst.writeUint32BE(msg.reqBegin)
    dst.writeUint32BE(msg.reqLength)
  of msgPiece:
    dst.writeUint32BE(msg.blockIndex)
    dst.writeUint32BE(msg.blockBegin)
    dst.add(msg.blockData)
  of msgPort:
    dst.writeUint16BE(msg.dhtPort)
  of msgSuggestPiece, msgAllowedFast:
    dst.writeUint32BE(msg.fastPieceIndex)
  of msgExtended:
    dst.add(char(msg.extId))
    dst.add(msg.extPayload)
  of msgHashRequest, msgHashes, msgHashReject:
    let req = msg.hashRequest
    dst.add(req.root.hashBytes)
    dst.writeUint32BE(req.baseLayer)
    dst.writeUint32BE(req.index)
    dst.writeUint32BE(req.length)
    dst.writeUint32BE(req.proofLayers)
    dst.add(msg.hashes)

proc appendMessage*(dst: var string, msg: PeerMessage) {.inline.} =
  ## Append one length-prefixed frame without allocating a temporary string.
  dst.writeFrame(msg, msg.payloadSize)

proc encodeMessage*(msg: PeerMessage): string =
  ## Encode a peer message with 4-byte length prefix. Single allocation.
  let payloadLen = msg.payloadSize
  result = newStringOfCap(4 + payloadLen)
  result.writeFrame(msg, payloadLen)

proc wireSize*(msg: PeerMessage): int {.inline.} =
  ## Total wire bytes for a framed message (4-byte length prefix + payload).
  ## Does not allocate.
  4 + msg.payloadSize

proc encodeKeepAlive*(): string =
  ## Encode a keep-alive message (4 zero bytes).
  result = newStringOfCap(4)
  result.writeUint32BE(0)

proc decodeMessage*(data: string): PeerMessage =
  ## Decode a peer message from its payload (without length prefix).
  if data.len == 0:
    raise newException(ValueError, "empty message payload")

  let id = data[0].byte
  case id
  of msgChoke.byte:
    result = PeerMessage(id: msgChoke)
  of msgUnchoke.byte:
    result = PeerMessage(id: msgUnchoke)
  of msgInterested.byte:
    result = PeerMessage(id: msgInterested)
  of msgNotInterested.byte:
    result = PeerMessage(id: msgNotInterested)
  of msgHave.byte:
    if data.len < 5:
      raise newException(ValueError, "have message too short")
    result = PeerMessage(id: msgHave, pieceIndex: readUint32BE(data, 1))
  of msgBitfield.byte:
    var bf = newSeq[byte](data.len - 1)
    if bf.len > 0:
      copyMem(addr bf[0], unsafeAddr data[1], bf.len)
    result = PeerMessage(id: msgBitfield, bitfield: bf)
  of msgRequest.byte:
    if data.len < 13:
      raise newException(ValueError, "request message too short")
    result = PeerMessage(id: msgRequest,
      reqIndex: readUint32BE(data, 1),
      reqBegin: readUint32BE(data, 5),
      reqLength: readUint32BE(data, 9))
  of msgPiece.byte:
    if data.len < 9:
      raise newException(ValueError, "piece message too short")
    result = PeerMessage(id: msgPiece,
      blockIndex: readUint32BE(data, 1),
      blockBegin: readUint32BE(data, 5),
      blockData: data.substr(9))
  of msgCancel.byte:
    if data.len < 13:
      raise newException(ValueError, "cancel message too short")
    result = PeerMessage(id: msgCancel,
      reqIndex: readUint32BE(data, 1),
      reqBegin: readUint32BE(data, 5),
      reqLength: readUint32BE(data, 9))
  of msgPort.byte:
    if data.len != 3:
      raise newException(ValueError, "invalid port message length")
    result = PeerMessage(id: msgPort, dhtPort: readUint16BE(data, 1))
  of msgExtended.byte:
    if data.len < 2:
      raise newException(ValueError, "extended message too short")
    result = PeerMessage(id: msgExtended,
      extId: data[1].byte,
      extPayload: data.substr(2))
  of msgHashRequest.byte, msgHashes.byte, msgHashReject.byte:
    if data.len < 49 or (id != msgHashes.byte and data.len != 49) or
        (id == msgHashes.byte and
         (data.len == 49 or (data.len - 49) mod 32 != 0 or data.len > 49 + (MaxHashRange + 32) * 32)):
      raise newException(ValueError, "malformed BEP 52 hash message")
    let req = HashRequest(root: readHash(data, 1),
      baseLayer: readUint32BE(data, 33), index: readUint32BE(data, 37),
      length: readUint32BE(data, 41), proofLayers: readUint32BE(data, 45))
    if id == msgHashes.byte:
      result = PeerMessage(id: msgHashes, hashRequest: req, hashes: data.substr(49))
    elif id == msgHashRequest.byte:
      result = PeerMessage(id: msgHashRequest, hashRequest: req)
    else:
      result = PeerMessage(id: msgHashReject, hashRequest: req)
  of msgSuggestPiece.byte:
    if data.len < 5:
      raise newException(ValueError, "suggest piece message too short")
    result = PeerMessage(id: msgSuggestPiece, fastPieceIndex: readUint32BE(data, 1))
  of msgHaveAll.byte:
    result = PeerMessage(id: msgHaveAll)
  of msgHaveNone.byte:
    result = PeerMessage(id: msgHaveNone)
  of msgRejectRequest.byte:
    if data.len < 13:
      raise newException(ValueError, "reject request message too short")
    result = PeerMessage(id: msgRejectRequest,
      reqIndex: readUint32BE(data, 1),
      reqBegin: readUint32BE(data, 5),
      reqLength: readUint32BE(data, 9))
  of msgAllowedFast.byte:
    if data.len < 5:
      raise newException(ValueError, "allowed fast message too short")
    result = PeerMessage(id: msgAllowedFast, fastPieceIndex: readUint32BE(data, 1))
  else:
    raise newException(ValueError, "unknown message id: " & $id)

# Bitfield helpers
proc hasPiece*(bitfield: seq[byte], index: int): bool =
  ## Return whether a complete peer piece is buffered.
  let byteIdx = index shr 3
  let mask = 1'u8 shl (7 - (index and 7))
  byteIdx < bitfield.len and (bitfield[byteIdx] and mask) != 0

proc setPiece*(bitfield: var seq[byte], index: int) =
  ## Set piece on the current peer protocol.
  let byteIdx = index shr 3
  if byteIdx < bitfield.len:
    bitfield[byteIdx] = bitfield[byteIdx] or (1'u8 shl (7 - (index and 7)))

proc clearPiece*(bitfield: var seq[byte], index: int) =
  ## Discard the currently decoded peer piece.
  let byteIdx = index shr 3
  if byteIdx < bitfield.len:
    bitfield[byteIdx] = bitfield[byteIdx] and not (1'u8 shl (7 - (index and 7)))

proc newBitfield*(numPieces: int): seq[byte] =
  ## Create a new bitfield.
  newSeq[byte]((numPieces + 7) shr 3)

proc countPieces*(bitfield: seq[byte], total: int): int =
  ## Return the number of pieces.
  countBitsSet(bitfield, total)

# Convenience constructors
proc keepAliveMsg*(): PeerMessage =
  ## Queue a keep-alive for the same writer as all other peer frames.
  PeerMessage(keepAlive: true)

## Build a BitTorrent choke peer message.
proc chokeMsg*(): PeerMessage = PeerMessage(id: msgChoke)
## Build a BitTorrent unchoke peer message.
proc unchokeMsg*(): PeerMessage = PeerMessage(id: msgUnchoke)
## Build a BitTorrent interested peer message.
proc interestedMsg*(): PeerMessage = PeerMessage(id: msgInterested)
## Build a BitTorrent not interested peer message.
proc notInterestedMsg*(): PeerMessage = PeerMessage(id: msgNotInterested)

proc haveMsg*(index: uint32): PeerMessage =
  ## Build a BitTorrent have peer message.
  PeerMessage(id: msgHave, pieceIndex: index)

proc bitfieldMsg*(bf: seq[byte]): PeerMessage =
  ## Build a BitTorrent bitfield peer message.
  PeerMessage(id: msgBitfield, bitfield: bf)

proc requestMsg*(index, begin, length: uint32): PeerMessage =
  ## Build a BitTorrent request peer message.
  PeerMessage(id: msgRequest, reqIndex: index, reqBegin: begin, reqLength: length)

proc cancelMsg*(index, begin, length: uint32): PeerMessage =
  ## Build a BitTorrent cancel peer message.
  PeerMessage(id: msgCancel, reqIndex: index, reqBegin: begin, reqLength: length)

proc pieceMsg*(index, begin: uint32, data: string): PeerMessage =
  ## Build a BitTorrent piece peer message.
  PeerMessage(id: msgPiece, blockIndex: index, blockBegin: begin, blockData: data)

proc suggestPieceMsg*(index: uint32): PeerMessage =
  ## Build a BitTorrent suggest piece peer message.
  PeerMessage(id: msgSuggestPiece, fastPieceIndex: index)

## Build a BitTorrent have all peer message.
proc haveAllMsg*(): PeerMessage = PeerMessage(id: msgHaveAll)
## Build a BitTorrent have none peer message.
proc haveNoneMsg*(): PeerMessage = PeerMessage(id: msgHaveNone)

proc rejectRequestMsg*(index, begin, length: uint32): PeerMessage =
  ## Build a BitTorrent reject request peer message.
  PeerMessage(id: msgRejectRequest, reqIndex: index, reqBegin: begin, reqLength: length)

proc allowedFastMsg*(index: uint32): PeerMessage =
  ## Build a BitTorrent allowed fast peer message.
  PeerMessage(id: msgAllowedFast, fastPieceIndex: index)

proc portMsg*(port: uint16): PeerMessage =
  ## Build a BitTorrent port peer message.
  PeerMessage(id: msgPort, dhtPort: port)

proc extendedMsg*(extId: uint8, payload: string): PeerMessage =
  ## Build a BitTorrent extended peer message.
  PeerMessage(id: msgExtended, extId: extId, extPayload: payload)
