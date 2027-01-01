## BEP 10: Extension Protocol.
##
## Provides a framework for extending the BitTorrent protocol.
## Each extension registers a name and gets a local message ID.
## Extension handshake messages exchange supported extensions and metadata.

import std/tables
import bencode

const
  ExtHandshakeId* = 0'u8  ## Extension handshake message ID
  MaxExtensionId = 254'u8  ## Max usable ID (0 reserved for handshake, 255 for safety)

  # Well-known extension names
  ExtUploadOnly* = "upload_only"   ## BEP 21
  ExtLtDontHave* = "lt_donthave"   ## BEP 54
  ExtLtTrackers* = "lt_tex"        ## BEP 28 tracker exchange
  ExtShareMode* = "share_mode"     ## libtorrent share-mode updates

type
  ExtensionId* = uint8

  ExtensionRegistry* = object
    ## Tracks local and remote extension ID mappings.
    localIds: Table[string, ExtensionId]    ## name -> our local ID
    remoteIds: Table[string, ExtensionId]   ## name -> their remote ID
    nextId: ExtensionId
    # PeerEvent embeds this registry only for extension handshakes. Keep
    # the reverse maps out of every event while preserving value copies.
    localNames: seq[string]   ## local ID -> name (O(1) reverse lookup)
    remoteNames: seq[string]  ## remote ID -> name (O(1) reverse lookup)
    clientName*: string
    metadataSize*: int  ## From remote handshake (BEP 9)
    yourip*: string     ## Our external IP (from remote)
    remoteListenPort*: uint16  ## Remote peer's listening port from "p" (BEP 10)
    prefersEncryption*: bool  ## Remote "e" preference for peer exchange (BEP 11).
    reqq*: int          ## Effective request queue size
    reqqAdvertised*: bool ## Distinguish an explicit limit from our fallback
    uploadOnly*: bool   ## BEP 21: remote is a partial seed (upload only)
    shareMode*: bool    ## Remote peer's libtorrent share-mode flag.
    trackerHash*: string ## Remote BEP 28 digest, empty when absent.
    localTrackerHash*: string ## Our digest of verified, shareable URLs.

proc newExtensionRegistry*(): ExtensionRegistry =
  ## Create a new extension registry.
  ExtensionRegistry(
    localIds: initTable[string, ExtensionId](),
    remoteIds: initTable[string, ExtensionId](),
    nextId: 1,  # 0 is reserved for handshake
    reqq: 250   # default
  )

proc reserveName(names: var seq[string], id: ExtensionId) {.inline.} =
  # Reserve common IDs together. BEP 10 permits sparse IDs up to 255.
  if names.len <= id.int: names.setLen(max(16, id.int + 1))

proc registerExtension*(reg: var ExtensionRegistry, name: string): ExtensionId =
  ## Register a local extension. Returns the local ID assigned.
  let existing = reg.localIds.getOrDefault(name, 0)
  if existing != 0:
    return existing
  if reg.nextId > MaxExtensionId:
    raise newException(ValueError, "extension ID pool exhausted (max 254)")
  let id = reg.nextId
  reg.localIds[name] = id
  reg.localNames.reserveName(id)
  reg.localNames[id] = name
  reg.nextId += 1
  return id

proc localId*(reg: ExtensionRegistry, name: string): ExtensionId =
  ## Get the local ID for an extension, or 0 if not registered.
  reg.localIds.getOrDefault(name, 0)

proc unregisterExtension*(reg: var ExtensionRegistry, name: string) =
  ## Stop dispatching this extension. Include an explicit zero in later
  ## handshakes so existing peers also withdraw the old ID (BEP 10).
  let id = reg.localId(name)
  if id != 0:
    reg.localNames[id] = ""
    reg.localIds[name] = 0

proc remoteId*(reg: ExtensionRegistry, name: string): ExtensionId =
  ## Get the remote peer's ID for an extension, or 0 if not supported.
  reg.remoteIds.getOrDefault(name, 0)

proc supportsExtension*(reg: ExtensionRegistry, name: string): bool =
  ## Check if the remote peer supports a given extension.
  ## ID 0 means the peer explicitly disabled the extension (BEP 10).
  reg.remoteIds.getOrDefault(name, 0) != 0

proc lookupLocalName*(reg: ExtensionRegistry, id: ExtensionId): string =
  ## Look up the extension name for a local ID. Returns "" if not found.
  if id.int < reg.localNames.len: result = reg.localNames[id]

proc lookupRemoteName*(reg: ExtensionRegistry, id: ExtensionId): string =
  ## Look up the extension name for a remote ID. Returns "" if not found.
  if id.int < reg.remoteNames.len: result = reg.remoteNames[id]

iterator localExtensions*(reg: ExtensionRegistry): tuple[name: string, id: ExtensionId] =
  ## Iterate over locally registered extensions.
  for name, id in reg.localIds:
    if id != 0: yield (name, id)

proc encodeExtHandshake*(reg: ExtensionRegistry,
                         metadataSize: int = 0,
                         listenPort: uint16 = 0,
                         reqq: int = 250,
                         clientName: string = "",
                         uploadOnly: bool = false): string =
  ## Encode an extension handshake message (BEP 10).
  ## This is the payload for extended message ID 0.
  var d = initTable[string, BencodeValue]()

  # "m" dictionary maps extension names to our local IDs
  var m = initTable[string, BencodeValue]()
  for name, id in reg.localIds:
    m[name] = bInt(id.int64)
  d["m"] = bDict(m)

  if listenPort > 0:
    d["p"] = bInt(listenPort.int64)
  if metadataSize > 0:
    d["metadata_size"] = bInt(metadataSize.int64)
  if reqq > 0:
    d["reqq"] = bInt(reqq.int64)
  if clientName.len > 0:
    d["v"] = bStr(clientName)
  if uploadOnly:
    d["upload_only"] = bInt(1)  # BEP 21
  if reg.localId(ExtShareMode) != 0:
    d["share_mode"] = bInt(1)
  if reg.localId(ExtLtTrackers) != 0 and reg.localTrackerHash.len == 20:
    d["tr"] = bStr(reg.localTrackerHash)

  return encode(bDict(d))

proc decodeExtHandshake*(reg: var ExtensionRegistry, payload: string) =
  ## Decode and process a remote extension handshake.
  let root = decode(payload)
  if root.kind != bkDict:
    return

  # BEP 10 updates are additive. A zero ID disables just the named
  # extension. Never treat ID zero (the handshake) as an extension.
  let mNode = root.getOrDefault("m")
  if mNode != nil and mNode.kind == bkDict:
    var assigned: set[ExtensionId]
    for key in mNode.dictKeys:
      let val = mNode.getOrDefault(key)
      if key.len == 0 or val == nil or val.kind != bkInt or
          val.intVal notin 0'i64 .. high(ExtensionId).int64:
        continue
      let id = val.intVal.ExtensionId
      let old = reg.remoteId(key)
      if old != 0:
        reg.remoteNames[old] = ""
        reg.remoteIds.del(key)
      if id == 0: continue
      # A reassignment supersedes an older mapping. Two assignments to
      # the same ID in this update are ambiguous, so use neither.
      reg.remoteNames.reserveName(id)
      if reg.remoteNames[id].len > 0:
        reg.remoteIds.del(reg.remoteNames[id])
        reg.remoteNames[id] = ""
      if id notin assigned:
        assigned.incl(id)
        reg.remoteIds[key] = id
        reg.remoteNames[id] = key

  let size = root.getOrDefault("metadata_size")
  if size != nil and size.kind == bkInt and size.intVal in 0'i64 .. high(int).int64:
    reg.metadataSize = size.intVal.int
  let client = root.getOrDefault("v")
  if client != nil and client.kind == bkStr:
    reg.clientName = client.strVal
  let ip = root.getOrDefault("yourip")
  if ip != nil and ip.kind == bkStr:
    reg.yourip = ip.strVal
  let encryption = root.getOrDefault("e")
  if encryption != nil and encryption.kind == bkInt and encryption.intVal in 0'i64 .. 1'i64:
    reg.prefersEncryption = encryption.intVal == 1
  let upload = root.getOrDefault("upload_only")
  if upload != nil and upload.kind == bkInt:
    reg.uploadOnly = upload.intVal != 0
  let share = root.getOrDefault("share_mode")
  if share != nil and share.kind == bkInt:
    reg.shareMode = share.intVal != 0
  let trackers = root.getOrDefault("tr")
  if reg.remoteId(ExtLtTrackers) == 0:
    reg.trackerHash = ""
  elif trackers != nil:
    reg.trackerHash = if trackers.kind == bkStr and trackers.strVal.len == 20:
                        trackers.strVal else: ""

  let reqq = root.optInt("reqq")
  if reqq in 1'i64 .. high(int).int64:
    reg.reqq = reqq.int
    reg.reqqAdvertised = true

  let port = root.getOrDefault("p")
  if port != nil and port.kind == bkInt and port.intVal in 0'i64 .. 65535'i64:
    reg.remoteListenPort = port.intVal.uint16
