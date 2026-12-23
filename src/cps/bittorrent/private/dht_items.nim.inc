## BEP 44 publication and validation. Sign and verify using the linked
## OpenSSL provider. Keys passed to this module are raw Ed25519 keys.

proc rawPrivateKey(ctx: pointer, algorithm, properties: cstring, key: pointer,
                   size: csize_t): pointer {.cdecl, importc: "EVP_PKEY_new_raw_private_key_ex".}
proc rawPublicKey(ctx: pointer, algorithm, properties: cstring, key: pointer,
                  size: csize_t): pointer {.cdecl, importc: "EVP_PKEY_new_raw_public_key_ex".}
proc readPublicKey(key, output: pointer, size: ptr csize_t): cint
  {.cdecl, importc: "EVP_PKEY_get_raw_public_key".}
proc releaseKey(key: pointer) {.cdecl, importc: "EVP_PKEY_free".}
proc newSigningContext(): pointer {.cdecl, importc: "EVP_MD_CTX_new".}
proc releaseSigningContext(ctx: pointer) {.cdecl, importc: "EVP_MD_CTX_free".}
proc signInit(ctx, pctx, md, engine, key: pointer): cint {.cdecl, importc: "EVP_DigestSignInit".}
proc verifyInit(ctx, pctx, md, engine, key: pointer): cint {.cdecl, importc: "EVP_DigestVerifyInit".}
proc signMessage(ctx, signature: pointer, size: ptr csize_t, msg: pointer, length: csize_t): cint
  {.cdecl, importc: "EVP_DigestSign".}
proc verifyMessage(ctx, signature: pointer, size: csize_t, msg: pointer, length: csize_t): cint
  {.cdecl, importc: "EVP_DigestVerify".}

proc signingBytes(item: DhtItem): string =
  if item.salt.len > 0:
    result.add("4:salt" & $item.salt.len & ":" & item.salt)
  result.add("3:seqi" & $item.sequence & "e1:v")
  result.add(item.encoded)

proc immutableDhtItem*(value: BencodeValue): DhtItem =
  ## Construct an immutable BEP 44 publication from any bencoded type.
  if value == nil: raise newException(ValueError, "missing DHT item value")
  result.encoded = encode(value)
  if result.encoded.len > DhtMaxItemBytes:
    raise newException(ValueError, "DHT item exceeds 1000 encoded bytes")

proc signedDhtItem*(value: BencodeValue, seed: string, sequence: int64,
                    salt = ""): DhtItem =
  ## Sign a mutable item with a 32-byte Ed25519 seed using OpenSSL.
  ## The returned publication contains only the public key and signature.
  if seed.len != 32 or sequence < 0 or salt.len > 64:
    raise newException(ValueError, "invalid signing seed, sequence or salt")
  result = immutableDhtItem(value)
  result.sequence = sequence
  result.salt = salt
  let payload = result.signingBytes()
  let key = rawPrivateKey(nil, "ED25519", nil, unsafeAddr seed[0], 32)
  if key == nil: raise newException(ValueError, "OpenSSL cannot load Ed25519 key")
  defer: releaseKey(key)
  let ctx = newSigningContext()
  if ctx == nil: raise newException(ValueError, "OpenSSL cannot allocate signing context")
  defer: releaseSigningContext(ctx)
  var psize = 32.csize_t
  var ssize = 64.csize_t
  result.publicKey = newString(32)
  result.signature = newString(64)
  if readPublicKey(key, addr result.publicKey[0], addr psize) != 1 or psize != 32 or
      signInit(ctx, nil, nil, nil, key) != 1 or
      signMessage(ctx, addr result.signature[0], addr ssize,
                  unsafeAddr payload[0], payload.len.csize_t) != 1 or ssize != 64:
    raise newException(ValueError, "OpenSSL could not sign DHT item")

proc mutableDhtTarget*(publicKey: string, salt = ""): NodeId =
  ## Derive the target of an Ed25519 public key and optional binary salt.
  if publicKey.len != 32 or salt.len > 64:
    raise newException(ValueError, "invalid DHT public key or salt")
  sha1(publicKey & salt)

proc dhtItemTarget*(item: DhtItem): NodeId =
  ## Return the target key for an immutable or mutable publication.
  if item.publicKey.len > 0: return mutableDhtTarget(item.publicKey, item.salt)
  sha1(item.encoded)

proc validSignature(item: DhtItem): bool =
  if item.publicKey.len != 32 or item.signature.len != 64: return false
  let key = rawPublicKey(nil, "ED25519", nil, unsafeAddr item.publicKey[0], 32)
  if key == nil: return false
  defer: releaseKey(key)
  let ctx = newSigningContext()
  if ctx == nil: return false
  defer: releaseSigningContext(ctx)
  let payload = item.signingBytes()
  verifyInit(ctx, nil, nil, nil, key) == 1 and
    verifyMessage(ctx, unsafeAddr item.signature[0], 64,
                  unsafeAddr payload[0], payload.len.csize_t) == 1

proc itemStatus(item: DhtItem): int =
  if item.encoded.len > DhtMaxItemBytes: return 205
  if item.salt.len > 64: return 207
  if item.sequence < 0: return 203
  try:
    if item.encoded.len == 0 or encode(decode(item.encoded)) != item.encoded: return 203
  except CatchableError:
    return 203
  if item.publicKey.len == 0:
    if item.salt.len != 0 or item.signature.len != 0 or item.sequence != 0: return 203
  elif not item.validSignature(): return 206

proc verifyDhtItem*(item: DhtItem, target: NodeId): bool =
  ## Check canonical encoding, target identity, size and any required signature.
  item.itemStatus() == 0 and item.dhtItemTarget() == target

proc len*(store: DhtItemStore): int =
  ## Return the number of resident publications including those awaiting expiry.
  store.entries.len

proc expireItems*(store: var DhtItemStore, now = epochTime()) =
  ## Remove entries not recently republished.
  var expired: seq[NodeId]
  for target, entry in store.entries:
    if entry.expires <= now: expired.add(target)
  for target in expired: store.entries.del(target)

proc lookupItem*(store: DhtItemStore, target: NodeId, now = epochTime()): DhtItem =
  ## Retrieve a local, unexpired publication or a missing value.
  if target in store.entries and store.entries[target].expires > now:
    result = store.entries[target].item

proc storeItem*(store: var DhtItemStore, item: DhtItem, cas = -1'i64,
                now = epochTime()): int =
  ## Validate and save an item. Zero indicates success, otherwise a KRPC
  ## error code. CAS is checked only when a mutable target already exists.
  let status = item.itemStatus()
  if status != 0: return status
  if cas < -1 or (cas >= 0 and item.publicKey.len == 0): return 203
  let target = item.dhtItemTarget()
  let previous = store.lookupItem(target, now)
  if previous.encoded.len != 0:
    if previous.publicKey != item.publicKey or previous.salt != item.salt: return 203
    if item.publicKey.len != 0:
      if cas >= 0 and previous.sequence != cas: return 301
      if item.sequence <= previous.sequence:
        if item == previous: store.entries[target].expires = now + DhtItemTtl
        return 302
  elif store.entries.len >= DhtMaxItems:
    store.expireItems(now)
    if store.entries.len >= DhtMaxItems: return 202
  store.entries[target] = (item, now + DhtItemTtl)

proc decodeItem(msg: var DhtMessage, fields: BencodeValue, packet: string) =
  # Never authenticate a canonical rewrite of a different wire value.
  if "seq" in fields:
    let sequence = fields["seq"]
    if sequence.kind != bkInt or sequence.intVal < 0:
      msg.itemError = 203
      return
    msg.hasSequence = true
    msg.item.sequence = sequence.intVal
  if "v" notin fields:
    if msg.isQuery and msg.queryType == "put": msg.itemError = 203
    return
  msg.item.encoded = encode(fields["v"])
  if msg.item.encoded.len > DhtMaxItemBytes:
    msg.itemError = 205
    return
  let outer = if msg.isQuery: "a" else: "r"
  if extractRawValue(extractRawValue(packet, outer), "v") != msg.item.encoded:
    msg.itemError = 203
    return
  if "cas" in fields:
    if not msg.isQuery or fields["cas"].kind != bkInt or fields["cas"].intVal < 0:
      msg.itemError = 203
      return
    msg.cas = fields["cas"].intVal
  if "k" in fields or "sig" in fields or "salt" in fields or
      msg.hasSequence or "cas" in fields:
    if not msg.hasSequence or "k" notin fields or "sig" notin fields or
        ("salt" in fields and (not msg.isQuery or fields["salt"].kind != bkStr)):
      msg.itemError = 203
      return
    msg.item.publicKey = fields.optStr("k")
    msg.item.signature = fields.optStr("sig")
    msg.item.salt = fields.optStr("salt")
    if msg.item.salt.len > 64: msg.itemError = 207
    elif msg.item.publicKey.len != 32 or msg.item.signature.len != 64: msg.itemError = 206

proc writeItem(fields: var Table[string, BencodeValue], item: DhtItem,
               publish: bool, afterSeq = -1'i64) =
  if item.encoded.len == 0: return
  if item.publicKey.len != 0:
    fields["seq"] = bInt(item.sequence)
    if not publish and item.sequence <= afterSeq: return
    fields["k"] = bStr(item.publicKey)
    fields["sig"] = bStr(item.signature)
    if publish and item.salt.len > 0: fields["salt"] = bStr(item.salt)
  fields["v"] = decode(item.encoded)
