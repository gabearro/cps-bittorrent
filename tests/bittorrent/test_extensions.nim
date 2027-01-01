## Tests for BEP 10: Extension Protocol.

import cps/bittorrent/extensions
import cps/bittorrent/bencode

block: # extension registry basic operations
  var reg = newExtensionRegistry()
  let id1 = reg.registerExtension("ut_metadata")
  let id2 = reg.registerExtension("ut_pex")

  assert id1 == 1, "first extension gets ID 1"
  assert id2 == 2, "second extension gets ID 2"
  assert reg.localId("ut_metadata") == 1
  assert reg.localId("ut_pex") == 2
  assert reg.localId("nonexistent") == 0, "unknown extension returns 0"

  # Re-registering returns same ID
  let id1b = reg.registerExtension("ut_metadata")
  assert id1b == 1, "re-registering returns same ID"
  echo "PASS: extension registry basic operations"

block: # extension handshake encoding
  var reg = newExtensionRegistry()
  discard reg.registerExtension("ut_metadata")
  discard reg.registerExtension("ut_pex")

  let payload = encodeExtHandshake(reg, 12345, 6881, 250, "TestClient/1.0")
  let decoded = decode(payload)
  assert decoded.kind == bkDict

  let m = decoded.getOrDefault("m")
  assert m != nil
  assert m.kind == bkDict
  let metaId = m.getOrDefault("ut_metadata")
  assert metaId != nil and metaId.kind == bkInt and metaId.intVal == 1
  let pexId = m.getOrDefault("ut_pex")
  assert pexId != nil and pexId.kind == bkInt and pexId.intVal == 2

  let ms = decoded.getOrDefault("metadata_size")
  assert ms != nil and ms.kind == bkInt and ms.intVal == 12345

  let p = decoded.getOrDefault("p")
  assert p != nil and p.kind == bkInt and p.intVal == 6881

  let v = decoded.getOrDefault("v")
  assert v != nil and v.kind == bkStr and v.strVal == "TestClient/1.0"
  echo "PASS: extension handshake encoding"

block: # extension handshake decoding
  var reg = newExtensionRegistry()
  discard reg.registerExtension("ut_metadata")

  # Simulate remote handshake
  let payload = "d1:md11:ut_metadatai3e6:ut_pexi4ee13:metadata_sizei98765e1:v13:RemoteClient/e"
  reg.decodeExtHandshake(payload)

  assert reg.remoteId("ut_metadata") == 3, "remote ut_metadata ID"
  assert reg.remoteId("ut_pex") == 4, "remote ut_pex ID"
  assert reg.supportsExtension("ut_metadata"), "remote supports ut_metadata"
  assert reg.supportsExtension("ut_pex"), "remote supports ut_pex"
  assert not reg.supportsExtension("unknown"), "remote doesn't support unknown"
  assert reg.metadataSize == 98765
  assert reg.clientName == "RemoteClient/"
  doAssert reg.reqq == 250 and not reg.reqqAdvertised
  echo "PASS: extension handshake decoding"

block: # extension handshake decoding - listen port + upload_only
  var reg = newExtensionRegistry()
  let payload = "d1:md11:ut_metadatai3ee1:pi51413e11:upload_onlyi1ee"
  reg.decodeExtHandshake(payload)
  assert reg.remoteListenPort == 51413
  assert reg.uploadOnly
  echo "PASS: ext handshake p/upload_only decoding"

block: # lookup local name
  var reg = newExtensionRegistry()
  discard reg.registerExtension("ut_metadata")
  discard reg.registerExtension("ut_pex")

  assert reg.lookupLocalName(1) == "ut_metadata"
  assert reg.lookupLocalName(2) == "ut_pex"
  assert reg.lookupLocalName(99) == ""
  echo "PASS: lookup local name"

block: # round-trip extension handshake
  var sender = newExtensionRegistry()
  discard sender.registerExtension("ut_metadata")
  discard sender.registerExtension("ut_pex")

  let payload = encodeExtHandshake(sender, 5000, 6881, 100, "Sender/1.0")

  var receiver = newExtensionRegistry()
  discard receiver.registerExtension("ut_metadata")
  receiver.decodeExtHandshake(payload)

  assert receiver.remoteId("ut_metadata") == 1, "sender's ut_metadata ID"
  assert receiver.remoteId("ut_pex") == 2, "sender's ut_pex ID"
  assert receiver.metadataSize == 5000
  assert receiver.clientName == "Sender/1.0"
  assert receiver.reqq == 100 and receiver.reqqAdvertised
  echo "PASS: round-trip extension handshake"

block: # extension disabled (ID 0)
  var reg = newExtensionRegistry()
  let payload = "d1:md11:ut_metadatai0eee"
  reg.decodeExtHandshake(payload)

  assert reg.remoteId("ut_metadata") == 0, "disabled extension has ID 0"
  assert not reg.supportsExtension("ut_metadata"), "disabled extension not supported"
  doAssert reg.lookupRemoteName(0) == ""
  echo "PASS: extension disabled (ID 0)"

block incremental:
  var reg = newExtensionRegistry()
  reg.decodeExtHandshake("d1:md12:ut_holepunchi3e11:ut_metadatai4ee" &
    "13:metadata_sizei8192e1:pi6881e4:reqqi42e11:upload_onlyi1e1:v4:demo6:yourip4:abcde")
  reg.decodeExtHandshake("d1:md6:ut_pexi5eee")
  doAssert reg.remoteId("ut_holepunch") == 3 and reg.remoteId("ut_metadata") == 4
  doAssert reg.remoteId("ut_pex") == 5 and reg.lookupRemoteName(5) == "ut_pex"
  doAssert reg.metadataSize == 8192 and reg.remoteListenPort == 6881 and reg.reqq == 42
  doAssert reg.reqqAdvertised
  doAssert reg.uploadOnly and reg.clientName == "demo" and reg.yourip == "abcd"
  reg.decodeExtHandshake("d1:md12:ut_holepunchi0ee1:pi0e11:upload_onlyi0ee")
  doAssert reg.remoteId("ut_holepunch") == 0 and reg.lookupRemoteName(3) == ""
  doAssert reg.lookupRemoteName(0) == "" and reg.remoteId("ut_pex") == 5
  doAssert not reg.uploadOnly and reg.remoteListenPort == 0 and reg.metadataSize == 8192
  echo "PASS: incremental updates preserve remote state and explicitly disable features"

block localWithdrawal:
  var sender = newExtensionRegistry()
  let peerExchange = sender.registerExtension("ut_pex")
  let metadata = sender.registerExtension("ut_metadata")
  var receiver = newExtensionRegistry()
  receiver.decodeExtHandshake(encodeExtHandshake(sender))
  doAssert receiver.remoteId("ut_pex") == peerExchange
  sender.unregisterExtension("ut_pex")
  sender.unregisterExtension("ut_pex")
  doAssert sender.lookupLocalName(peerExchange) == ""
  var count = 0
  for name, id in sender.localExtensions:
    doAssert name == "ut_metadata" and id == metadata
    inc count
  doAssert count == 1
  receiver.decodeExtHandshake(encodeExtHandshake(sender))
  doAssert not receiver.supportsExtension("ut_pex")
  doAssert receiver.remoteId("ut_metadata") == metadata
  let renewed = sender.registerExtension("ut_pex")
  doAssert renewed != 0 and renewed != peerExchange
  receiver.decodeExtHandshake(encodeExtHandshake(sender))
  doAssert receiver.remoteId("ut_pex") == renewed and receiver.lookupRemoteName(peerExchange) == ""
  echo "PASS: local withdrawal reaches an existing peer without disturbing other IDs"

block reassignment:
  var reg = newExtensionRegistry()
  reg.decodeExtHandshake("d1:md1:ai1e1:bi2eee")
  reg.decodeExtHandshake("d1:md1:ai2e1:bi1eee")
  doAssert reg.remoteId("a") == 2 and reg.lookupRemoteName(2) == "a"
  doAssert reg.remoteId("b") == 1 and reg.lookupRemoteName(1) == "b"
  reg.decodeExtHandshake("d1:md1:ci2eee")
  doAssert reg.remoteId("a") == 0 and reg.remoteId("c") == 2
  doAssert reg.lookupRemoteName(2) == "c"
  reg.decodeExtHandshake("d1:md1:ai-1e1:bi256e1:ci255eee")
  doAssert reg.remoteId("a") == 0 and reg.remoteId("b") == 1
  doAssert reg.lookupRemoteName(2) == "" and reg.lookupRemoteName(255) == "c"
  reg.decodeExtHandshake("d1:md1:ai7e1:ci7eee")
  doAssert reg.lookupRemoteName(7) == "" and reg.lookupRemoteName(255) == ""
  doAssert reg.remoteId("a") == 0 and reg.remoteId("c") == 0
  doAssert reg.remoteId("b") == 1 and reg.lookupRemoteName(1) == "b"
  echo "PASS: swapped, reused, out-of-range and ambiguous IDs keep both lookups consistent"

block handshakeSnapshots:
  # Queued peer events retain the names current at receipt, including
  # when the live registry later grows, withdraws or remaps an ID.
  var reg = newExtensionRegistry()
  doAssert reg.lookupLocalName(255) == "" and reg.lookupRemoteName(255) == ""
  let first = reg.registerExtension("first")
  reg.decodeExtHandshake("d1:md1:ai1eee")
  let snapshot = reg
  reg.unregisterExtension("first")
  for i in 2..254:
    let name = "ext" & $i
    let id = reg.registerExtension(name)
    doAssert id.int == i and reg.lookupLocalName(id) == name
  reg.decodeExtHandshake("d1:md1:ai255eee")
  doAssert reg.lookupLocalName(first) == "" and reg.lookupRemoteName(1) == ""
  doAssert reg.lookupRemoteName(255) == "a"
  doAssert snapshot.lookupLocalName(first) == "first" and snapshot.lookupRemoteName(1) == "a"
  doAssert snapshot.lookupLocalName(254) == "" and snapshot.lookupRemoteName(255) == ""
  echo "PASS: queued handshake snapshots retain their local and remote mappings"

echo "ALL EXTENSION PROTOCOL TESTS PASSED"
