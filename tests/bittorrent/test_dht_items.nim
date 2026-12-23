## Pure protocol and bounded storage tests, no network or disk state.
import std/[strutils, sets, tables]
import cps/bittorrent/[dht, bencode]

block bloomVector:
  # Official interoperability vector, https://www.bittorrent.org/beps/bep_0033.html
  var bloom: string
  for i in 0..255: bloom.addScrapeIp("192.0.2." & $i)
  for i in 0..999: bloom.addScrapeIp("2001:db8::" & i.toHex(4))
  doAssert bloom.toHex == "F6C3F5EAA07FFD91BDE89F777F26FB2BFF37BDB8FB2BBAA2FD3DDDE7BACFFF75EE7CCBAEFE5EEDB1FBFAFF67F6ABFF5E43DDBCA3FD9B9FFDF4FFD3E9DFF12D1BDF59DB53DBE9FA5B7FF3B8FDFCDE1AFB8BEDD7BE2F3EE71EBBBFE93BCDEEFE148246C2BC5DBFF7E7EFDCF24FD8DC7ADFFD8FFFDFDDFFF7A4BBEEDF5CB95CE81FC7FCFF1FF4FFFFDFE5F7FDCBB7FD79B3FA1FC77BFE07FFF905B7B7FFC7FEFEFFE0B8370BB0CD3F5B7F2BD93FEB4386CFDD6F7FD5BFAF2E9EBFFFFEECD67ADBF7C67F17EFD5D75EBA6FFEBA7FFF47A91EB1BFBB53E8ABFB5762ABE8FF237279BFEFBFEEF5FFC5FEBFDFE5ADFFADFEE1FB737FFFFBFD9F6AEFFEEE76B6FD8F72EF"
  doAssert abs(bloom.estimateScrape() - 1224.9308) < 0.001
  var filters: DhtFilters
  let pair = DhtFilters(peers: bloom, seeds: newString(256))
  doAssert filters.mergeFilters(pair) and filters.mergeFilters(pair)
  doAssert filters == pair and filters.seeds.estimateScrape() == 0
  doAssert not filters.mergeFilters(DhtFilters(peers: "short"))
  echo "PASS: BEP 33 IPv4/IPv6 reference filter, estimate and union"

block accounting:
  let target = generateNodeId()
  var store: DhtPeerStore
  store.addPeer(target, "192.0.2.1", 7000, now = 1)
  store.addPeer(target, "::ffff:192.0.2.1", 7010, seed = true, now = 2)
  store.addPeer(target, "2001:db8::1", 7011, now = 2)
  let live = store.getPeers(target, now = 2)
  doAssert live.len == 2 and live[0].port == 7010
  doAssert store.getPeers(target, true, 2) == @[("2001:db8::1", 7011'u16)]
  let filters = store.scrapeFilters(target, 2)
  doAssert abs(filters.seeds.estimateScrape() - 1) < 0.01
  doAssert abs(filters.peers.estimateScrape() - 1) < 0.01
  store.addPeer(target, "192.0.2.1", 7010, now = 3)
  doAssert store.scrapeFilters(target, 3).seeds.estimateScrape() == 0
  doAssert store.scrapeFilters(target, 3 + DhtPeerTtl).seeds.len == 0
  doAssert store.sampleInfohashes(3 + DhtPeerTtl).total == 0
  echo "PASS: unique IP accounting, port updates, no-seed and expiry"

block vectors:
  # Official interoperability vectors, https://www.bittorrent.org/beps/bep_0044.html
  let key = parseHexStr("77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548")
  let plain = immutableDhtItem(bStr("Hello World!"))
  doAssert plain.verifyDhtItem(hexToNodeId("e5f96f6f38320f0f33959cb4d3d656452117aadb"))
  let signed = DhtItem(encoded: plain.encoded, publicKey: key, sequence: 1,
    signature: parseHexStr("305ac8aeb6c9c151fa120f120ea2cfb923564e11552d06a5d856091e5e853cff" &
                           "1260d3f39e4999684aa92eb73ffd136e6f4f3ecbfda0ce53a1608ecd7ae21f01"))
  doAssert signed.verifyDhtItem(hexToNodeId("4a533d47ec9c7d95b1ad75f576cffc641853b750"))
  let salted = DhtItem(encoded: plain.encoded, publicKey: key, sequence: 1, salt: "foobar",
    signature: parseHexStr("6834284b6b24c3204eb2fea824d82f88883a3d95e8b4a21b8c0ded553d17d17d" &
                           "df9a8a7104b1258f30bed3787e6cb896fca78c58f8e03b5f18f14951a87d9a08"))
  doAssert salted.verifyDhtItem(hexToNodeId("411eba73b6f087ca51a3795d9c8c938d365e32c1"))
  doAssert not signed.verifyDhtItem(salted.dhtItemTarget)
  echo "PASS: BEP 44 reference immutable and salted/unsalted Ed25519 publications"

block mutableItems:
  let seed = repeat('a', 32)
  let item = signedDhtItem(bList(bInt(1), bStr("data")), seed, 0, "test\x00")
  let second = signedDhtItem(bDict({"file": bInt(7)}.toTable), seed, 3, item.salt)
  let target = item.dhtItemTarget
  doAssert item.verifyDhtItem(target) and second.verifyDhtItem(target)
  var store: DhtItemStore
  doAssert store.storeItem(item, cas = 9, now = 1) == 0
  doAssert store.storeItem(second, cas = 1, now = 2) == 301
  doAssert store.storeItem(second, cas = 0, now = 3) == 0
  doAssert store.storeItem(item, now = 4) == 302
  var invalid = second
  inc invalid.sequence
  doAssert store.storeItem(invalid, now = 5) == 206
  doAssert store.storeItem(second, now = 6) == 302
  doAssert store.lookupItem(target, now = DhtItemTtl + 4) == second
  store.expireItems(now = DhtItemTtl + 6)
  doAssert store.len == 0
  let packet = encodePutItemQuery("tx", target, second, "token", 0)
  let decoded = decodeDhtMessage(packet)
  doAssert decoded.cas == 0 and decoded.item == second and decoded.itemError == 0
  let current = decodeDhtMessage(encodeGetItemResponse("tx", target, "token", second, afterSeq = 3))
  doAssert current.hasSequence and current.item.sequence == 3 and current.item.encoded.len == 0
  let bad = encodePutItemQuery("tx", target, immutableDhtItem(bStr("foo")), "token")
  doAssert decodeDhtMessage(bad.replace("3:foo", "d1:bi2e1:ai1ee")).itemError == 203
  doAssert decodeDhtMessage(bad.replace("3:foo", "d1:ai2e1:ai1ee")).itemError == 203
  doAssert store.storeItem(DhtItem(encoded: repeat('x', 1001))) == 205
  invalid.salt = repeat('x', 65)
  doAssert store.storeItem(invalid) == 207
  echo "PASS: signed lists and dictionaries, CAS, monotonic sequences, refresh and canonical bytes"

block bounded:
  var items: DhtItemStore
  for n in 0..<DhtMaxItems:
    doAssert items.storeItem(immutableDhtItem(bInt(n)), now = 1) == 0
  let extra = immutableDhtItem(bInt(-1))
  doAssert items.storeItem(extra, now = 2) == 202
  doAssert items.storeItem(extra, now = 1 + DhtItemTtl) == 0 and items.len == 1
  var peers: DhtPeerStore
  let own = generateNodeId()
  let empty = decodeDhtMessage(encodeSampleResponse("aa", own, peers.sampleInfohashes()))
  doAssert empty.samples.supported and empty.samples.total == 0
  for i in 1..100: peers.addPeer(generateNodeId(), "192.0.2.1", 6001)
  var nodes: seq[CompactNodeInfo]
  for ip in ["192.0.2.2", "2001:db8::2"]:
    for n in 1..8: nodes.add(CompactNodeInfo(id: generateNodeId(), ip: ip, port: n.uint16))
  let packet = encodeSampleResponse("test", own, peers.sampleInfohashes(), nodes)
  let sample = decodeDhtMessage(packet).samples
  doAssert packet.len <= DhtPacketLimit and sample.total == 100
  doAssert sample.hashes.len in 1..DhtMaxSamples
  doAssert sample.hashes.toHashSet.len == sample.hashes.len
  for key in sample.hashes: doAssert key in peers.peers
  echo "PASS: item capacity and expiry, bounded BEP 51 sampling of local keys only"
