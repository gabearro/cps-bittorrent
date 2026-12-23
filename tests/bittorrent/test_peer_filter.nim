## No network, DNS or external data.
import cps/bittorrent/peer_filter
import std/[os, tempfiles, strutils]

template rejects(body: untyped) =
  block:
    var rejected = false
    try: discard body
    except ValueError: rejected = true
    doAssert rejected

block:
  let list = parsePeerIpFilter("""# offline list
192.0.2.10-192.0.2.99
192.0.2.63/27
192.0.2.64-192.0.2.100 # overlap
203.0.113.8/30
2001:db8:0:1::/65
2001:db8::1
::ffff:198.51.100.10/127
""")
  doAssert list.rangeCount == 5
  for i in 0 .. 255:
    doAssert list.blocks("192.0.2." & $i) == (i in 10..100)
    doAssert list.blocks("203.0.113." & $i) == (i in 8..11)
  doAssert list.blocks("::ffff:c000:221")
  doAssert list.blocks("198.51.100.11")
  doAssert not list.blocks("198.51.100.12")
  doAssert list.blocks("2001:0DB8:0000:0001:7fff:ffff:ffff:ffff")
  doAssert not list.blocks("2001:db8:0:1:8000::")
  doAssert list.blocks("2001:db8::1")
  doAssert not list.blocks("2001:db8::2")
  doAssert list.blocks("unknown")
  let none: PeerIpFilter = nil
  doAssert not none.blocks("unknown")
  echo "PASS: sorted and merged filters including mapped addresses"

block:
  let list = parsePeerIpFilter("foo:192.0.2.10-192.0.2.20\r\n" &
    "192.000.002.021 - 192.000.002.031, 000, demo\n" &
    "192.000.002.032 - 192.000.002.099, 128, pass\n::/0")
  doAssert list.blocks("192.0.2.10") and list.blocks("192.0.2.31")
  doAssert not list.blocks("192.0.2.32")
  doAssert list.blocks("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff")
  doAssert not list.blocks("::ffff:192.0.2.32")
  for s in ["1.2.3.4/33","::/129","::ffff:c000:201/90","192.0.2.2-192.0.2.1",
            "1.2.3.4-::1","hostname","1.2.3.4, XXX, who","1.2.3.4/","1.2.3.",
            "1.2.3.4/1-2","1.2.3.4#\0",repeat("a",2049)]:
    rejects(parsePeerIpFilter(s))
  echo "PASS: list formats, level and validation"

block:
  let catalog = parsePeerLocations("network,country,provider\n" &
    "192.0.2.0/24,AU,Example, Inc.\n2001:db8::/32,,Réseau\n")
  doAssert catalog.lookup("::ffff:192.0.2.100").provider == "Example, Inc."
  doAssert catalog.lookup("2001:db8::1").provider == "Réseau"
  doAssert catalog.lookup("198.51.100.1") == PeerLocation()
  rejects(parsePeerLocations("10.0.0.0/8,FR,Example\n10.0.0.1,GB,Other"))
  rejects(parsePeerLocations("::/0,A,\xff"))
  let dir = createTempDir("cps-list-", "")
  try:
    writeFile(dir / "list","192.0.2.1\n")
    doAssert loadPeerIpFilter(dir / "list").blocks("192.0.2.1")
    writeFile(dir / "list","")
    doAssert loadPeerIpFilter(dir / "list").rangeCount == 0
    rejects(loadPeerIpFilter(dir))
  finally: removeDir(dir)
  echo "PASS: local-only catalog and bounded files"

block:
  doAssert parsePeerEndpoint(" 192.0.2.1:65535 ") == ("192.0.2.1",65535'u16)
  doAssert parsePeerEndpoint("[2001:0DB8::1]:80") == ("2001:db8::1",80'u16)
  doAssert parsePeerEndpoint("[::ffff:c000:201]:9") == ("192.0.2.1",9'u16)
  for s in ["torrent.test:80","192.0.2.1:","[::]:1","[ff02::1]:1000","0.0.0.0:80",
            "235.0.0.1:80","192.0.2.1:0","1.2.3.4:65536","1.2.3.4:1/","::1:80",
            "[1.2.3.4]:8","[::::]:7","127.00.0.1:7777","1..2.3:123"]:
    rejects(parsePeerEndpoint(s))
  echo "PASS: explicit IPv4 and bracketed IPv6 endpoints"
