## Tests for holepunch message validation.

import cps/bittorrent/holepunch

block test_valid_ipv4_addr_type:
  let msg = connectMsg("1.2.3.4", 6881)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.addrType == AddrIPv4
  assert decoded.ip == "1.2.3.4"
  echo "PASS: valid IPv4 addr_type accepted"

block test_valid_ipv6_addr_type:
  let msg = connectMsg("2001:db8::1", 6882)
  let encoded = encodeHolepunchMsg(msg)
  let decoded = decodeHolepunchMsg(encoded)
  assert decoded.addrType == AddrIPv6
  echo "PASS: valid IPv6 addr_type accepted"

block test_invalid_addr_type_2:
  # Craft a message with addr_type = 2 (invalid per BEP 55)
  var data = "\x01\x02"  # HpConnect, addr_type=2
  data.add("\x00\x00\x00\x00")  # 4 bytes fake addr
  data.add("\x00\x50")          # port
  data.add("\x00\x00\x00\x00")  # error code
  var caught = false
  try:
    discard decodeHolepunchMsg(data)
  except ValueError:
    caught = true
  assert caught, "addr_type=2 should be rejected"
  echo "PASS: invalid addr_type=2 rejected"

block test_invalid_addr_type_255:
  var data = "\x00\xFF"  # HpRendezvous, addr_type=255
  data.add("\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00") # 16 bytes
  data.add("\x00\x50")  # port
  data.add("\x00\x00\x00\x00")  # error code
  var caught = false
  try:
    discard decodeHolepunchMsg(data)
  except ValueError:
    caught = true
  assert caught, "addr_type=255 should be rejected"
  echo "PASS: invalid addr_type=255 rejected"

block test_encode_invalid_addr_type:
  ## Encode should also reject invalid addr_type (not just decode).
  let msg = HolepunchMsg(
    msgType: HpConnect,
    addrType: 0x03,
    ip: "1.2.3.4",
    port: 6881,
    errCode: 0
  )
  var caught = false
  try:
    discard encodeHolepunchMsg(msg)
  except ValueError:
    caught = true
  assert caught, "encode should reject addr_type=3"
  echo "PASS: encode rejects invalid addr_type"

block test_wire_addresses:
  let v6 = encodeHolepunchMsg(connectMsg("::ffff:192.0.2.1", 6881))
  assert v6.len == 24
  assert v6 == encodeHolepunchMsg(connectMsg("::ffff:c000:201", 6881))
  assert encodeHolepunchMsg(decodeHolepunchMsg(v6)) == v6
  for ip in ["4.3.2.256", "4..2.1", "2001::0::1", "2001:10000::", "2001:db8:1"]:
    var rejected = false
    try:
      discard encodeHolepunchMsg(connectMsg(ip, 6881))
    except ValueError:
      rejected = true
    doAssert rejected, ip
  echo "PASS: embedded IPv4 round-trip and invalid endpoint handling"

block test_compact_messages:
  # libtorrent omits the zero error code on success. A partial code is
  # invalid and ERROR must still carry all four bytes.
  doAssert decodeHolepunchMsg("\x01\x00\xc0\x00\x02\x01\x1a\xe1") ==
    connectMsg("192.0.2.1", 6881)
  for ip in ["192.0.2.1", "2001:db8::1"]:
    for msg in [connectMsg(ip, 6881), rendezvousMsg(ip, 6881)]:
      let payload = encodeHolepunchMsg(msg)
      doAssert decodeHolepunchMsg(payload[0 .. ^5]) == decodeHolepunchMsg(payload)
    let full = encodeHolepunchMsg(errorMsg(ip, 6881, HpErrNotConnected))
    for invalid in [full[0 .. ^5], full[0 .. ^2], full & "\0",
                    "\x03" & full[1 .. ^1], "\x00" & full[1 .. ^1]]:
      var rejected = false
      try: discard decodeHolepunchMsg(invalid)
      except ValueError: rejected = true
      doAssert rejected
  echo "PASS: compact and full IPv4 and IPv6 rendezvous messages"

echo "ALL HOLEPUNCH VALIDATION TESTS PASSED"
