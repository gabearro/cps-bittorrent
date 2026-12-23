## Local, read-only peer IP policy. Parse once on a worker and share the
## immutable indexes across clients. There are no DNS or geolocation requests.
import std/[algorithm, os, strutils]
from std/net import parseIpAddress, IpAddressFamily
from std/unicode import validateUtf8
import ./utils

const
  MaxPeerListBytes* = 32 * 1024 * 1024
  MaxPeerListEntries* = 500_000
  MaxPeerListLine = 2048

type
  AddressBits = array[16, byte]
  Address = tuple[v6: bool, value: AddressBits]
  IpSpan = object
    first, last: AddressBits
  PeerLocation* = object
    country*, provider*: string
  LabelledSpan = object
    span: IpSpan
    label: PeerLocation
    line: int
  PeerIpFilter* = ref object
    spans: array[bool, seq[IpSpan]]
  PeerLocations* = ref object
    spans: array[bool, seq[LabelledSpan]]
  PeerEndpoint* = tuple[ip: string, port: uint16]

proc invalid(reason: string) {.noreturn.} =
  raise newException(ValueError, reason)

proc decimal(s: string, limit: int): int =
  if s.len == 0: invalid("Missing number")
  for c in s:
    if c notin {'0'..'9'}: invalid("Invalid number")
    result = result * 10 + ord(c) - ord('0')
    if result > limit: invalid("Number out of range")

proc address(s: string, padded = false): Address =
  if s.len == 0 or s.len > 45 or '\0' in s: invalid("Invalid IP address")
  if ':' notin s:
    # Old IPv4 filter files sometimes zero-pad octets to three digits.
    var start, index: int
    for i in 0 .. s.len:
      if i < s.len and s[i] != '.': continue
      if index >= 4 or i <= start or i - start > 3 or
          (not padded and s[start] == '0' and i > start+1):
        invalid("Invalid IPv4 address")
      result.value[index] = byte(decimal(s[start ..< i], 255))
      inc index
      start = i+1
    if index != 4: invalid("Incomplete IPv4 address")
  else:
    let ip = parseIpAddress(s)
    if ip.family != IpAddressFamily.IPv6: invalid("Invalid IPv6 address")
    let bytes = ip.address_v6
    var mapped = bytes[10] == 255 and bytes[11] == 255
    for i in 0 ..< 10:
      if bytes[i] != 0: mapped = false
    if mapped:
      for i in 0 ..< 4: result.value[i] = bytes[12+i]
    else:
      result.v6 = true
      result.value = bytes

proc canonicalPeerIp*(ip: string): string =
  ## Normalize a numeric peer address, mapping IPv4-in-IPv6 to plain IPv4.
  ## Raise ValueError for invalid input.
  let a = address(ip)
  if a.v6: return canonicalizeIpv6(ip)
  ipv4ToString([a.value[0], a.value[1], a.value[2], a.value[3]])

proc parsePeerEndpoint*(input: string): PeerEndpoint =
  ## Numeric only. Brackets distinguish an IPv6 literal from the port.
  let s = input.strip()
  if s.len < 5 or s.len > 53: invalid("Enter an IP address and a port")
  let colon = s.rfind(':')
  if colon <= 0 or colon == s.high: invalid("Include the peer port")
  let raw = if s[0] == '[' and colon >= 4 and s[colon-1] == ']':
              s[1 ..< colon-1]
            elif s.find(':') == colon: s[0 ..< colon]
            else: invalid("Use [IPv6]:port")
  let a = address(raw)
  if (s[0] == '[') != (':' in raw): invalid("Use IPv4:port or [IPv6]:port")
  if (a.v6 and (a.value == default(AddressBits) or a.value[0] == 255)) or
      (not a.v6 and (a.value[0] == 0 or a.value[0] >= 224)):
    invalid("Use a unicast peer address")
  let port = decimal(s[colon+1 .. ^1], 65535)
  if port == 0: invalid("Port must be 1 through 65535")
  (canonicalPeerIp(raw), uint16(port))

proc compare(a, b: AddressBits): int {.inline.} =
  for i in 0 ..< a.len:
    if a[i] != b[i]: return int(a[i]) - int(b[i])

proc parseSpan(input: string): tuple[v6: bool, span: IpSpan] =
  let s = input.strip()
  let slash = s.find('/')
  let dash = s.find('-')
  if slash >= 0 and dash >= 0: invalid("Use either a range or a prefix")
  let finish = if slash >= 0: slash elif dash >= 0: dash else: s.len
  let host = s[0 ..< finish].strip()
  let a = address(host, true)
  result.v6 = a.v6
  result.span = IpSpan(first: a.value, last: a.value)
  if dash >= 0:
    let b = address(s[dash+1 .. ^1].strip(), true)
    if a.v6 != b.v6 or compare(a.value, b.value) > 0: invalid("Invalid address range")
    result.span.last = b.value
  elif slash >= 0:
    let n = if a.v6: 16 else: 4
    var bits = decimal(s[slash+1 .. ^1].strip(), 128)
    if not a.v6 and ':' in host: bits -= 96 # IPv4-mapped prefix
    if bits < 0 or bits > n * 8: invalid("Invalid network prefix length")
    for i in bits div 8 ..< n:
      let mask = byte(255 shr clamp(bits - i*8, 0, 8))
      result.span.first[i] = a.value[i] and not mask
      result.span.last[i] = a.value[i] or mask

proc indexOf[T](items: openArray[T], key: AddressBits): int =
  template view(i: int): untyped =
    when T is IpSpan: items[i]
    else: items[i].span
  var left = 0
  var right = items.len
  while left < right:
    let mid = left + (right-left) div 2
    if compare(view(mid).first, key) > 0: right = mid
    elif compare(view(mid).last, key) < 0: left = mid+1
    else: return mid
  -1

proc coalesce(spans: var seq[IpSpan]) =
  spans.sort(proc(a, b: IpSpan): int = compare(a.first, b.first))
  var size = 0
  for i in 0 ..< spans.len:
    if size > 0 and compare(spans[i].first, spans[size-1].last) <= 0:
      if compare(spans[i].last, spans[size-1].last) > 0:
        spans[size-1].last = spans[i].last
    else:
      spans[size] = spans[i]
      inc size
  spans.setLen(size)

iterator dataLines(content: string): tuple[number: int, text: string] =
  if content.len > MaxPeerListBytes: invalid("File exceeds 32 MiB")
  var number, entries = 0
  for raw in content.splitLines:
    inc number
    if raw.len > MaxPeerListLine: invalid("Line " & $number & " is too long")
    var line = raw.strip()
    if number == 1: line.removePrefix("\xef\xbb\xbf")
    if line.len == 0 or line[0] in {'#', ';'} or line.startsWith("//"): continue
    inc entries
    if entries > MaxPeerListEntries: invalid("Too many entries")
    if '\0' in line: invalid("Invalid data at line " & $number)
    yield (number, line)

proc parsePeerIpFilter*(content: string): PeerIpFilter =
  ## One numeric IP, CIDR or inclusive IP range per line. Supports
  ## PeerGuardian IPv4 labels and eMule ipfilter.dat levels below 128.
  result = PeerIpFilter()
  for number, line in dataLines(content):
    try:
      var rule = line
      let comment = rule.find('#')
      if comment >= 0: rule.setLen(comment)
      let comma = rule.find(',')
      if comma >= 0:
        let level = rule[comma+1 .. ^1].split(',', maxsplit = 1)[0].strip()
        if decimal(level, 255) >= 128: continue
        rule.setLen(comma)
      let label = rule.rfind(':')
      if label >= 0 and '-' in rule and '.' in rule and
          rule.find(':') == label and label < rule.find('-'):
        rule = rule[label+1 .. ^1]
      let row = parseSpan(rule)
      result.spans[row.v6].add(row.span)
    except ValueError as err:
      invalid("Blocklist line " & $number & " — " & err.msg)
  for v6 in [false, true]: result.spans[v6].coalesce()

proc rangeCount*(list: PeerIpFilter): int =
  ## Count merged IPv4 and IPv6 spans. A missing filter has zero spans.
  if list != nil: result = list.spans[false].len + list.spans[true].len

proc blocks*(list: PeerIpFilter, ip: string): bool =
  ## Unknown addresses cannot bypass a configured deny list.
  if list.rangeCount == 0: return false
  try:
    let a = address(ip)
    result = list.spans[a.v6].indexOf(a.value) >= 0
  except ValueError:
    result = true

proc parsePeerLocations*(content: string): PeerLocations =
  ## Local text file with non-overlapping rows 'network,country,provider'.
  ## The rest of the line after the second comma is the provider name.
  result = PeerLocations()
  for number, line in dataLines(content):
    try:
      let fields = line.split(',', maxsplit = 2)
      if fields.len != 3: invalid("Expected network,country,provider")
      if fields[0].toLowerAscii() == "network" and fields[1].toLowerAscii() == "country":
        continue
      let row = parseSpan(fields[0])
      let label = PeerLocation(country: fields[1].strip(), provider: fields[2].strip())
      if label.country.len > 100 or label.provider.len > 200 or
          (label.country.len == 0 and label.provider.len == 0) or
          line.validateUtf8 >= 0: invalid("Invalid country or provider")
      for c in line:
        if c < ' ': invalid("Unexpected control character")
      result.spans[row.v6].add(LabelledSpan(span: row.span, label: label, line: number))
    except ValueError as err:
      invalid("Peer locations line " & $number & " — " & err.msg)
  for v6 in [false, true]:
    result.spans[v6].sort(proc(a, b: LabelledSpan): int = compare(a.span.first, b.span.first))
    for i in 1 ..< result.spans[v6].len:
      if compare(result.spans[v6][i].span.first, result.spans[v6][i-1].span.last) <= 0:
        invalid("Overlapping peer locations at lines " & $result.spans[v6][i-1].line &
                " and " & $result.spans[v6][i].line)

proc lookup*(list: PeerLocations, ip: string): PeerLocation =
  ## Look up country and provider locally. Invalid or unmatched addresses
  ## return empty labels.
  if list == nil: return
  try:
    let a = address(ip)
    let index = list.spans[a.v6].indexOf(a.value)
    if index >= 0: result = list.spans[a.v6][index].label
  except ValueError:
    discard

proc readList(path: string): string =
  let info = getFileInfo(path)
  if info.kind != pcFile or info.isSpecial: invalid("Choose a regular file")
  if info.size > MaxPeerListBytes: invalid("File exceeds 32 MiB")
  let f = open(path, fmRead)
  defer: f.close()
  result = newString(int(info.size))
  if (result.len > 0 and f.readBuffer(addr result[0], result.len) != result.len) or
      not f.endOfFile: invalid("File changed while reading")

proc loadPeerIpFilter*(path: string): PeerIpFilter =
  ## Read and parse a bounded local blocklist synchronously. An empty
  ## path disables filtering. Use a worker for file access.
  if path.len > 0: result = parsePeerIpFilter(readList(path))

proc loadPeerLocations*(path: string): PeerLocations =
  ## Load local network, country and provider rows synchronously. An empty
  ## path disables labels. Use a worker for file access.
  if path.len > 0: result = parsePeerLocations(readList(path))
