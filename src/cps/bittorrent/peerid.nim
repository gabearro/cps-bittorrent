## BEP 20: Peer ID Conventions.
##
## Defines the two standard peer ID formats:
## - Azureus-style: -XX0000-xxxxxxxxxxxx (8 prefix + 12 random)
## - Shadow-style: Xnnn--xxxxxxxxxxxx (less common)
##
## The NC family shares one peer ID format. Products identify themselves
## by name in the BEP 10 handshake, never by guessing from a remote NC ID.

import std/strutils
import utils

const
  ClientId* = "NC"
  cpsBtProduct {.strdefine.} = "NimCPS"
  cpsBtVersion {.strdefine.} = "1.1.1"
  ClientIdentification* = cpsBtProduct & "/" & cpsBtVersion

func releaseNumbers(version: string): array[3, int] {.compileTime.} =
  let parts = version.split('.')
  doAssert parts.len == 3, "Expected major.minor.patch for cpsBtVersion"
  for i, part in parts:
    doAssert part.len > 0 and part.allCharsInSet(Digits)
    result[i] = parseInt(part)
    doAssert result[i] < 36, "NC version components must each fit one base-36 digit"

static:
  # This is also the tracker User-Agent. Allow only a single product token.
  doAssert cpsBtProduct.len in 1..64 and
    cpsBtProduct.allCharsInSet(Letters + Digits + {'-', '.', '_'})

const
  VersionNumbers = releaseNumbers(cpsBtVersion)
  VersionMajor* = VersionNumbers[0]
  VersionMinor* = VersionNumbers[1]
  VersionPatch* = VersionNumbers[2]
  VersionDigits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
  PeerIdPrefix = "-" & ClientId & VersionDigits[VersionMajor] &
    VersionDigits[VersionMinor] & VersionDigits[VersionPatch] & "0-"

type
  PeerIdStyle* = enum
    pisAzureus = "azureus"
    pisShadow = "shadow"
    pisUnknown = "unknown"

  PeerIdInfo* = object
    clientName*: string
    version*: string
    style*: PeerIdStyle

proc generatePeerId*(): array[20, byte] =
  ## Generate an Azureus-style NC peer ID with a fresh 12-byte random suffix.
  for i, c in PeerIdPrefix:
    result[i] = byte(c)
  for i in 8 ..< 20:
    result[i] = byte(btRandU32())

proc parsePeerId*(peerId: array[20, byte]): PeerIdInfo =
  ## Parse a peer ID and try to identify the client.
  # Azureus-style: -XX0000-
  if peerId[0] == byte('-') and peerId[7] == byte('-'):
    var clientCode = newString(2)
    clientCode[0] = char(peerId[1])
    clientCode[1] = char(peerId[2])
    var versionStr = newString(4)
    for i in 0 ..< 4:
      versionStr[i] = char(peerId[3 + i])

    result.style = pisAzureus
    result.version = versionStr

    case clientCode
    of "NC": result.clientName = "NimCPS"
    of "AZ": result.clientName = "Azureus/Vuze"
    of "UT": result.clientName = "uTorrent"
    of "TR": result.clientName = "Transmission"
    of "LT": result.clientName = "libtorrent"
    of "lt": result.clientName = "libtorrent (Rasterbar)"
    of "DE": result.clientName = "Deluge"
    of "qB": result.clientName = "qBittorrent"
    of "KT": result.clientName = "KTorrent"
    of "BI": result.clientName = "BiglyBT"
    of "BT": result.clientName = "BitTorrent"
    of "FD": result.clientName = "Free Download Manager"
    of "WW": result.clientName = "WebTorrent"
    of "FL": result.clientName = "Flud"
    of "tT": result.clientName = "tTorrent"
    else:
      result.clientName = "Unknown (" & clientCode & ")"
    return

  # Shadow-style: First byte is client letter, followed by version digits
  let firstChar = char(peerId[0])
  if firstChar in {'A'..'Z', 'a'..'z'}:
    result.style = pisShadow
    result.clientName = case firstChar
      of 'A': "ABC"
      of 'M': "Mainline"
      of 'O': "Osprey"
      of 'S': "Shadow"
      of 'T': "BitTornado"
      else: "Unknown (" & firstChar & ")"
    var versionStr = newString(3)
    for i in 0 ..< 3:
      versionStr[i] = char(peerId[1 + i])
    result.version = versionStr
    return

  result.style = pisUnknown
  result.clientName = "Unknown"

proc peerIdToString*(peerId: array[20, byte]): string =
  ## Convert peer ID to a printable string (hex for non-printable bytes).
  const HexChars = "0123456789abcdef"
  result = newStringOfCap(20 * 4)
  for b in peerId:
    if b >= 0x20 and b <= 0x7E:
      result.add(char(b))
    else:
      result.add('\\')
      result.add('x')
      result.add(HexChars[int(b shr 4)])
      result.add(HexChars[int(b and 0x0F)])
