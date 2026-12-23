## Common policy for GETs to trackers and web seeds. Each hop is opened
## by the original caller so the selected interface and proxy still apply.
import std/[uri, strutils]

const
  RedirectCodes* = [301, 302, 303, 307, 308]
  MaxHttpRedirects* = 5

proc redirectTarget*(base, location: string, count: int): Uri =
  ## Resolve one HTTP redirect against the current URL. Pass the number
  ## of previous hops. Reject malformed targets, downgrades and excess hops.
  if count >= MaxHttpRedirects:
    raise newException(ValueError, "Too many HTTP redirects")
  if location.len notin 1..8192 or location.find({'\0'..' ', '\127', '\\'}) >= 0:
    raise newException(ValueError, "Invalid HTTP redirect location")
  let origin = parseUri(base)
  result = combine(origin, parseUri(location))
  result.anchor = ""
  result.scheme = result.scheme.toLowerAscii()
  if result.scheme notin ["http", "https"] or result.hostname.len == 0 or
      result.username.len > 0 or result.password.len > 0:
    raise newException(ValueError, "Unsupported HTTP redirect location")
  if result.port.len > 0 and (result.port.len > 5 or not result.port.allCharsInSet(Digits) or
                              parseInt(result.port) notin 1..65535):
    raise newException(ValueError, "Invalid HTTP redirect port")
  if cmpIgnoreCase(origin.scheme, "https") == 0 and result.scheme != "https":
    raise newException(ValueError, "Refusing an HTTPS redirect to HTTP")
  if $result == base:
    raise newException(ValueError, "HTTP redirect loop")
