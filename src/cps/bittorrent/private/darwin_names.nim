## Canonical comparison keys for macOS filesystem access. Never rewrite a
## name in the metainfo, the directory entries or the bytes used for hashing.

{.passL: "-framework CoreFoundation".}
{.emit: """
#include <CoreFoundation/CoreFoundation.h>
static CFDataRef cps_torrent_filename(const char *text, CFIndex n, int fold) {
    CFStringRef input = CFStringCreateWithBytes(NULL, (const UInt8 *)text, n,
                                               kCFStringEncodingUTF8, false);
    if (!input) return NULL;
    CFMutableStringRef key = CFStringCreateMutableCopy(NULL, 0, input);
    CFRelease(input);
    if (!key) return NULL;
    CFStringNormalize(key, kCFStringNormalizationFormD);
    if (fold) CFStringFold(key, kCFCompareCaseInsensitive, NULL);
    CFStringNormalize(key, kCFStringNormalizationFormC);
    CFDataRef bytes = CFStringCreateExternalRepresentation(NULL, key,
                                                          kCFStringEncodingUTF8, 0);
    CFRelease(key);
    return bytes;
}
""".}

type DataRef {.importc: "CFDataRef", header: "<CoreFoundation/CoreFoundation.h>".} = pointer

proc filenameBytes(text: cstring, size: int, fold: cint): DataRef
    {.importc: "cps_torrent_filename", nodecl.}
proc byteCount(data: DataRef): int {.importc: "CFDataGetLength", nodecl.}
proc bytes(data: DataRef): pointer {.importc: "CFDataGetBytePtr", nodecl.}
proc release(data: DataRef) {.importc: "CFRelease", nodecl.}

proc normalizedFilename*(path: string, ignoreCase: bool): string =
  ## An empty result for non-UTF-8 input lets callers preserve raw bytes.
  let data = filenameBytes(path.cstring, path.len, cint(ignoreCase))
  if data == nil: return
  defer: data.release()
  let n = data.byteCount()
  if n > 0:
    result = newString(n)
    copyMem(addr result[0], data.bytes(), n)
