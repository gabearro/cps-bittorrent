import std/os

# begin Nimble config (version 2)
--noNimblePath
when withDir(thisDir(), system.fileExists("nimble.paths")):
  include "nimble.paths"
# end Nimble config

# Prefer matching source checkouts when working on these packages together.
for (project, module) in [("cps-runtime", "mt/mtruntime.nim"),
                          ("cps-http", "http/client/ws.nim"),
                          ("cps-tls", "tls/client.nim")]:
  let source = thisDir() / ".." / project / "src"
  if fileExists(source / "cps" / module):
    switch("path", source)

switch("define", "sslVersion:3")

if defined(useBoringSSL):
  switch("dynlibOverride", "ssl")
  switch("dynlibOverride", "crypto")
  switch("passL", "-Ldeps/boringssl/lib")
  switch("passL", "-lssl")
  switch("passL", "-lcrypto")
  switch("passC", "-Ideps/boringssl/include")
  switch("passL", "-lc++")
elif defined(macosx):
  switch("dynlibOverride", "libssl.3.dylib")
  switch("dynlibOverride", "libcrypto.3.dylib")
  switch("passL", "-L/opt/homebrew/opt/openssl@3/lib")
  switch("passL", "-lssl")
  switch("passL", "-lcrypto")
  switch("passL", "-Wl,-rpath,/opt/homebrew/opt/openssl@3/lib")
elif defined(linux):
  switch("dynlibOverride", "libssl.so")
  switch("dynlibOverride", "libcrypto.so")
  switch("passL", "-lssl")
  switch("passL", "-lcrypto")

