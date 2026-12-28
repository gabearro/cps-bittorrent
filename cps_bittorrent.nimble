version = "1.2.1"
author = "Gabriel Arrouye"
description = "BitTorrent client with DHT, uTP, trackers and disk storage for the CPS Nim runtime."
license = "MIT"
srcDir = "src"
skipDirs = @["tests", "examples", "benchmarks", ".github", "scripts", "formal"]

requires "nim >= 2.0.0"
requires "https://github.com/gabearro/cps-runtime == 2.1.5"
requires "https://github.com/gabearro/cps-tls == 2.1.5"
requires "https://github.com/gabearro/cps-http == 2.1.6"

task checkDocs, "Verify developer documentation coverage":
  exec "python3 scripts/check_dev_docs.py"

task docs, "Generate the HTML API reference":
  exec "python3 scripts/build_docs.py"

task testContracts, "Check Lean contracts and replay offline traces against the engine":
  exec "python3 formal/check.py --repeat"

const offlineSuites = [
  "bencode", "metainfo", "metadata", "metadata_scheduler", "peer_protocol", "extensions",
  "dht_validation", "dht_bootstrap", "discovery_inbox", "lsd_dispatch", "pieces", "storage", "webseed",
  "availability_dedup", "availability_rebuild", "unchoke_logic",
  "transfer", "lifecycle", "optimistic_verify", "optimistic_client", "scheduler", "unchoke", "tracker_timing", "tracker_addresses",
  "tracker_protocol", "tracker_session_offline", "scrape", "ipv6_canonical", "extract_ip_port", "udp_dualstack",
  "peer_priority", "peer_queue_filtering", "peer_filter", "peer_controls",
  "magnet_peers", "magnet_fetch", "magnet_sources", "httpseed", "network_route", "seeding", "tracker_control",
  "tracker_exchange_interop", "protocol_preferences", "dht_sampling", "trackerless_pex", "lsd_interop",
  "peer_scheduling", "resource_scheduling", "dht_items", "dht_extensions",
  "pex_ipv6", "pex_utp_flag", "peer_race_loops", "peer_close", "holepunch", "holepunch_validation", "holepunch_client",
  "holepunch_multi_relay", "holepunch_relay_fallback", "holepunch_state_cleanup",
  "holepunch_scheduler", "holepunch_ipv6", "holepunch_swarm", "holepunch_ordering", "peer_handshakes",
  "utp_stream", "utp_congestion", "fast_ext", "swarm_issues", "webseed_cleanup",
  "ratelimit", "ratelimit_cps", "pacing", "transfer_limits", "fast_resume",
  "disk_pipeline", "transfer_workload", "dht_service", "v2", "v2_client",
  "adaptive_scheduler", "request_management", "candidate_index", "lazy_piece_alloc",
  "dht", "dht_advanced", "dht_eviction", "dht_midpoint", "completed_count", "endgame_dedup",
  "file_priority_cleanup", "magnet_transition", "peerid", "pex_lsd_advanced", "sha1",
  "utp", "utp_ledbat", "mse", "peer_e2e", "client_integration", "mse_utp_stress"
]

task test, "Run deterministic and loopback BitTorrent tests":
  for suite in offlineSuites:
    exec "nim c -r tests/bittorrent/test_" & suite & ".nim"

task testWebTorrent, "Exercise WebSocket signaling and WebRTC BitTorrent on loopback":
  let flags = " --threads:on --mm:atomicArc -d:cpsWebTorrent --nimcache:.nimcache/webtorrent --outdir:.nimcache/webtorrent"
  for suite in ["websocket_tracker", "webtorrent", "webtorrent_client", "tracker_session_offline"]:
    exec "nim c -r" & flags & " tests/bittorrent/test_" & suite & ".nim"
  # Exercise real tracker minimum intervals once, on the same runtime as the app.
  exec "nim c -r" & flags & " -d:testWebRtcMt -d:testWebRtcRetry tests/bittorrent/test_webtorrent_client.nim"

import std/strutils

# One-based CI shards. A local run with no selector always runs every test.
proc testShard(total: int): tuple[first, stride: int] =
  let value = getEnv("CPS_TEST_SHARD")
  if value.len == 0: return (0, 1)
  let parts = value.split('/')
  if parts.len != 2:
    quit "CPS_TEST_SHARD must have the form index/count", 1
  let index = parseInt(parts[0])
  let count = parseInt(parts[1])
  if index < 1 or index > count or count > total:
    quit "CPS_TEST_SHARD requires 1 <= index <= count <= " & $total, 1
  result = (index - 1, count)

task testMms, "Run BitTorrent under ARC, ORC, and AtomicARC":
  const managers = ["arc", "orc", "atomicArc"]
  let selected = getEnv("CPS_TEST_MM")
  if selected.len > 0 and selected notin managers:
    quit "CPS_TEST_MM must be arc, orc or atomicArc", 1
  let shard = testShard(offlineSuites.len)
  for mm in managers:
    if selected.len > 0 and selected != mm: continue
    # Keep one cache per manager. Each suite is a separate executable.
    let dir = ".nimcache/tests-" & mm
    let flags = " --threads:on --mm:" & mm & " --nimcache:" & dir & " --outdir:" & dir
    if shard.first == 0:
      exec "nim c --compileOnly" & flags & " src/cps/bittorrent.nim"
    for i in countup(shard.first, offlineSuites.high, shard.stride):
      exec "nim c -r" & flags & " tests/bittorrent/test_" & offlineSuites[i] & ".nim"

task testMt, "Exercise client lifecycle and discovery on the worker pool":
  let suites = [
    ("transfer", "testTransferMt"), ("lifecycle", "testLifecycleMt"),
    ("httpseed", "testHttpSeedMt"), ("magnet_peers", "testMagnetMt"),
    ("magnet_fetch", "testMagnetMt"),
    ("network_route", "testRoutesMt"), ("resource_scheduling", "testDiskMt"),
    ("dht_extensions", "testDhtMt"),
    ("dht_sampling", "testDhtMt"),
    ("optimistic_client", "testOptimisticMt"),
    ("disk_pipeline", "testDiskMt"), ("transfer_workload", "testWorkloadMt"),
    ("dht_service", "testDhtMt"), ("v2_client", "testV2Mt"),
    ("dht_bootstrap", "testDhtMt"), ("discovery_inbox", "testDiscoveryMt"),
    ("lsd_dispatch", "testDiscoveryMt"), ("tracker_timing", "testTrackerMt"),
    ("lsd_interop", "testDiscoveryMt"),
    ("tracker_addresses", "testTrackerMt"), ("unchoke", "testUnchokeMt"),
    ("pacing", "testPacingMt"), ("holepunch_client", "testHolepunchMt"),
    ("holepunch_ipv6", "testHolepunchMt"),
    ("holepunch_swarm", "testHolepunchMt"),
    ("holepunch_ordering", "testHolepunchMt"),
    ("peer_handshakes", "testPeerHandshakesMt"), ("peer_close", "testPeerCloseMt"),
    ("utp_stream", "testUtpCancellationMt")]
  let shard = testShard(suites.len)
  for i in countup(shard.first, suites.high, shard.stride):
    let (suite, flag) = suites[i]
    exec "nim c -r --threads:on --mm:atomicArc -d:" & flag & " tests/bittorrent/test_" & suite & ".nim"
