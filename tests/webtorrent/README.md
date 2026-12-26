# WebTorrent interoperability

This opt-in test pairs the CPS client with [WebTorrent](https://github.com/webtorrent/webtorrent)
and a real [WebSocket tracker](https://github.com/webtorrent/bittorrent-tracker) on
IPv4 loopback. The `rtc/` test adapter supplies Google WebRTC through
[`@roamhq/wrtc`](https://github.com/WonderInventions/node-webrtc) to WebTorrent's
`webrtc-polyfill` import. These Node packages run only in the test peer and tracker.

Use Node.js 22 or later on macOS or Linux with npm and the engine's build
dependencies installed. From the repository root, run

```sh
nimble install -d -y
nimble setup -y
work=$(mktemp -d)
cp -R tests/webtorrent "$work/peer"
npm ci --prefix "$work/peer" --ignore-scripts --no-audit --no-fund
nim c --mm:atomicArc -d:cpsWebTorrent -d:cpsWebRtc \
  --out:"$work/client" tests/bittorrent/webtorrent_interop.nim
node "$work/peer/interop.mjs" "$work/client"
```

The dependency installation needs network access. The transfers use fresh
random bytes, a single local tracker and loopback UDP ICE candidates. They
require no external STUN service, router changes, public swarm or existing
torrent files.

The harness starts the seeder first so that the tracker's next offer goes
to that peer. Append `download` or `seed` to the last command to isolate one
direction.

| CPS mode | Signaling role | What the test exercises |
| --- | --- | --- |
| `download` | Offerer | CPS receives only a magnet and fetches metadata and payload from WebTorrent. |
| `seed` | Answerer | CPS seeds a generated torrent. WebTorrent starts from its magnet. |

Each run requires a matched offer and answer, a WebRTC BitTorrent handshake,
`ut_metadata` messages, enough WebRTC wire bytes for the entire payload and
byte-for-byte agreement on disk. The 1,048,897-byte fixture spans 17 pieces
with a short final block. A direction times out after 60 seconds. In seed
mode, the harness creates `./stop` in the client's temporary working directory
after verification and expects a clean exit within five seconds.

This checks protocol interoperability on one machine. Public WSS service
availability and connectivity across different NATs require separate tests.
