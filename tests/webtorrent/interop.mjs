// Local interoperability test. Both clients must exchange metadata and bytes
// via WebRTC. No external trackers, STUN, DHT, web seeds or port mappings.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify } from 'node:util'
import { Server } from 'bittorrent-tracker'
import createTorrent from 'create-torrent'
import parseTorrent from 'parse-torrent'
import WebTorrent from 'webtorrent'

const binary = process.argv[2] && resolve(process.argv[2])
const modes = process.argv[3] ? [process.argv[3]] : ['download', 'seed']
assert.ok(binary && modes.every(mode => ['download', 'seed'].includes(mode)),
  'Usage: node interop.mjs /path/to/cps-test-binary [download|seed]')
const host = '127.0.0.1'

async function run (mode) {
  const download = mode === 'download' // relative to the CPS client
  const root = await mkdtemp(join(tmpdir(), 'cps-webtorrent-'))
  const from = join(root, 'seeder')
  const to = join(root, 'download')
  const name = 'webtorrent.bin'
  const meta = join(root, 'fixture.torrent')
  const payload = randomBytes(1024 * 1024 + 321)
  let child
  let exit
  let timer
  const failure = Promise.withResolvers()
  const answers = []
  const offers = new Map()
  const wires = []
  let metadata = false
  let stopping = false
  let infoHash

  const tracker = new Server({
    http: false, udp: false, stats: false, ws: true,
    filter (hash, params, cb) {
      if (hash !== infoHash) return cb(new Error('unexpected torrent'))
      // Google WebRTC gathers candidates on all interfaces. Only pass IPv4
      // loopback UDP candidates to the opposite peer on this host.
      const descriptions = (params.offers || []).map(o => o.offer)
      if (params.answer) descriptions.push(params.answer)
      for (const desc of descriptions) {
        if (typeof desc?.sdp !== 'string') return cb(new Error('missing SDP'))
        const lines = desc.sdp.split(/\r?\n/).filter(line => {
          if (!line.startsWith('a=candidate:')) return true
          const fields = line.split(' ')
          return fields[4] === host && fields[2].toLowerCase() === 'udp'
        })
        if (!lines.some(line => line.startsWith('a=candidate:'))) {
          return cb(new Error('missing loopback ICE candidate'))
        }
        desc.sdp = lines.join('\r\n')
      }
      for (const offer of params.offers || []) offers.set(offer.offer_id, params.peer_id)
      if (params.answer) answers.push({ id: params.offer_id, to: params.to_peer_id, peer: params.peer_id })
      cb(null)
    }
  })
  const client = new WebTorrent({
    torrentPort: { host, port: 0 },
    tracker: { rtcConfig: { iceServers: [] }, getAnnounceOpts: () => ({ numwant: 1 }) },
    dht: false, lsd: false, utPex: false, utp: false, natUpnp: false, natPmp: false, webSeeds: false
  })
  for (const item of [tracker, client]) {
    item.on('error', failure.reject)
    item.on('warning', err => console.warn(mode, err.message))
  }

  async function transfer () {
    tracker.listen(0, host)
    await once(tracker, 'listening')
    const announce = 'ws://' + host + ':' + tracker.ws.address().port + '/announce'
    await mkdir(from)
    await mkdir(to)
    // CPS always gives a transfer its own directory, even for a single
    // file. The reference client writes the file directly into its path.
    const seedRoot = download ? from : join(from, name)
    if (!download) await mkdir(seedRoot)
    await writeFile(join(seedRoot, name), payload)
    const torrent = await promisify(createTorrent)(join(seedRoot, name), { announce: [announce], pieceLength: 65536 })
    if (!download) await writeFile(meta, torrent)
    const parsed = await parseTorrent(torrent)
    infoHash = parsed.infoHash
    assert.deepEqual(parsed.announce, [announce])
    const magnet = 'magnet:?xt=urn:btih:' + infoHash + '&tr=' + encodeURIComponent(announce)

    function startNode () {
      const t = client.add(download ? torrent : magnet, { path: download ? from : to })
      t.on('wire', wire => {
        wires.push(wire)
        wire.on('extended', tag => {
          if (tag === 'ut_metadata') metadata = true
        })
      })
      t.on('warning', err => console.warn(mode, err.message))
      t.on('error', failure.reject)
      return t
    }
    function startCps () {
      child = spawn(binary, [mode, magnet, meta, download ? to : from], { cwd: root, stdio: 'inherit' })
      exit = once(child, 'close')
      exit.then(([code, signal]) => {
        if (code !== 0) failure.reject(new Error('CPS ' + mode + ' exited with ' + (signal || code)))
        if (!download && !stopping) failure.reject(new Error('CPS stopped before completing the transfer'))
      }, failure.reject)
    }

    // The tracker forwards offers to peers already registered. Starting the
    // seeder first exercises CPS as offerer and answerer in separate runs.
    const announced = once(tracker, 'start')
    if (download) {
      startNode()
      await announced
      startCps()
      await exit
    } else {
      startCps()
      await announced
      const t = startNode()
      await once(t, 'done')
      stopping = true
      await writeFile(join(root, 'stop'), '')
      const timeout = delay(5000, undefined, { ref: false }).then(() => { throw new Error('CPS failed to stop') })
      await Promise.race([exit, timeout])
    }
    assert.ok(answers.some(a => offers.get(a.id) === a.to &&
      (download ? a.peer : a.to) === client.peerId), 'no matching offer/answer in expected direction')
    assert.ok(wires.length && wires.every(wire => wire.type === 'webrtc'), 'expected WebRTC only')
    assert.ok(metadata, 'did not exchange BEP 9 metadata over WebRTC')
    const bytes = wires.reduce((n, w) => n + (download ? w.uploaded : w.downloaded), 0)
    assert.ok(bytes >= payload.length, 'missing payload on the WebRTC wire')
    const destination = download ? join(to, name, name) : join(to, name)
    assert.ok(payload.equals(await readFile(destination)), 'downloaded bytes differ')
    console.log('CPS ' + mode + ' OK: WebRTC ' + (download ? 'offer' : 'answer') +
      ', magnet metadata and ' + payload.length + ' matching bytes')
  }

  try {
    timer = setTimeout(() => failure.reject(
      new Error('CPS ' + mode + ' timed out (' + offers.size + ' offers, ' + answers.length +
        ' answers, ' + wires.length + ' wires, metadata ' + metadata + ')')
    ), 60000)
    await Promise.race([failure.promise, transfer()])
  } finally {
    clearTimeout(timer)
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM')
      const force = setTimeout(() => child.kill('SIGKILL'), 1000)
      await exit.catch(() => {})
      clearTimeout(force)
    }
    await new Promise(resolve => client.destroy(resolve))
    await new Promise(resolve => tracker.close(resolve))
    await rm(root, { force: true, recursive: true })
  }
}

for (const mode of modes) {
  try {
    await run(mode)
  } catch (error) {
    console.error(mode, error)
    process.exitCode = 1
  }
}
