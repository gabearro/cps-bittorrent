#!/usr/bin/env python3
"""Benchmark an isolated BitTorrent seed with interested TCP receivers.

Build seed_upload.nim, then run this script with --bin path/to/seed_upload.
Each case prints a summary to stderr and one JSON record to stdout.
Only the initial idle peers announce interest without requesting data.
The other peers submit fresh requests in paced bursts while unchoked.
For unpaced throughput use --saturate --peers 4 --slots 4 --depth 64.
Each receiver then requests the entire fixture once and verifies every block.
"""
import argparse
import asyncio
import json
import os
import struct
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
HOST = "127.0.0.1"
BLOCK = 16 * 1024
MIB = 1024 * 1024
SIZE = 256 * 1024
PREFIX = b"\x13BitTorrent protocol"
PAD = bytes(BLOCK - 4)
clock = time.monotonic


def frame(mid, data=b""):
    return struct.pack(">IB", 1 + len(data), mid) + data


def ms(delta):
    return round(delta * 1000, 2)


class Receiver:
    def __init__(self, number, idle, cfg):
        self.idle, self.cfg = idle, cfg
        self.label = chr(65 + number)
        self.count = cfg.size_mib * MIB // SIZE
        self.first = (number * 73) % (self.count * SIZE // BLOCK)
        self.writer = None
        self.unchoked = asyncio.Event()
        self.refill = asyncio.Event()
        self.choked = asyncio.Event()
        self.choked.set()
        self.closed = False
        self.tasks = []
        self.pending, self.issued, self.seen = set(), set(), set()
        self.grants, self.chokes, self.received = [], [], []
        self.bitfield = False

    async def open(self, port, infohash):
        self.reader, self.writer = await asyncio.open_connection(HOST, port)
        peer_id = b"-BT1000-" + b"0" * 11 + self.label.encode()
        self.writer.write(PREFIX + bytes(8) + infohash + peer_id)
        await self.writer.drain()
        handshake = await self.reader.readexactly(68)
        assert handshake[:20] == PREFIX and handshake[28:48] == infohash
        self.interest = clock()
        self.writer.write(frame(5, bytes(self.count // 8)) + frame(2))
        await self.writer.drain()
        self.tasks.append(asyncio.create_task(self.receive()))

    async def receive(self):
        try:
            while not self.closed:
                (n,) = struct.unpack(">I", await self.reader.readexactly(4))
                assert 0 <= n <= 65536
                if n == 0:
                    continue
                msg = await self.reader.readexactly(n)
                stamp = clock()
                if msg[0] == 5:
                    assert msg[1:] == b"\xff" * (self.count // 8)
                    self.bitfield = True
                elif msg[0] == 1:
                    self.grants.append(stamp)
                    self.choked.clear()
                    self.unchoked.set()
                elif msg[0] == 0:
                    if self.cfg.saturate and self.pending:
                        raise RuntimeError(f"choked while measuring sustained demand: {self.label}")
                    self.unchoked.clear()
                    self.choked.set()
                    self.chokes.append(stamp)
                    self.pending.clear()
                elif msg[0] == 7:
                    i, offset = struct.unpack_from(">II", msg, 1)
                    assert offset % BLOCK == 0 and offset < SIZE and i < self.count
                    block = (i * SIZE + offset) // BLOCK
                    assert block in self.issued and block not in self.seen
                    assert msg[9:] == struct.pack(">I", block) + PAD
                    self.seen.add(block)
                    self.pending.discard(block)
                    self.received.append(stamp)
                    if self.cfg.saturate and len(self.pending) <= 3 * self.cfg.depth // 4:
                        self.refill.set()
        except (asyncio.IncompleteReadError, ConnectionResetError):
            if not self.closed:
                raise RuntimeError(f"disconnected early: {self.label}")

    async def request(self, end):
        # A receiver advertises a fresh window of 4 blocks per 125 ms by
        # default. The timer controls application demand.
        max_blocks = self.count * SIZE // BLOCK
        delay = self.cfg.depth * BLOCK / (self.cfg.rate_kib * 1024)
        while not self.closed:
            await self.unchoked.wait()
            if not self.cfg.saturate and clock() >= end:
                return
            self.refill.clear()
            batch = bytearray()
            while len(self.pending) < self.cfg.depth and len(self.issued) < max_blocks:
                block = (self.first + len(self.issued)) % max_blocks
                piece, offset = divmod(block * BLOCK, SIZE)
                batch.extend(frame(6, struct.pack(">III", piece, offset, BLOCK)))
                self.pending.add(block)
                self.issued.add(block)
            if batch:
                self.writer.write(batch)
                await self.writer.drain()
            if self.cfg.saturate:
                if len(self.seen) == max_blocks:
                    return
                await self.refill.wait()
            else:
                await asyncio.sleep(delay)

    def finish(self):
        # Stop requesting at the measurement boundary, then keep reading.
        # CHOKE after NOT_INTERESTED orders any payload already in flight
        # before the final accounting check, including on a paced link.
        for task in self.tasks[1:]:
            task.cancel()
        batch = bytearray()
        for block in self.pending:
            piece, offset = divmod(block * BLOCK, SIZE)
            batch.extend(frame(8, struct.pack(">III", piece, offset, BLOCK)))
        self.writer.write(batch + frame(3))

    def report(self, end):
        rx = [stamp for stamp in self.received if stamp < end]
        grants = [stamp for stamp in self.grants if stamp < end]
        return dict(
            id=self.label,
            idle=self.idle,
            blocks=len(rx),
            unchoke_ms=ms(grants[0] - self.interest) if grants else None,
            first_payload_ms=ms(rx[0] - self.interest) if rx else None,
            chokes=sum(stamp < end for stamp in self.chokes),
            grants=len(grants),
            requests=len(self.issued),
        )


async def drain_windows(peers):
    # Surface a failed payload check immediately, even if the corresponding
    # requester is still waiting for its next refill signal.
    readers = {r.tasks[0] for r in peers}
    pending = {r.tasks[1] for r in peers}
    while pending:
        done, _ = await asyncio.wait(readers | pending, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
            if task in readers:
                raise RuntimeError("receiver exited before all blocks arrived")
            pending.remove(task)


async def bench(cfg, idle, work):
    executable = str(Path(cfg.bin).resolve())
    auto = min(4, max(2, cfg.cap_kib // 16)) if cfg.cap_kib else 4
    initial = min(cfg.peers, cfg.slots or auto)
    p = await asyncio.create_subprocess_exec(
        executable,
        str(cfg.peers),
        str(cfg.slots),
        str(cfg.cap_kib),
        *([str(cfg.size_mib)] if cfg.size_mib != 16 else []),
        env=dict(os.environ, TMPDIR=work),
        stdout=asyncio.subprocess.PIPE,
    )
    peers = []
    try:
        line = (await asyncio.wait_for(p.stdout.readline(), 12)).decode().split()
        assert len(line) == 3 and line[0] == "READY", f"seed startup {line!r}"
        port, infohash = int(line[1]), bytes.fromhex(line[2])
        assert len(infohash) == 20
        # Connect each of the initial incumbents in order. All peers send a
        # legal empty bitfield and INTERESTED for the full measurement.
        for i in range(cfg.peers):
            peer = Receiver(i, i < idle, cfg)
            peers.append(peer)
            await asyncio.wait_for(peer.open(port, infohash), 2)
            if i < initial:
                await asyncio.wait_for(peer.unchoked.wait(), 2)
        await asyncio.sleep(0.035)
        assert all(r.bitfield for r in peers)
        t0 = clock()
        end = t0 + cfg.seconds
        for r in peers:
            if not r.idle:
                r.tasks.append(asyncio.create_task(r.request(end)))
        if cfg.saturate:
            await asyncio.wait_for(drain_windows(peers), 60)
            end = clock()
            assert all(len(r.seen) == cfg.size_mib * MIB // BLOCK and not r.pending for r in peers)
        while not cfg.saturate and clock() < end:
            for r in peers:
                for task in r.tasks:
                    if task.done():
                        task.result()
            await asyncio.sleep(max(0, min(0.1, end - clock())))
        for r in peers:
            r.finish()
        await asyncio.gather(*(r.writer.drain() for r in peers))
        await asyncio.wait_for(asyncio.gather(*(r.choked.wait() for r in peers)), 10)
        for r in peers:
            r.closed = True
            r.writer.close()
        for r in peers:
            await r.writer.wait_closed()
            await r.tasks[0]
            await asyncio.gather(*r.tasks[1:], return_exceptions=True)
            assert not r.idle or not r.received
        tail = (await asyncio.wait_for(p.stdout.read(), 8)).decode().splitlines()
        status = await p.wait()
        assert status == 0, tail
        assert tail and tail[-1].startswith("DONE "), tail
        seed = {k: int(v) for k, v in (s.split("=") for s in tail[-1].split()[1:])}
        data = [r.report(end) for r in peers]
        waiters = data[initial:]
        payload = sum(row["blocks"] for row in data) * BLOCK
        checked = sum(len(r.received) for r in peers) * BLOCK
        assert seed["uploaded"] == checked, (seed["uploaded"], checked)
        latencies = [r["first_payload_ms"] for r in data if r["first_payload_ms"] is not None]
        windows = {}
        duration = end - t0 if cfg.saturate else cfg.seconds
        for sec in [2, 5, 10, 15, 20, duration]:
            if sec <= duration:
                total = sum(stamp < t0 + sec for peer in peers for stamp in peer.received) * BLOCK
                windows[str(round(sec, 6))] = round(total / MIB / sec, 3)
        return dict(
            binary=Path(executable).name,
            peers=cfg.peers,
            size_mib=cfg.size_mib,
            idle=idle,
            slots=cfg.slots,
            duration=round(duration, 6),
            cap_kib=cfg.cap_kib,
            depth=cfg.depth,
            rate_kib=None if cfg.saturate else cfg.rate_kib,
            checked_bytes=checked,
            payload_bytes=payload,
            mib_s=round(payload / MIB / duration, 3),
            first_ms=min(latencies, default=None),
            served=len(latencies),
            waiting_served=sum(r["blocks"] > 0 for r in waiters),
            cumulative_mib_s=windows,
            seed=seed,
            per_peer=data,
            trace=tail[:-1],
        )
    finally:
        for r in peers:
            r.closed = True
            if r.writer:
                r.writer.close()
            for t in r.tasks:
                t.cancel()
        await asyncio.gather(*(task for r in peers for task in r.tasks), return_exceptions=True)
        if p.returncode is None:
            try:
                await asyncio.wait_for(p.wait(), 1)
            except asyncio.TimeoutError:
                p.terminate()
                await p.wait()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", default=str(HERE / "seed_upload"))
    parser.add_argument("--seconds", type=int, default=24)
    parser.add_argument("--peers", type=int, default=8)
    parser.add_argument("--idle", nargs="+", type=int, default=[4, 0])
    parser.add_argument("--slots", type=int, default=0, help="0 adaptive")
    parser.add_argument("--cap-kib", type=int, default=0, help="0 unlimited")
    parser.add_argument("--depth", type=int, default=4)
    parser.add_argument("--rate-kib", type=int, default=512, help="per-peer demand")
    parser.add_argument("--saturate", action="store_true",
                        help="keep every receiver busy until all requested bytes have arrived")
    parser.add_argument("--size-mib", type=int, default=16, help="even fixture size in MiB per peer")
    parser.add_argument("--repeat", type=int, default=1)
    cfg = parser.parse_args()
    assert 1 <= cfg.seconds <= 60 and 2 <= cfg.peers <= 16 and 0 <= cfg.slots <= 16
    assert 0 <= cfg.cap_kib <= 65536 and 1 <= cfg.depth <= 64 and 16 <= cfg.rate_kib <= 4096
    assert 2 <= cfg.size_mib <= 512 and cfg.size_mib % 2 == 0
    if cfg.saturate:
        if cfg.slots < cfg.peers or cfg.cap_kib:
            parser.error("--saturate requires --slots >= --peers and no upload cap")
        cfg.idle = [0]
    assert cfg.saturate or (
        cfg.seconds * cfg.rate_kib + (cfg.depth * BLOCK // 1024) <= cfg.size_mib * 1024
    ), "Reduce seconds or rate, or increase the fixture size"
    assert cfg.repeat > 0 and all(0 <= n < cfg.peers for n in cfg.idle)
    for rep in range(cfg.repeat):
        for idle in cfg.idle:
            with tempfile.TemporaryDirectory(prefix="cps-upload-") as work:
                result = await bench(cfg, idle, work)
            print(json.dumps(dict(result, repeat=rep + 1)), flush=True)
            print(
                f"{result['binary']} idle={idle}/{cfg.peers} duration={result['duration']}s served={result['served']}/{cfg.peers-idle} "
                f"waiters={result['waiting_served']} first_ms={result['first_ms']} "
                f"MiB/s={result['mib_s']} windows={result['cumulative_mib_s']}",
                file=sys.stderr,
                flush=True,
            )


if __name__ == "__main__":
    asyncio.run(main())
