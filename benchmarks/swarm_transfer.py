#!/usr/bin/env python3
"""Replay controlled BitTorrent transfers over local TCP with no public peers.

Build swarm_transfer.nim in release mode. Run python3 benchmarks/swarm_transfer.py
benchmarks/swarm_transfer [case ...]. Set CPS_SWARM_TRACE=1 for per-peer samples.
Each source is an independent FIFO with a fixed delay and service rate.
The benchmark leaves packet delivery and congestion control to loopback TCP.
"""
import argparse
import asyncio
import os
import statistics
import struct
import time
from dataclasses import dataclass

BLOCK = 16 * 1024
MIB = 1024 * 1024
PAD = bytes(BLOCK - 4)
HOST = "127.0.0.1"


@dataclass(frozen=True)
class Link:
    delay_ms: int
    mib_s: float
    reqq: int = 512
    join_ms: int = 0
    pause_after: int = 0


# Size (MiB), piece length (KiB), links in admission order.
CASES = {
    "local": (64, 256, [Link(2, 32)]),
    "medium": (32, 256, [Link(120, 8)]),
    "far": (16, 256, [Link(300, 8)]),
    "distant": (16, 256, [Link(450, 8)]),
    "capped": (8, 256, [Link(150, 8, 32)]),
    "mixed": (32, 256, [Link(50, 0.5), Link(180, 8), Link(30, 4)]),
    "many": (64, 256, [Link(20 + i * 10, 0.125 if i % 2 else 1, 64) for i in range(24)]
             + [Link(80, 16, join_ms=200)]),
    "multitail": (16, 256, [Link(120, 0.03125) for _ in range(12)]
                  + [Link(60, 16, join_ms=240)]),
    "blocked": (8, 256, [Link(120, 0.03125) for _ in range(32)]
                + [Link(60, 16, join_ms=240)]),
    "steady": (32, 512, [Link(10 + i * 7, 0.75) for i in range(30)]),
    "hundred": (64, 256, [Link(20 + i % 31 * 6, 0.25) for i in range(100)]),
    "tail": (8, 256, [Link(40, 0.03125), Link(25, 16, join_ms=60)]),
    "stalled": (1, 1024, [Link(15, 1, pause_after=52), Link(25, 16, join_ms=960)]),
    "large": (64, 4096, [Link(60, 16)]),
    "sustained": (128, 256, [Link(180, 8)]),
    "broadband": (96, 256, [Link(120, 32, 250)]),
}


def frame(kind, data=b""):
    return struct.pack(">IB", 1 + len(data), kind) + data


class Seed:
    def __init__(self, number, link, count, size):
        self.number = number
        self.link = link
        self.count = count
        self.size = size
        self.queue = {}
        self.changed = asyncio.Event()
        self.requests = self.sent = self.peak = 0
        self.done = asyncio.get_running_loop().create_future()

    async def deliver(self, writer):
        available = 0.0
        service = BLOCK / (self.link.mib_s * MIB)
        while True:
            if not self.queue:
                self.changed.clear()
                await self.changed.wait()
            key = next(iter(self.queue))
            submitted = self.queue[key]
            ready = max(available, submitted) + service
            delay = ready - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            if self.queue.get(key) != submitted:
                continue
            del self.queue[key]
            available = ready
            index, offset = key
            block = (index * self.size + offset) // BLOCK
            writer.write(frame(7, struct.pack(">II", index, offset) + struct.pack("<I", block) + PAD))
            self.sent += 1
            await writer.drain()
            if self.sent == self.link.pause_after:
                await asyncio.sleep(4)
                available = time.monotonic()

    async def serve(self, reader, writer):
        sender = None
        try:
            hello = await reader.readexactly(68)
            assert hello[:20] == b"\x13BitTorrent protocol"
            ext = b"d1:mde4:reqqi%dee" % self.link.reqq
            flags = b"\x00" * 5 + b"\x10\x00\x00"
            field = ((1 << self.count) - 1) << (-self.count % 8)
            writer.write(hello[:20] + flags + hello[28:48] + b"-ST0001-%012d" % self.number
                         + frame(20, b"\x00" + ext)
                         + frame(5, field.to_bytes((self.count + 7) // 8, "big")))
            await asyncio.sleep(self.link.join_ms / 1000)
            writer.write(frame(1))
            sender = asyncio.create_task(self.deliver(writer))
            while True:
                n, = struct.unpack(">I", await reader.readexactly(4))
                assert n < MIB
                data = await reader.readexactly(n)
                if data and data[0] in (6, 8):
                    index, offset, length = struct.unpack(">III", data[1:])
                    assert index < self.count and offset < self.size
                    assert length == BLOCK and offset % BLOCK == 0
                    key = (index, offset)
                    if data[0] == 8:
                        self.queue.pop(key, None)
                    else:
                        assert key not in self.queue
                        self.queue[key] = time.monotonic() + self.link.delay_ms / 1000
                        self.requests += 1
                        self.peak = max(self.peak, len(self.queue))
                        assert self.peak <= self.link.reqq
                        self.changed.set()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        except Exception as error:
            self.done.set_exception(error)
        finally:
            if sender is not None:
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)
            writer.close()
            if not self.done.done():
                self.done.set_result(None)


async def measure(binary, name, size):
    _, kib, links = CASES[name]
    seeds = [Seed(i, link, size * 1024 // kib, kib * 1024) for i, link in enumerate(links)]
    listeners = []
    process = None
    try:
        for seed in seeds:
            listeners.append(await asyncio.start_server(seed.serve, HOST, 0))
        ports = [str(server.sockets[0].getsockname()[1]) for server in listeners]
        process = await asyncio.create_subprocess_exec(binary, str(size), str(kib), *ports,
                                                       stdout=asyncio.subprocess.PIPE)
        output, _ = await process.communicate()
        if process.returncode:
            print(output.decode())
            raise RuntimeError(f"downloader failed ({process.returncode})")
        await asyncio.wait_for(asyncio.gather(*(s.done for s in seeds)), 3)
    finally:
        for server in listeners:
            server.close()
            await server.wait_closed()
        if process and process.returncode is None:
            process.kill()
            await process.wait()
    lines = output.decode().strip().splitlines()
    if "CPS_SWARM_TRACE" in os.environ:
        print(name, ports)
        print(*lines[:-1], sep="\n")
    stats = dict(pair.split("=") for pair in lines[-1].split())
    assert int(stats["verified"]) == size * MIB
    secs = int(stats["us"]) / 1e6
    extra = sum(s.sent for s in seeds) * BLOCK - size * MIB
    assert extra >= 0
    middle = "n/a"
    # A burst of commits can cross both percentiles nearly simultaneously.
    # Report no rate for intervals too short to describe steady service.
    if int(stats["middle_us"]) >= 100_000:
        rate = int(stats["middle_bytes"]) * 1e6 / (MIB * int(stats["middle_us"]))
        middle = f"{rate:.3f}"
    rss = int(stats.get("peak_rss_bytes", 0))
    print(f"{name} seconds={secs:.3f} MiB/s={size/secs:.3f} "
          f"middle_MiB/s={middle} requests={sum(s.requests for s in seeds)} "
          f"last10_ms={secs*1000-int(stats['p90_ms']):.0f} cpu_ms={stats['cpu_ms']} "
          f"extra_bytes={extra} peak={','.join(str(s.peak) for s in seeds)} "
          f"blocks={','.join(str(s.sent) for s in seeds)} peak_rss_bytes={rss}", flush=True)
    return secs, extra, int(stats["cpu_ms"]), rss


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", help="Alternate with the same driver built against the old engine")
    parser.add_argument("--repeat", type=int, default=1, help="Runs per binary per case")
    parser.add_argument("--size-mib", type=int, help="Override file size in MiB without changing peers")
    parser.add_argument("binary", help="Path to the Nim downloader")
    parser.add_argument("cases", nargs="*", help="Available cases include " + ", ".join(CASES))
    args = parser.parse_args()
    if args.repeat < 1:
        parser.error("--repeat must be positive")
    cases = args.cases or list(CASES)
    sizes = {}
    for name in cases:
        if name not in CASES:
            parser.error(f"unknown case {name!r}")
        size, kib, _ = CASES[name]
        if args.size_mib is not None:
            size = args.size_mib
            if not 1 <= size <= 1024 or size * 1024 % kib:
                parser.error(f"{name} requires 1–1024 MiB in whole {kib} KiB pieces")
        sizes[name] = size
    runs = [("current", args.binary)]
    if args.baseline:
        runs.insert(0, ("baseline", args.baseline))
    samples = {(name, label): [] for name in cases for label, _ in runs}
    for turn in range(args.repeat):
        for name in cases:
            for label, executable in (runs if turn % 2 == 0 else reversed(runs)):
                if args.baseline or args.repeat > 1:
                    print(f"{label} run={turn + 1}", end=" ", flush=True)
                samples[name, label].append(await measure(executable, name, sizes[name]))
    if args.baseline or args.repeat > 1:
        for (name, label), rows in samples.items():
            seconds, extra, cpu, rss = map(statistics.median, zip(*rows))
            print(f"median {name} {label} n={len(rows)} seconds={seconds:.3f} "
                  f"MiB/s={sizes[name]/seconds:.3f} extra_bytes={extra:.0f} cpu_ms={cpu:.0f} "
                  f"peak_rss_bytes={rss:.0f}")


if __name__ == "__main__":
    asyncio.run(main())
