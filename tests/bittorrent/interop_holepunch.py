"""Optional BEP 55 checks against libtorrent 2.x on IPv4 and IPv6 loopback.

The DHT cases use one local get_peers responder and two CPS endpoints.
Libtorrent mediates real rendezvous messages with PEX disabled. The fixture
controls packet loss and dispatch order without changing a host's network.
"""

import hashlib
from pathlib import Path
import random
import subprocess
import tempfile
import time

import libtorrent as lt


ROOT = Path(__file__).resolve().parents[2]
PIECE = 16_384
RACES = {
    "dht-assisted": "introduced peer after lost SYN",
    "dht-relay-eof": "inbound winner after the relay sent CONNECT and closed",
    "dht-yielded": "CONNECT consumed while the losing dial awaited removal",
    "dht-handoff": "inbound winner kept the last slot during delayed accept",
    "dht-late-inbound": "incoming winner confirmed by a delayed CONNECT",
    "dht-shared": "crossed SYN on a shared listener",
    "dht-routed": "slow listener routing after relay EOF",
    "dht-direct": "direct peer before CONNECT dispatch",
    "dht-declined": "direct peer despite a relay decline",
}


def loopback_session(relay):
    session = lt.session({
        "listen_interfaces": "127.0.0.1:0",
        "allow_multiple_connections_per_ip": True,
        "enable_dht": False, "dht_bootstrap_nodes": "", "enable_lsd": False,
        "enable_upnp": False, "enable_natpmp": False,
        "enable_outgoing_utp": not relay,
    })
    allowed = lt.ip_filter()
    allowed.add_rule("0.0.0.0", "126.255.255.255", 1)
    allowed.add_rule("127.0.0.2", "255.255.255.255", 1)
    allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    session.set_ip_filter(allowed)
    return session


def run(executable, role, folder):
    race = role in RACES
    relay = role == "relay" or race
    sending = role == "sender"
    data = random.Random(55).randbytes(64 * PIECE)
    pieces = b"".join(hashlib.sha1(data[i:i + PIECE]).digest() for i in range(0, len(data), PIECE))
    info = {b"name": b"payload.bin", b"piece length": PIECE, b"length": len(data), b"pieces": pieces}
    torrent = folder / "local.torrent"
    torrent.write_bytes(lt.bencode({b"info": info}))
    if sending:
        (folder / "payload.bin").write_bytes(data)
    elif not relay or race:
        (folder / "source").mkdir()
        (folder / "source" / "payload.bin").write_bytes(data)

    session = loopback_session(relay)
    params = lt.add_torrent_params()
    params.ti = lt.torrent_info(str(torrent))
    params.save_path = str(folder)
    params.flags &= ~(lt.torrent_flags.auto_managed | lt.torrent_flags.paused)
    params.flags |= lt.torrent_flags.apply_ip_filter | lt.torrent_flags.disable_dht | lt.torrent_flags.disable_lsd
    if race:
        params.flags |= lt.torrent_flags.disable_pex
    handle = session.add_torrent(params)
    deadline = time.monotonic() + 5
    state = lt.torrent_status.seeding if sending else lt.torrent_status.downloading
    while not session.listen_port() or handle.status().state != state:
        if time.monotonic() >= deadline:
            raise TimeoutError("libtorrent did not start on IPv4 loopback")
        time.sleep(0.01)

    ports = folder / "ports"
    finished = folder / "finished"
    verified = folder / "verified"
    observed = False
    command = [str(executable), role, str(session.listen_port())]
    with subprocess.Popen(command, cwd=folder) as peer:
        try:
            deadline = time.monotonic() + 25
            while peer.poll() is None:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"libtorrent {role} did not finish")
                if relay:
                    if ports.exists():
                        for port in ports.read_text().split():
                            handle.connect_peer(("127.0.0.1", int(port)), 0, 0)
                        ports.unlink()
                    if race and not observed:
                        peers = handle.get_peer_info()
                        if len(peers) == 2 and all("NimCPS" in str(p.client) for p in peers):
                            (folder / "negotiated").touch()
                            observed = True
                    if finished.exists():
                        finished.unlink()
                        handle.pause()
                else:
                    if not observed:
                        observed = any(p.flags & lt.peer_info.holepunched for p in handle.get_peer_info())
                    if not sending and not verified.exists() and handle.status().is_seeding:
                        verified.touch()
                time.sleep(0.002)
            if peer.returncode:
                raise subprocess.CalledProcessError(peer.returncode, command)
            if race:
                if not observed or (folder / "received" / "payload.bin").read_bytes() != data:
                    raise AssertionError("CPS did not receive the exact payload through the winning stream")
                print(f"PASS: DHT without PEX, libtorrent relay, {RACES[role]}, {len(data):,} bytes verified")
            elif relay:
                print("PASS: libtorrent relayed PEX and BEP 55 between two CPS peers")
            elif sending:
                if (folder / "received" / "payload.bin").read_bytes() != data:
                    raise AssertionError("CPS did not receive the exact payload")
                print(f"PASS: CPS verified {len(data):,} bytes from libtorrent through a 64 KiB uTP window")
            else:
                if not verified.exists() or (folder / "payload.bin").read_bytes() != data:
                    raise AssertionError("libtorrent did not verify the exact payload")
                print(f"PASS: libtorrent verified {len(data):,} bytes over direct uTP"
                      + (" (holepunched flag observed)" if observed else ""))
        finally:
            if peer.poll() is None:
                peer.kill()
                peer.wait()
            session.remove_torrent(handle)


if __name__ == "__main__":
    print(f"Using libtorrent {lt.__version__}", flush=True)
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        executable = root / "interop"
        subprocess.run(["nim", "c", "--hints:off", "--threads:on", "--mm:atomicArc",
                        "--parallelBuild:2", f"--nimcache:{root / 'cache'}", f"--out:{executable}",
                        "tests/bittorrent/interop_holepunch.nim"], cwd=ROOT, check=True)
        for role in ("target", "sender", "relay", *RACES):
            with tempfile.TemporaryDirectory(dir=root) as folder:
                run(executable, role, Path(folder))
