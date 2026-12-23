"""Optional BEP 52 / hybrid transfers against libtorrent 2.x over IPv4 loopback."""

from pathlib import Path
import random
import subprocess
import tempfile
import time

import libtorrent as lt


ROOT = Path(__file__).resolve().parents[2]
PIECE = 65_536


def session_on_loopback(encrypted=False):
    policy = int(lt.enc_policy.forced if encrypted else lt.enc_policy.disabled)
    session = lt.session({
        "listen_interfaces": "127.0.0.1:0", "outgoing_interfaces": "127.0.0.1",
        "allow_multiple_connections_per_ip": True,
        "enable_dht": False, "dht_bootstrap_nodes": "", "enable_lsd": False,
        "enable_upnp": False, "enable_natpmp": False,
        "enable_outgoing_utp": False, "enable_incoming_utp": False,
        "in_enc_policy": policy, "out_enc_policy": policy,
    })
    allowed = lt.ip_filter()
    allowed.add_rule("0.0.0.0", "126.255.255.255", 1)
    allowed.add_rule("127.0.0.2", "255.255.255.255", 1)
    allowed.add_rule("::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", 1)
    session.set_ip_filter(allowed)
    return session


def run(executable, mode, hybrid, folder, large=False, encrypted=False):
    name = "hybrid" if hybrid else "v2"
    source, target = folder / "reference", folder / "cps"
    if mode == "seed":
        source, target = target, source
    rng = random.Random(52)
    piece = 16_384 if large else PIECE
    # 513 pieces require two aligned hash ranges and a singleton tail.
    # Test proof omission against an independent picker and Merkle tree.
    count = 512 if large else 2
    payload = {
        "demo/a": b"short first file",
        "demo/b": rng.randbytes(count * piece + 213),
        "demo/sub/c": rng.randbytes(piece - 100),
        "demo/z": b"",
    }
    for path, data in payload.items():
        (source / path).parent.mkdir(parents=True, exist_ok=True)
        (source / path).write_bytes(data)
    if hasattr(lt, "create_file_entry"):
        files = [lt.create_file_entry(path, len(data)) for path, data in payload.items()]
    else:
        files = lt.file_storage()
        for path, data in payload.items():
            files.add_file(path, len(data))
    creator = lt.create_torrent(files, piece, 0 if hybrid else lt.create_torrent.v2_only)
    lt.set_piece_hashes(creator, str(source))
    torrent = folder / "local.torrent"
    torrent.write_bytes(lt.bencode(creator.generate()))
    info = lt.torrent_info(str(torrent))
    uri = lt.make_magnet_uri(info)
    if mode == "legacy":
        uri = "magnet:?xt=urn:btih:" + str(info.info_hashes().v1)
    if mode == "seed":
        params = lt.parse_magnet_uri(uri)
    else:
        params = lt.add_torrent_params()
        params.ti = info
    params.save_path = str(folder / "reference")
    params.flags &= ~(lt.torrent_flags.auto_managed | lt.torrent_flags.paused)
    params.flags |= (lt.torrent_flags.apply_ip_filter | lt.torrent_flags.disable_dht |
                     lt.torrent_flags.disable_lsd | lt.torrent_flags.disable_pex)
    session = session_on_loopback(encrypted)
    handle = session.add_torrent(params)
    deadline = time.monotonic() + 5
    while not session.listen_port() or (mode != "seed" and not handle.status().is_seeding):
        if time.monotonic() >= deadline:
            raise TimeoutError("libtorrent did not start")
        time.sleep(0.01)

    command = [str(executable), mode, str(session.listen_port()), uri]
    with subprocess.Popen(command, cwd=folder) as peer:
        try:
            deadline = time.monotonic() + 20
            port = folder / "port"
            verified = folder / "verified"
            connected = False
            while peer.poll() is None:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"{name} {mode} did not finish")
                if mode == "seed":
                    if not connected and port.exists() and port.stat().st_size:
                        handle.connect_peer(("127.0.0.1", int(port.read_text())), 0, 0)
                        connected = True
                    if not verified.exists() and handle.status().is_seeding:
                        verified.touch()
                time.sleep(0.01)
            if peer.returncode:
                raise subprocess.CalledProcessError(peer.returncode, command)
            if mode == "preview":
                assert not target.exists()
            else:
                for path, data in payload.items():
                    assert (target / path).read_bytes() == data, path
                assert not (target / "demo/.pad").exists()
            transport = "encrypted" if encrypted else "plaintext"
            print(f"PASS: libtorrent {name} {mode} ({count + 1} pieces, {transport})", flush=True)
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
                        "tests/bittorrent/interop_v2.nim"], cwd=ROOT, check=True)
        for hybrid in (False, True):
            for mode in ("file", "preview", "magnet", "seed", "legacy"):
                if not hybrid and mode == "legacy":
                    continue
                with tempfile.TemporaryDirectory(dir=root) as folder:
                    run(executable, mode, hybrid, Path(folder))
        for mode in ("preview", "seed"):
            with tempfile.TemporaryDirectory(dir=root) as folder:
                run(executable, mode, False, Path(folder), large=True)
        with tempfile.TemporaryDirectory(dir=root) as folder:
            run(executable, "seed", False, Path(folder), encrypted=True)
        with tempfile.TemporaryDirectory(dir=root) as folder:
            run(executable, "alternate", True, Path(folder), encrypted=True)
