"""Opt-in HTTPS interoperability test. Requires Python 3 and the OpenSSL CLI.

Run python3 tests/bittorrent/interop_https.py from the package root. The test
double speaks only the expected proxy preamble, then acts as the destination
TLS server on the same connection. It never dials or resolves any address.
"""

import argparse
import base64
import http.client
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parents[2]
ORIGINS = ["tracker.localhost", "tracker.localhost", "seed.localhost", "cdn.localhost",
           "other.localhost", "other.localhost"]


def certificate(folder):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=folder, check=True, capture_output=True,
                       env=dict(os.environ, HOME=str(folder)))

    options = ["-newkey", "rsa:2048", "-nodes", "-sha256"]
    openssl("req", "-x509", *options, "-days", "1", "-subj", "/CN=Temporary fixture CA",
            "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-new", *options, "-subj", "/CN=tracker.localhost",
            "-keyout", "origin.key", "-out", "origin.csr")
    (folder / "extensions").write_text(
        "basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n"
        "subjectAltName=DNS:tracker.localhost,DNS:seed.localhost,DNS:cdn.localhost\n")
    openssl("x509", "-req", "-in", "origin.csr", "-days", "1", "-sha256", "-CA", "ca.pem",
            "-CAkey", "ca.key", "-CAcreateserial", "-extfile", "extensions", "-out", "origin.pem")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(folder / "origin.pem", folder / "origin.key")
    ctx.set_alpn_protocols(["http/1.1"])
    return ctx


def negotiate(sock, proxy, host, port):
    with sock.makefile("rb") as reader:
        if proxy == "http":
            address = f"{host}:{port}"
            assert reader.readline() == f"CONNECT {address} HTTP/1.1\r\n".encode()
            headers = http.client.parse_headers(reader)
            assert headers["Host"] == address
            auth = base64.b64encode(b"test:fixture").decode()
            assert headers["Proxy-Authorization"] == "Basic " + auth
            sock.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        else:
            assert reader.read(3) == b"\x05\x01\x02"
            sock.sendall(b"\x05\x02")
            credentials = b"\x01\x04test\x07fixture"
            assert reader.read(len(credentials)) == credentials
            sock.sendall(b"\x01\x00")
            expected = (b"\x05\x01\x00\x03" + bytes([len(host)]) + host.encode() +
                        port.to_bytes(2, "big"))
            assert reader.read(len(expected)) == expected
            sock.sendall(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x1f\x90")


def respond(stream, host, port, index):
    assert stream.selected_alpn_protocol() == "http/1.1"
    with stream.makefile("rb") as reader:
        method, target, version = reader.readline().decode("ascii").split()
        headers = http.client.parse_headers(reader)
    assert method == "GET" and version == "HTTP/1.1"
    assert headers["Host"] == f"{host}:{port}"
    assert "Proxy-Authorization" not in headers
    status, extra = "200 OK", ""
    if index < 2:
        path = "/demo/announce" if index == 0 else "/demo/scrape"
        assert target.startswith(path + "?key=x%2By&info_hash="), target
        query = parse_qs(urlsplit(target).query)
        assert query["info_hash"] == ["\0" * 20]
        if index == 0:
            assert query["event"] == ["started"] and query["port"] == ["0"] and "ipv6" not in query
            body = b"d8:completei7e8:intervali120e5:peers0:e"
        else:
            body = b"d5:filesd20:" + bytes(20) + b"d8:completei17e10:incompletei4eeee"
    else:
        assert headers["Range"] == "bytes=3-10"
        if index == 2:
            assert target == "/demo/a%2Bb?part=one"
            status, body = "307 Temporary Redirect", b""
            extra = "Location: https://cdn.localhost:9443/storage/piece?sig=A%2Fb\r\n"
        else:
            assert target == "/storage/piece?sig=A%2Fb"
            status, body = "206 Partial Content", b"\x00\xffseed\r\n"
            extra = "Content-Range: bytes 3-10/32\r\n"
    stream.sendall((f"HTTP/1.1 {status}\r\n{extra}Connection: close\r\n"
                    f"Content-Length: {len(body)}\r\n\r\n").encode() + body)


def run(folder, executable):
    ctx = certificate(folder)
    sni = []
    ctx.sni_callback = lambda stream, name, context: sni.append(name)
    (folder / "empty").mkdir()
    env = dict(os.environ, SSL_CERT_FILE=str(folder / "ca.pem"),
               SSL_CERT_DIR=str(folder / "empty"), HOME=str(folder))
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(10)
        command = [str(executable), str(server.getsockname()[1])]
        with subprocess.Popen(command, env=env, cwd=folder) as child:
            try:
                for proxy in ("http", "socks5"):
                    # Check the auto-detect and explicit HTTP API pairs.
                    for index in (0, 1, 0, 1, 2, 3, 4, 5):
                        host = ORIGINS[index]
                        port = 9443 if host == "cdn.localhost" else 8443
                        connection, peer = server.accept()
                        with connection:
                            assert peer[0] == "127.0.0.1"
                            connection.settimeout(10)
                            negotiate(connection, proxy, host, port)
                            try:
                                stream = ctx.wrap_socket(connection, server_side=True)
                            except ssl.SSLError:
                                if host != "other.localhost":
                                    raise
                            else:
                                with stream:
                                    assert host != "other.localhost", "unexpected hostname accepted"
                                    respond(stream, host, port, index)
                            assert sni == [host], sni
                            sni.clear()
                if child.wait(timeout=10):
                    raise subprocess.CalledProcessError(child.returncode, command)
            finally:
                if child.poll() is None:
                    child.terminate()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", type=Path, help="already compiled interop_https executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as work:
        folder = Path(work)
        if args.client is None:
            args.client = folder / "interop"
            subprocess.run(["nim", "c", "--hints:off", "--threads:on", "--mm:atomicArc",
                            "--parallelBuild:2", f"--nimcache:{folder / 'cache'}",
                            f"--out:{args.client}", "tests/bittorrent/interop_https.nim"],
                           cwd=ROOT, check=True)
        run(folder, args.client.resolve())
