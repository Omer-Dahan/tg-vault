"""SIGTERM must end live SSE streams and let the process exit promptly."""
import signal
import socket
import subprocess
import sys
import textwrap
import time

import httpx

TOKEN = "t0ken"

SCRIPT = textwrap.dedent("""
    import sys
    from tgvault import api, store
    conn = store.connect(sys.argv[1])
    app = api.create_app(conn=conn, token="t0ken")
    api.serve(app, host="127.0.0.1", port=int(sys.argv[2]))
""")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start(tmp_path, port):
    proc = subprocess.Popen([sys.executable, "-c", SCRIPT, str(tmp_path / "i.db"), str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            r = httpx.get(f"http://127.0.0.1:{port}/api/state", headers={"Authorization": f"Bearer {TOKEN}"})
            if r.status_code == 200:
                return proc
        except httpx.TransportError:
            time.sleep(0.1)
    proc.kill()
    raise AssertionError("server did not start")


def test_sigterm_closes_streams_and_restart_serves(tmp_path):
    port = free_port()
    proc = start(tmp_path, port)
    url = f"http://127.0.0.1:{port}/api/events"
    streams = []
    clients = []
    for _ in range(2):
        c = httpx.Client(timeout=None)
        s = c.stream("GET", url, headers={"Authorization": f"Bearer {TOKEN}"})
        streams.append(s.__enter__())
        clients.append(c)
    t0 = time.time()
    proc.send_signal(signal.SIGTERM)
    try:
        assert proc.wait(timeout=8) in (0, -signal.SIGTERM)
    except subprocess.TimeoutExpired:
        proc.kill()
        raise AssertionError("shutdown hung with live SSE clients")
    assert time.time() - t0 < 8
    for s in streams:
        # (a) the stream ends instead of hanging
        try:
            for _ in s.iter_raw():
                pass  # returns only because the server ended the stream
        except (httpx.StreamClosed, httpx.RemoteProtocolError, httpx.ReadError):
            pass  # the server dropped the connection: also an ended stream
    for c in clients:
        c.close()
    proc2 = start(tmp_path, port)  # (c) a new start serves /api/state again
    proc2.send_signal(signal.SIGTERM)
    assert proc2.wait(timeout=8) in (0, -signal.SIGTERM)
