import errno
import socket
import ssl
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import BaseRequestHandler, ThreadingTCPServer
from threading import Event, Thread
from unittest.mock import Mock
from urllib.error import URLError

import pytest

from runner import RunnerProgressClient, RunnerProgressConfig, RunnerProgressError


def client(name, sender=None, url="https://demo.example"):
    config = RunnerProgressConfig(url, name, "demo", timeout=2.0)
    return RunnerProgressClient(config, managed=True, sender=sender)


@contextmanager
def serving(server):
    with server:
        worker = Thread(target=server.serve_forever, args=(0.02,))
        worker.start()
        try:
            yield server.server_address[1]
        finally:
            server.shutdown()
            worker.join(3)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.setattr("runner._client.time.sleep", Mock())


@pytest.mark.parametrize("operation", ["item", "complete"])
def test_socket_read_timeout_replays_identical_bytes(operation):
    bodies = []
    release = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            if len(bodies) == 1:
                release.wait(15)
                return
            self.send_response_only(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

    with serving(ThreadingHTTPServer(("127.0.0.1", 0), Handler)) as port:
        sdk = client(operation, url=f"http://127.0.0.1:{port}")
        try:
            if operation == "item":
                assert sdk.add_transaction_item(
                    transaction_id="t",
                    status="success",
                    value=1,
                    service_item_code="S",
                    unit_key="U",
                ).ok
            else:
                assert sdk.complete(status="success", output_data={"n": 1})["ok"]
        finally:
            release.set()
    assert len(bodies) == 2 and bodies[0] == bodies[1]


def test_disconnect_during_tls_handshake():
    from runner._client import _managed_post

    attempts = []
    errors = []

    def send(*args):
        try:
            return _managed_post(*args)
        except OSError as exc:
            errors.append(repr(exc))
            raise

    class Drop(BaseRequestHandler):
        def handle(self):
            self.request.settimeout(2)
            attempts.append(self.request.recv(4096))
            self.request.shutdown(socket.SHUT_WR)

    with serving(ThreadingTCPServer(("127.0.0.1", 0), Drop)) as port:
        with pytest.raises(RunnerProgressError):
            client("tls", send, url=f"https://127.0.0.1:{port}").complete(
                status="success", output_data={}
            )
    assert len(attempts) == 3, errors


def test_openssl_unexpected_eof():
    error = ssl.SSLError()
    error.reason = "UNEXPECTED_EOF_WHILE_READING"
    send = Mock(side_effect=[URLError(error), (200, {"ok": True})])
    assert client("eof", send).complete(status="success", output_data={})["ok"]
    assert send.call_count == 2


@pytest.mark.parametrize(
    "error, attempts",
    [
        (socket.timeout(), 3),
        (socket.gaierror(socket.EAI_AGAIN, "dns"), 3),
        (OSError(errno.ENETUNREACH, "offline"), 3),
        (ssl.SSLEOFError(), 3),
        (ssl.SSLZeroReturnError(), 3),
        (ssl.SSLCertVerificationError(), 1),
        (socket.gaierror(socket.EAI_NONAME, "dns"), 1),
        (PermissionError(), 1),
    ],
)
def test_wrapped_network_errors(error, attempts):
    send = Mock(side_effect=URLError(error))
    with pytest.raises(RunnerProgressError):
        client("network", send).complete(status="success", output_data={})
    assert send.call_count == attempts


def test_completion_waits_for_replay_across_clients(monkeypatch):
    waiting, release, started, completed = (Event() for _ in range(4))
    order = []

    def pause(_):
        waiting.set()
        assert release.wait(15)

    def send(url, payload, headers, timeout):
        order.append(url.split("/")[-1])
        if len(order) == 1:
            return 503, None
        if url.endswith("/complete"):
            completed.set()
        return 200, {"ok": True}

    def finish():
        started.set()
        return client("ordered", send).complete(status="success", output_data={})

    monkeypatch.setattr("runner._client.time.sleep", pause)
    with ThreadPoolExecutor(2) as pool:
        event = pool.submit(client("ordered", send).report_transaction, key="task")
        try:
            assert waiting.wait(3)
            done = pool.submit(finish)
            assert started.wait(3)
            assert not completed.wait(0.1)
        finally:
            release.set()
        assert event.result(timeout=3).ok and done.result(timeout=3)["ok"]
    assert order == ["transactions", "transactions", "complete"]


def test_invalid_metadata_and_alias_fallback():
    send = Mock(return_value=(200, {}))
    sdk = client("alias", send)
    with pytest.raises(ValueError):
        sdk.report_transaction(key="job", metadata={"n": float("nan")})
    send.assert_not_called()
    item = dict(
        status="success", value=1, unit_key=None, unitKey="U", serviceItemCode="S"
    )
    assert sdk.add_transaction_items(transaction_id="t", items=[item]).seq == 0
    assert send.call_args.args[1]["items"][0]["unitKey"] == "U"
