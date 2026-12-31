import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from unittest.mock import Mock, call
from urllib.error import URLError

import pytest

import runner
from runner import RunnerProgressClient, RunnerProgressConfig, RunnerProgressError

REQUEST = {"id": "r1", "identification": "demo", "data": {}, "services": []}


def client(name, sender, getter=None):
    cfg = RunnerProgressConfig("https://demo.example", name, "fictional")
    return RunnerProgressClient(cfg, managed=True, sender=sender, getter=getter)


@pytest.fixture
def delay(monkeypatch):
    sleep = Mock()
    monkeypatch.setattr("runner._client.time.sleep", sleep)
    return sleep


@pytest.mark.parametrize("missing", ["progress_url", "execution_id", "token"])
def test_missing_config(missing):
    values = dict(progress_url="https://demo.example", execution_id="one", token="x")
    values[missing] = " "
    with pytest.raises(RunnerProgressError):
        RunnerProgressClient(RunnerProgressConfig(**values), managed=True)


def test_timeout_after_commit_replays_one_unit(delay):
    recorded = {}
    calls = []

    def send(url, payload, headers, timeout):
        calls.append(payload)
        item = payload["items"][0]
        key = (item["serviceItemCode"], item["unitKey"])
        if key not in recorded:
            recorded[key] = item["value"]
            payload.clear()
            raise TimeoutError()
        assert recorded[key] == item["value"]
        return 200, {}

    sdk = client("timeout", send)
    result = sdk.add_transaction_item(
        transaction_id="id",
        status="success",
        service_item_code="S",
        unit_key="U",
        value={"result": 1},
    )
    assert result.seq == 0
    assert recorded == {("S", "U"): {"result": 1}}
    assert len(calls) == 2 and calls[1]["seq"] == 0
    delay.assert_called_once_with(0.25)


def test_bounded_retries_keep_event_identity(delay):
    send = Mock(
        side_effect=[(429, None), ConnectionResetError(), (503, None), (200, {})]
    )
    sdk = client("retry", send)
    with pytest.raises(RunnerProgressError, match="503"):
        sdk.report_transaction(key="job")
    assert send.call_args_list == [send.call_args] * 3
    assert delay.call_args_list == [call(0.25), call(0.5)]
    assert sdk.report_transaction(key="job").seq == 1


@pytest.mark.parametrize("code", [400, 401, 403, 409])
def test_no_retry_or_sensitive_error(code, delay):
    send = Mock(return_value=(code, {"error": "fictional"}))
    sdk = client("reject", send)
    with pytest.raises(RunnerProgressError, match=str(code)) as exc:
        sdk.create_transaction(key="job")
    assert "fictional" not in str(exc.value)
    assert "fictional" not in repr(sdk.config)
    send.assert_called_once()
    delay.assert_not_called()


def test_original_exception_survives_cleanup_and_context_restores():
    send = Mock(side_effect=[(200, {"transaction": {"id": "tx"}}), (403, None)])
    original = RuntimeError("business")
    previous = runner.get_default_client()
    with pytest.raises(RuntimeError) as raised:
        with runner.execution_context(client("cleanup", send)):
            with runner.main_transaction(key="job"):
                raise original
    assert raised.value is original
    assert runner.get_default_client() is previous
    assert send.call_args.args[1]["status"] == "failed"


def test_read_retries_and_rejects_ambiguous_delivery(delay):
    get = Mock(
        side_effect=[
            ConnectionResetError(),
            (200, REQUEST),
            (200, {"delivered": "false"}),
        ]
    )
    sdk = client("read", Mock(), get)
    assert sdk.get_current_request() == REQUEST
    delay.assert_called_once_with(0.25)
    with pytest.raises(RunnerProgressError):
        sdk.is_delivered(service_item_code="S", unit_key="U")


def test_unsequenced_posts_are_not_replayed(delay):
    send = Mock(side_effect=TimeoutError())
    sdk = client("unsafe", send)

    with pytest.raises(RunnerProgressError):
        sdk.renew()
    with pytest.raises(RunnerProgressError):
        sdk.set_completion_status("success")
    assert send.call_count == 2
    delay.assert_not_called()


def test_local_compatibility_and_status_values(delay):
    assert runner.RequestEventStatus.SUCESSO.value == "sucesso"
    assert runner.RequestEventStatus("erro") is runner.RequestEventStatus.ERRO
    sender = Mock(side_effect=URLError("offline"))
    sdk = RunnerProgressClient(
        RunnerProgressConfig("http://localhost", "local", "test"), sender=sender
    )
    assert not sdk.add_transaction_item(
        transaction_id="tx", status="success", value=1
    ).ok
    assert sender.call_args.args[1]["items"] == [{"status": "success", "value": 1}]
    sender.assert_called_once()
    delay.assert_not_called()


def test_invalid_inputs_and_acknowledgements():
    send = Mock(return_value=(200, {}))
    sdk = client("invalid", send)
    with pytest.raises(ValueError):
        sdk.report_transaction(
            key="job", item={"status": "success", "value": 1, "serviceItemCode": "S"}
        )
    with pytest.raises(ValueError):
        sdk.complete(status="stopped", output_data={})
    send.assert_not_called()
    with pytest.raises(RunnerProgressError):
        sdk.create_transaction(key="job")
    with pytest.raises(RunnerProgressError):
        sdk.complete(status="error", output_data={})


def test_http_contract(delay):
    calls = []
    replies = iter(
        [
            (429, None),
            (200, REQUEST),
            (200, {"delivered": False}),
            (200, {"transaction": {"id": "tx/1"}}),
            (200, {}),
            (200, {"expiresAt": "2030-01-01T00:00:00Z"}),
            (200, {"ok": True}),
            (401, None),
        ]
    )

    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            calls.append(
                (
                    self.command,
                    self.path,
                    self.headers["Authorization"],
                    json.loads(data) if data else None,
                )
            )
            code, body = next(replies)
            self.send_response(code)
            self.end_headers()
            self.wfile.write(
                json.dumps(body).encode() if body is not None else b"unavailable"
            )

        do_GET = do_POST = handle_request

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            cfg = RunnerProgressConfig(
                f"http://127.0.0.1:{server.server_port}/api/", "a/b", "demo"
            )
            with runner.execution_context(RunnerProgressClient(cfg, managed=True)):
                assert runner.get_current_request() == REQUEST
                assert not runner.is_delivered(service_item_code="A B", unit_key="u&2")
                tx = runner.create_transaction(key="job", request_id="r1")
                assert tx.addItem(
                    status="success", value=1, service_item_code="A B", unit_key="u&2"
                ).ok
                assert runner.renew()["expiresAt"]
                assert runner.complete(status="success", output_data={"result": 1}) == {
                    "ok": True
                }
                with pytest.raises(RunnerProgressError, match="401"):
                    runner.get_current_request()
        finally:
            server.shutdown()
            thread.join(2)
    prefix = "/api/internal/executions/a%2Fb/"
    assert [(method, path) for method, path, _, _ in calls] == [
        ("GET", prefix + "request"),
        ("GET", prefix + "request"),
        ("GET", prefix + "delivery?serviceItemCode=A+B&unitKey=u%262"),
        ("POST", prefix + "transactions"),
        ("POST", prefix + "transactions/tx%2F1/items"),
        ("POST", prefix + "renew"),
        ("POST", prefix + "complete"),
        ("GET", prefix + "request"),
    ]
    assert all(auth == "Bearer demo" for _, _, auth, _ in calls)
    assert calls[3][3]["request_id"] == "r1"
    assert calls[4][3]["items"] == [
        {"status": "success", "value": 1, "serviceItemCode": "A B", "unitKey": "u&2"}
    ]
    assert calls[6][3] == {"status": "success", "outputData": {"result": 1}}


def test_repeated_completion_keeps_output(delay):
    send = Mock(side_effect=[TimeoutError(), (200, {"ok": True})])
    sdk = client("complete", send)
    assert sdk.complete(status="success", output_data={"key": 1})["ok"]
    assert send.call_args_list == [send.call_args] * 2


def test_managed_workers_isolate_requests_and_recover_after_failure():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2, timeout=5)

    def job(name):
        previous = runner.get_default_client()
        get = Mock(return_value=(200, {**REQUEST, "id": name, "data": None}))
        send = Mock(return_value=(200, {"transaction": {"id": name}}))
        cfg = RunnerProgressConfig("https://demo.example", name, "test-" + name)
        sdk = RunnerProgressClient(cfg, managed=True, getter=get, sender=send)
        try:
            with runner.execution_context(sdk):
                barrier.wait()
                request = runner.get_current_request()
                assert request["id"] == name
                tx = runner.create_transaction(key="job", request_id=request["id"])
                tx.add_items(
                    [
                        {
                            "serviceItemCode": "S",
                            "unitKey": "U",
                            "status": "success",
                            "value": name,
                        }
                    ]
                )
                assert [c.args[1]["seq"] for c in send.call_args_list] == [0, 1]
                for event in get.call_args_list + send.call_args_list:
                    assert event.args[2]["Authorization"] == "Bearer test-" + name
                    assert "/executions/" + name + "/" in event.args[0]
                if name == "B1":
                    raise RuntimeError("interrupted")
        finally:
            assert runner.get_default_client() is previous

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = [pool.submit(job, name) for name in ("A1", "B1")]
        first.result(timeout=10)
        with pytest.raises(RuntimeError, match="interrupted"):
            second.result(timeout=10)
        pending = [pool.submit(job, name) for name in ("C1", "A2")]
        for future in pending:
            future.result(timeout=10)


def test_pending_units_threaded():
    from concurrent.futures import ThreadPoolExecutor

    units = [
        {"unitKey": k, "serviceItemCode": "CND_CNDT", "input": {}} for k in ("a", "b")
    ]
    calls = []

    def send(url, payload, headers, timeout):
        calls.append(payload)
        return 200, {"transaction": {"id": "tid"}}

    sdk = client("units", send, lambda *args: (200, dict(REQUEST, pendingItems=units)))
    a, b = sdk.pending_items()
    tx = sdk.create_transaction(key="docs")
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(tx.success, a, {}), pool.submit(tx.fail, b, "TIMEOUT")]
        for job in jobs:
            job.result()
    assert [x["seq"] for x in calls] == [0, 1, 2]
    assert {x["items"][0]["unitKey"] for x in calls[1:]} == {"a", "b"}
