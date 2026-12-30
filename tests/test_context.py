import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import replace
from threading import Event, Lock
from unittest.mock import Mock

import pytest

import runner
from runner import _client


def config(name):
    return runner.RunnerProgressConfig(
        progress_url=f"https://{name}.example.org",
        execution_id=f"run-{name}",
        token=f"test-{name}",
    )


def test_interleaved_executions_keep_their_own_transport_and_sequence():
    async def run(name):
        sender = Mock(return_value=(200, {"transaction": {"id": name}}))
        client = runner.RunnerProgressClient(config(name), sender=sender)
        with runner.execution_context(client):
            tx = runner.create_transaction(key="batch")
            await asyncio.sleep(0)
            tx.add_item(status="success", value=name)
            runner.finish_transaction(key="batch", status="success")
            runner.set_completion_status("success")

        base = f"https://{name}.example.org/internal/executions/run-{name}"
        calls = [call.args for call in sender.call_args_list]
        assert [args[0] for args in calls] == [
            f"{base}/transactions",
            f"{base}/transactions/{name}/items",
            f"{base}/transactions",
            f"{base}/completion-status",
        ]
        assert [args[1].get("seq") for args in calls] == [0, 1, 2, None]
        assert all(args[2]["Authorization"] == f"Bearer test-{name}" for args in calls)

    async def main():
        await asyncio.gather(run("a"), run("b"))

    asyncio.run(main())


def test_nested_error_restores_outer_client_and_legacy_environment(monkeypatch):
    monkeypatch.setenv("RUNNER_PROGRESS_URL", "https://legacy.example.org")
    monkeypatch.setenv("RUNNER_PROGRESS_TOKEN", "test-legacy")
    monkeypatch.delenv("RUNNER_PROGRESS_EXECUTION_ID", raising=False)
    monkeypatch.setenv("RUNNER_EXECUTION_ID", "run-legacy")
    monkeypatch.setattr(_client, "_default_client", None)
    sender = Mock(return_value=(200, {}))
    monkeypatch.setattr(_client, "_send_json", sender)
    legacy = runner.get_default_client()
    assert legacy.config == config("legacy")
    assert runner.create_transaction(key="first").creation_result.seq == 0

    with runner.execution_context(config("outer")) as outer:
        assert runner.report_transaction(key="batch").seq == 0
        failing = runner.RunnerProgressClient(
            config("inner"),
            sender=Mock(side_effect=OSError("offline")),
            raise_on_error=True,
        )
        with pytest.raises(runner.RunnerProgressError, match="offline"):
            with runner.execution_context(failing):
                assert os.environ["RUNNER_PROGRESS_TOKEN"] == "test-legacy"
                runner.create_transaction(key="inner")
        assert runner.get_default_client() is outer
        assert runner.report_transaction(key="batch").seq == 1

    assert runner.get_default_client() is legacy
    assert runner.create_transaction(key="last").creation_result.seq == 1


class Receiver:
    def __init__(self):
        self.last = {}
        self.lock = Lock()

    def __call__(self, url, payload, headers, timeout):
        endpoint = url.split("/transactions")[0]
        with self.lock:
            if payload["seq"] <= self.last.get(endpoint, -1):
                return 409, {"error": "stale_sequence"}
            self.last[endpoint] = payload["seq"]
        return 200, {"transaction": {"id": "tx"}}


def test_reopening_execution_continues_after_item_and_token_change(monkeypatch):
    monkeypatch.setattr(_client, "_send_json", Receiver())
    settings = config("reopen")
    with runner.execution_context(settings):
        tx = runner.create_transaction(key="batch")
        assert tx.creation_result.seq == 0
        assert tx.add_item(status="success", value="a").ok

    renewed = replace(settings, progress_url=settings.progress_url + "/", token="new")
    with runner.execution_context(renewed):
        result = runner.report_transaction(key="batch")
        assert result.ok and result.seq == 2


def test_default_and_context_order_sends_without_blocking_other_runs(monkeypatch):
    receiver = Receiver()
    entered, release, started, overtook = (Event() for _ in range(4))
    settings = config("shared")

    def sender(url, payload, headers, timeout):
        if payload["transactionKey"] == "first":
            entered.set()
            if not release.wait(5):
                raise TimeoutError
        elif payload["transactionKey"] == "second":
            overtook.set()
        return receiver(url, payload, headers, timeout)

    monkeypatch.setattr(_client, "_send_json", sender)
    monkeypatch.setattr(
        _client, "_default_client", runner.RunnerProgressClient(settings)
    )

    def report(cfg, key):
        with runner.execution_context(cfg):
            started.set()
            return runner.report_transaction(key=key)

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(runner.report_transaction, key="first")
        try:
            assert entered.wait(2)
            second = pool.submit(report, settings, "second")
            assert started.wait(2)
            for other in (
                replace(settings, execution_id="other"),
                replace(settings, progress_url="https://other.example.org"),
            ):
                result = pool.submit(report, other, "other").result(timeout=2)
                assert result.ok and result.seq == 0
            assert not overtook.wait(0.1)
        finally:
            release.set()
        results = [first.result(), second.result()]
        assert all(result.ok for result in results)
        assert [result.seq for result in results] == [0, 1]


def test_reused_worker_only_sees_explicitly_copied_context(monkeypatch):
    default = runner.RunnerProgressClient(config("fallback"), sender=Receiver())
    monkeypatch.setattr(_client, "_default_client", default)

    async def run():
        loop = asyncio.get_running_loop()
        get = runner.get_default_client
        with ThreadPoolExecutor(max_workers=1) as pool:
            for name in ("one", "two"):
                with runner.execution_context(config(name)) as client:
                    assert await asyncio.to_thread(get) is client
                    assert pool.submit(copy_context().run, get).result() is client
                    assert pool.submit(get).result() is default
                    copied = await loop.run_in_executor(pool, copy_context().run, get)
                    assert copied is client
                    assert await loop.run_in_executor(pool, get) is default

    asyncio.run(run())
