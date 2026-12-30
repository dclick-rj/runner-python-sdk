import asyncio
import os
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


def test_reusing_config_starts_fresh_and_propagates_to_thread(monkeypatch):
    monkeypatch.setattr(_client, "_send_json", Mock(return_value=(200, {})))
    settings = config("worker")
    for _ in range(2):
        with runner.execution_context(settings) as client:
            assert asyncio.run(asyncio.to_thread(runner.get_default_client)) is client
            assert runner.report_transaction(key="batch").seq == 0
