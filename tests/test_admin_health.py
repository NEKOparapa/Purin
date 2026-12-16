import asyncio
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import aiohttp
import pytest

from purin.agent import AgentContext, AssistantMessage, ModelEvent
from purin.application.models import ModelSet
from purin.application.service import ConversationService
from purin.config.models import AppConfig
from purin.events.core import Device
from purin.events.storage.sqlite import SQLiteStore


class _Model:
    async def stream(self, context: AgentContext) -> AsyncIterator[ModelEvent]:
        yield AssistantMessage(text="private reply")


def _service(tmp_path: Path, store: SQLiteStore, *, vault: bool = False) -> ConversationService:
    cfg = AppConfig.model_validate({
        "interfaces": {"http": {"enabled": True, "port": 0, "admin": {"enabled": True}}},
        "tools": {"cwd": ".", "enabled": [], "web": {"enabled": False}},
        "events": {
            "memory": {"user_dirs": {"private-user": "vault"} if vault else {}},
            "perception": {
                "audio": {"storage_path": "audio"},
                "image": {"storage_path": "images"},
            },
        },
    })
    return ConversationService(cfg, ModelSet(_Model(), {}), store, base_dir=tmp_path)


def test_admin_health_is_private_and_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    password = "private-admin-password"
    monkeypatch.setenv("PURIN_ADMIN_PASSWORD", password)

    async def run(store: SQLiteStore) -> None:
        service = _service(tmp_path, store)
        scheduler = service.scheduler
        service.gateway.register_device(Device(device_id="private-phone", user_id="private-user"))
        service.gateway.register_conversation("private-room", "private-user")
        endpoint = service.gateway.conversation.connect("private-phone", "private-room")
        job = await endpoint.send("private request")
        assert job.job_id is not None
        assert scheduler.health()["queued_jobs"] == 1
        async with service, aiohttp.ClientSession() as client:
            assert service.http is not None
            host, port = service.http.addresses[0]
            base = f"http://{host}:{port}"
            trusted = {"X-Forwarded-Proto": "https"}
            async with client.get(f"{base}/health") as response:
                assert await response.json() == {"status": "ok"}
            url = f"{base}/admin/health"
            async with client.get(url, headers=trusted, allow_redirects=False) as response:
                assert response.status == 303
                assert response.headers["Location"] == "/admin/login"
            async with client.post(
                f"{base}/admin/login", data={"password": password},
                headers={**trusted, "Origin": f"https://{host}:{port}"}, allow_redirects=False,
            ) as response:
                cookie = response.cookies["__Host-purin-admin"].value
            signed_in = {**trusted, "Cookie": f"__Host-purin-admin={cookie}"}
            async with asyncio.timeout(5):
                assert (await scheduler.wait(job.job_id)).status == "completed"
            async with client.get(url, headers=signed_in) as response:
                assert response.status == 200
                assert response.headers["Cache-Control"] == "private, no-store"
                data = await response.json()
                assert "private" not in str(data)
                assert data["status"] == "ok" and data["scheduler"] == "running"
                assert data["workers"] == {"memory": "disabled", "perception": "disabled"}
                assert data["queued_jobs"] == data["active_runs"] == 0
                assert data["pending_outputs"] == 1
            (output,) = store.outputs.pending_outputs()
            store.outputs.mark_output_delivered(output.output_id)
            assert scheduler.health()["pending_outputs"] == 0
            with patch.object(store, "scheduler_status", side_effect=sqlite3.Error("private")):
                async with client.get(url, headers=signed_in) as response:
                    assert response.status == 503
                    assert await response.json() == {"error": "runtime_health_unavailable"}
            await scheduler.aclose()
            async with client.get(url, headers=signed_in) as response:
                assert response.status == 503
                assert (await response.json())["scheduler"] == "stopped"

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))


def test_health_counts_use_one_read_only_indexed_query(tmp_path: Path) -> None:
    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        store.sessions.acquire_scheduler("owner")
        assert store.scheduler_status("other") == (False, 0, 0)
        sql: list[str] = []
        store._connection.set_trace_callback(sql.append)
        assert store.scheduler_status("owner") == (True, 0, 0)
        store._connection.set_trace_callback(None)
        (statement,) = sql
        assert statement.startswith("SELECT")
        plan = store._connection.execute("EXPLAIN QUERY PLAN " + statement)
        details = " ".join(row["detail"] for row in plan)
        assert "dispatch_ready" in details
        assert "outputs_pending_device" in details


def test_health_observes_supervisor_and_account_backoff(tmp_path: Path) -> None:
    async def run(store: SQLiteStore) -> None:
        scheduler = _service(tmp_path, store, vault=True).scheduler
        memory, perception = scheduler.memory_worker, scheduler.perception_worker
        assert memory and perception
        failed = asyncio.Event()

        async def fail_check(user: str, owner_id: str) -> float:
            failed.set()
            raise RuntimeError("private")

        with (
            patch.object(memory, "_next_check", side_effect=fail_check),
            patch.object(perception, "run", side_effect=RuntimeError("private")),
        ):
            async with scheduler:
                await asyncio.wait_for(failed.wait(), timeout=2)
                snapshot = scheduler.health()
                assert snapshot["status"] == "degraded"
                assert snapshot["workers"] == {
                    "memory": "retrying", "perception": "retrying", "support": "running"
                }
                assert "private" not in str(snapshot)
        assert not memory.retrying
        assert scheduler.health()["workers"] == {
            "memory": "stopped", "perception": "stopped", "support": "stopped"
        }

    with SQLiteStore(records_storage_path=tmp_path / "records") as store:
        asyncio.run(run(store))


def test_health_reports_lease_loss_before_dispatcher_stops(tmp_path: Path) -> None:
    async def run() -> None:
        now = datetime(2026, 1, 1, tzinfo=UTC)
        with SQLiteStore(clock=lambda: now, records_storage_path=tmp_path) as store:
            scheduler = _service(tmp_path, store).scheduler
            async with scheduler:
                assert scheduler.health()["scheduler"] == "running"
                now += timedelta(seconds=scheduler.lease_seconds)
                store.sessions.acquire_scheduler("successor")
                snapshot = scheduler.health()
                assert snapshot["scheduler"] == "lease_lost"
                assert snapshot["status"] == "unavailable"
            assert store.scheduler_status("successor")[0]

    asyncio.run(run())
