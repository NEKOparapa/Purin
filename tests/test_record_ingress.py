import asyncio
import hashlib
import os
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path

import pytest

from purin.events.core.types import Device
from purin.events.ingress.gateway import EventGateway
from purin.events.storage.record_payloads import PayloadAttempt
from purin.events.storage.repositories.records import RecordBatchInput, RecordConflict, RecordInput
from purin.events.storage.sqlite import SQLiteStore


def _batch(id: str, *texts: str) -> RecordBatchInput:
    return RecordBatchInput(
        batch_id=id, record_type="document", items=[
            RecordInput(occurred_at=datetime(2026, 12, 1, tzinfo=UTC), content=text)
            for text in texts
        ],
    )


def _gateway(store: SQLiteStore) -> EventGateway:
    gateway = EventGateway(store)
    gateway.register_device(Device(device_id="phone", user_id="owner"))
    gateway.register_conversation("room", "owner")
    return gateway


@pytest.mark.parametrize("in_memory", [True, False])
def test_pending_payload_writes_leave_chat_and_recovery_available(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, in_memory: bool,
) -> None:
    async def exercise() -> None:
        with SQLiteStore(
            ":memory:" if in_memory else tmp_path / "events.sqlite",
            records_storage_path=tmp_path / "payloads",
        ) as store:
            gateway = _gateway(store)
            loop = asyncio.get_running_loop()
            staged = asyncio.Event()
            proceed = threading.Event()
            stage = PayloadAttempt.stage
            main_thread = threading.get_ident()

            def slow_write(attempt: PayloadAttempt, payloads: dict[str, bytes]) -> None:
                assert threading.get_ident() != main_thread
                stage(attempt, payloads)
                loop.call_soon_threadsafe(staged.set)
                assert proceed.wait(3)

            monkeypatch.setattr(PayloadAttempt, "stage", slow_write)
            batch = _batch("one", "a" * 10000)
            upload = asyncio.create_task(gateway.submit_records("phone", batch))
            try:
                async with asyncio.timeout(3):
                    await staged.wait()
                    await store.records.recover_payloads()
                    chat = await gateway.conversation.connect("phone", "room").send("hello")
                    assert chat.job_id and not upload.done()
                    assert not store._connection.in_transaction
            finally:
                proceed.set()
                await upload
            assert store.records.payload(store.records.pending("owner")[0]) == "a" * 10000

    asyncio.run(exercise())


@pytest.mark.parametrize("in_memory", [True, False])
def test_concurrent_retries_mixed_dedup_and_wakeup_on_owner_thread(
    tmp_path: Path, in_memory: bool,
) -> None:
    async def exercise() -> None:
        folder = tmp_path / "payloads"
        with SQLiteStore(
            ":memory:" if in_memory else tmp_path / "events.sqlite", records_storage_path=folder,
        ) as store:
            gateway = _gateway(store)
            calls = []
            owner_thread = threading.get_ident()

            def wake(source, user):
                calls.append((source, user, threading.get_ident(),
                              store._connection.in_transaction))

            gateway.subscribe_wakeups(wake)
            old, new = "a" * 10000, "b" * 10000
            await gateway.submit_records("phone", _batch("original", old))
            mixed = _batch("mixed", old, new, new)
            results = await asyncio.gather(
                *(gateway.submit_records("phone", mixed) for _ in range(3))
            )
            assert all(result.accepted_items == 1 and result.deduplicated_items == 2
                       for result in results)
            with pytest.raises(RecordConflict):
                await gateway.submit_records("phone", _batch("mixed", "different"))
            assert calls == [("record", "owner", owner_thread, False)] * 2
            assert len(list(folder.rglob("*.json"))) == 2
            assert {store.records.payload(item) for item in store.records.pending("owner")} == {
                old, new,
            }

    asyncio.run(exercise())


def test_failed_stage_rolls_back_files_and_batch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async def exercise() -> None:
        folder = tmp_path / "payloads"
        with SQLiteStore(tmp_path / "events.sqlite", records_storage_path=folder) as store:
            gateway = _gateway(store)
            actual_fsync = os.fsync
            count = 0

            def fail_write(fd: int) -> None:
                nonlocal count
                count += 1
                if count == 3:  # manifest and first payload have already reached disk
                    raise OSError("second payload failed")
                actual_fsync(fd)

            batch = _batch("retry", "a" * 10000, "b" * 10000)
            with monkeypatch.context() as patch:
                patch.setattr(os, "fsync", fail_write)
                with pytest.raises(OSError, match="second payload"):
                    await gateway.submit_records("phone", batch)
            assert not list(folder.rglob("*.json"))
            with pytest.raises(LookupError):
                store.records.get("owner", "retry")
            result = await gateway.submit_records("phone", batch)
            assert result.accepted_items == 2

    asyncio.run(exercise())


def test_uncertain_commit_retains_manifest_and_recovery_respects_database_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        folder = tmp_path / "payloads"
        database = tmp_path / "events.sqlite"
        with SQLiteStore(database, records_storage_path=folder) as store:
            gateway = _gateway(store)
            text = "upload" * 2000
            commit = store.records._commit

            def ambiguous(*args):
                commit(*args)
                raise sqlite3.OperationalError("lost commit result")

            def read_failed(*args):
                raise sqlite3.OperationalError("cannot query references")

            with monkeypatch.context() as patch:
                patch.setattr(store.records, "_commit", ambiguous)
                patch.setattr(store.records, "_references", read_failed)
                with pytest.raises(sqlite3.OperationalError, match="cannot query"):
                    await gateway.submit_records("phone", _batch("receipt", text))

            path, = folder.rglob("*.json")
            marker = path.parent.parent / "pending" / path.parent.name
            assert marker.is_file()
            assert store.records.payload(store.records.pending("owner")[0]) == text
            # Simulate an extra uncommitted payload in the abandoned attempt.
            orphan = path.with_name(hashlib.sha256(b"other").hexdigest() + ".json")
            orphan.write_bytes(b"other")
        with SQLiteStore(tmp_path / "other.sqlite", records_storage_path=folder) as other:
            await other.records.recover_payloads()
            assert path.exists() and orphan.exists() and marker.exists()
        with SQLiteStore(database, records_storage_path=folder) as reopened:
            await reopened.records.recover_payloads()
            assert path.exists() and not orphan.exists() and not marker.exists()
            assert reopened.records.payload(reopened.records.pending("owner")[0]) == text

    asyncio.run(exercise())


@pytest.mark.parametrize("in_memory", [True, False])
def test_cancelled_upload_settles_file_writer_before_returning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, in_memory: bool,
) -> None:
    async def exercise() -> None:
        folder = tmp_path / "payloads"
        with SQLiteStore(
            ":memory:" if in_memory else tmp_path / "events.sqlite", records_storage_path=folder,
        ) as store:
            gateway = _gateway(store)
            loop = asyncio.get_running_loop()
            writing = asyncio.Event()
            proceed = threading.Event()
            stage = PayloadAttempt.stage

            def blocked(attempt: PayloadAttempt, payloads: dict[str, bytes]) -> None:
                stage(attempt, payloads)
                loop.call_soon_threadsafe(writing.set)
                assert proceed.wait(3)

            monkeypatch.setattr(PayloadAttempt, "stage", blocked)
            batch = _batch("cancelled", "large" * 3000)
            upload = asyncio.create_task(gateway.submit_records("phone", batch))
            try:
                async with asyncio.timeout(3):
                    await writing.wait()
                    upload.cancel()
                    await asyncio.sleep(0)
                    assert not upload.done()
            finally:
                proceed.set()
                with pytest.raises(asyncio.CancelledError):
                    await upload
            count = len(store.records.pending("owner"))
            assert len(list(folder.rglob("*.json"))) == count
            assert (await gateway.submit_records("phone", batch)).accepted_items == 1
            assert len(list(folder.rglob("*.json"))) == 1

    asyncio.run(exercise())
