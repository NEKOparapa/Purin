import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from purin.agent import AgentContext, AssistantMessage, UserMessage
from purin.config.models import PerceptionAgentSettings
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.perception_worker import PerceptionWorker
from purin.events.storage.history import HistoryItem
from purin.events.storage.sqlite import SQLiteStore
from purin.memory.vault import MemoryVault


class RetryModel:
    def __init__(self) -> None:
        self.prompts: list[str] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
        message = context.messages[0]
        assert isinstance(message, UserMessage)
        self.prompts.append(message.text)
        if len(self.prompts) == 1:
            raise RuntimeError("model unavailable")
        yield AssistantMessage("Observed reading and drafting.")


def test_perception_worker_history(tmp_path: Path) -> None:
    asyncio.run(check_worker_history(tmp_path))


async def check_worker_history(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path / "vault")
    vault.initialize()
    model = RetryModel()
    now = datetime(2026, 1, 14, 12, tzinfo=UTC)
    with SQLiteStore(tmp_path / "events.sqlite", clock=lambda: now) as store:
        store.register_device(Device(device_id="desktop", user_id="owner"))
        store.register_conversation("main", "owner")
        endpoint = EventGateway(store).perception.connect("desktop")
        worker = PerceptionWorker(
            store, {"owner": vault}, model,
            PerceptionAgentSettings(bucket_threshold=4, debounce_seconds=0), timezone="UTC",
        )

        def history() -> list[HistoryItem]:
            return store.history.browse_history(
                user_id="owner", conversation_id="main", view="perceptionagent"
            )[0]

        await endpoint.observe("activity", "reading", occurred_at=now)
        assert not (await worker.process_user("owner"))[0]
        assert not history()

        await endpoint.observe("activity", "drafting", occurred_at=now)
        with pytest.raises(RuntimeError, match="model unavailable"):
            await worker.process_user("owner")
        assert (await worker.process_user("owner"))[0]
        assert not (await worker.process_user("owner"))[0]

        records = history()
        inputs = [record for record in records if record.role == "user"]
        assert [record.text for record in inputs] == list(reversed(model.prompts))
        assert all("reading" in record.text and "drafting" in record.text for record in inputs)
        assert [record.run["status"] for record in inputs] == ["completed", "failed"]
        assert inputs[0].run["id"] != inputs[1].run["id"]
        assert "model unavailable" in inputs[1].run["error"]
        outputs = [record for record in records if record.role == "assistant"]
        assert len(outputs) == 1 and outputs[0].run == inputs[0].run
        assert outputs[0].text == "Observed reading and drafting."
        assert outputs[0].text in vault.read_blackboard()[0]
