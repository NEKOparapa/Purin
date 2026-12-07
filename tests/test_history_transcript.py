from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import pytest

from purin.agent import AssistantMessage, ToolCall, ToolResultMessage
from purin.events.core import Device, EventInput
from purin.events.storage.sqlite import SQLiteStore


@pytest.mark.parametrize("layer", ["conversation", "notification"])
def test_run_metadata_across_history_pages(
    tmp_path: Path, layer: Literal["conversation", "notification"],
) -> None:
    triggered = datetime(2025, 1, 2, 3, tzinfo=UTC)
    with SQLiteStore(records_storage_path=tmp_path) as store:
        store.register_conversation("room", "owner")
        store.register_device(Device(device_id="phone", user_id="owner"))
        store.append(EventInput(
            producer_event_id="incoming", device_id="phone", layer=layer, conversation_id="room",
            type="user.message" if layer == "conversation" else "device.notice",
            occurred_at=triggered, payload={"text": "hello"},
        ))
        store.sessions.acquire_scheduler("test")
        job = store.sessions.claim_next()
        assert job is not None
        run_id = job.job_id
        calls = AssistantMessage(text="checking", tool_calls=(
            ToolCall("a", "lookup", {"value": 1}), ToolCall("b", "lookup", {"value": 2}),
        ), provider_data={"hidden": "private"})
        messages = (
            *store.sessions.get_run_messages(run_id), calls,
            ToolResultMessage("a", "lookup", "ok"), ToolResultMessage("b", "lookup", "bad", True),
            AssistantMessage("finished"),
        )
        assert store.sessions.finish_reply_attempt(run_id, messages=messages, response="finished")
        args = {"conversation_id": "room", "user_id": "owner"}
        page, cursor = store.history.browse_history(**args, view="chat", limit=3)
        assert cursor is not None
        earlier, end = store.history.browse_history(**args, view="chat", cursor=cursor)
        assert end is None
        final, failed, succeeded = page
        request, input_ = earlier
        for item in (*page, *earlier):
            assert item.transcript["run_id"] == run_id
            assert datetime.fromisoformat(item.transcript["run_triggered_at"]) == triggered
        assert final.text == "finished" and input_.occurred_at
        assert all(item.occurred_at is None for item in (request, failed, succeeded))
        assert request.transcript["assistant_text"] == "checking"
        assert request.transcript["tool_calls"] == [
            {"id": "a", "name": "lookup", "arguments": {"value": 1}},
            {"id": "b", "name": "lookup", "arguments": {"value": 2}},
        ]
        assert request.text == 'checking\nlookup({"value": 1})\nlookup({"value": 2})'
        assert failed.transcript["tool_call_id"] == "b" and failed.transcript["is_error"]
        assert succeeded.transcript["tool_call_id"] == "a" and not succeeded.transcript["is_error"]
        assert succeeded.transcript["tool_name"] == failed.transcript["tool_name"] == "lookup"
        assert "private" not in str(request.transcript)
        dialogue, _ = store.history.browse_history(**args, view="dialogue")
        assert all(not item.transcript for item in dialogue)


def test_background_transcript_preserves_recorded_time_and_redaction(tmp_path: Path) -> None:
    with SQLiteStore(records_storage_path=tmp_path) as store:
        store.register_conversation("room", "owner")
        with store.agent_runs.track("owner", "memory", "user") as run:
            run.append(AssistantMessage(tool_calls=(
                ToolCall("c", "ConnectorCredentialSave", {"values": {"token": "private"}}),
            )))
            run.append(ToolResultMessage("c", "ConnectorCredentialSave", "rejected", True))
        items, _ = store.history.browse_history(
            user_id="owner", conversation_id="room", view="memoryagent",
        )
        result, request = items
        assert result.run == request.run and result.run is not None
        assert result.occurred_at and request.occurred_at
        assert result.transcript == {
            "tool_call_id": "c", "tool_name": "ConnectorCredentialSave", "is_error": True,
        }
        call, = request.transcript["tool_calls"]
        assert call["id"] == "c" and call["arguments"]["values"] == "[敏感信息已隐藏]"
        assert request.transcript["assistant_text"] == ""
