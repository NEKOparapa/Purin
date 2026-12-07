import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from purin.agent import AgentContext, AgentRunner, AssistantMessage, ToolCall, ToolResultMessage
from purin.agent.context import ContextBudget, MainContextManager
from purin.agent.context.types import SummaryRequest
from purin.config.models import HTTPSettings
from purin.events.core import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.scheduler import RunScheduler
from purin.events.storage.sqlite import SQLiteStore
from purin.interfaces.http import HTTPInterface


class Model:
    def __init__(self) -> None:
        self.requests: list[AgentContext] = []

    async def stream(self, context: AgentContext) -> AsyncIterator[AssistantMessage]:
        self.requests.append(context)
        yield AssistantMessage("ok")


class Summary:
    async def summarize(self, request: SummaryRequest) -> str:
        return "summary"


def runner(model: Model) -> AgentRunner:
    budget = ContextBudget(1024, reserve_tokens=0, keep_recent_tokens=100, max_summary_tokens=32)
    return AgentRunner(model, context_manager=MainContextManager(budget, Summary()))


def test_oversized_attachment_fails_only_its_job(tmp_path: Path) -> None:
    async def exercise() -> None:
        settings = HTTPSettings.model_validate({
            "enabled": True,
            "devices": [{
                "device_id": "phone", "device_type": "mobile", "user_id": "user",
                "conversation_id": "room", "token": "test-token",
            }],
        })
        headers = {"X-Device-ID": "phone", "Authorization": "Bearer test-token"}
        with SQLiteStore(tmp_path / "events.sqlite") as store:
            gateway = EventGateway(store)
            interface = HTTPInterface(settings, gateway, base_dir=tmp_path)
            scope = ("user", "room", "doc_" + "1" * 64)
            store.chat_files.claim(scope, "owner")
            document = "oversized material " * 100
            store.chat_files.finish(scope, "owner", document.encode(), document)
            model = Model()
            async with (
                TestClient(TestServer(interface.create_app())) as client,
                RunScheduler(gateway, lambda _: runner(model)) as scheduler,
            ):
                response = await client.post("/v1/messages", headers=headers, json={
                    "message_id": "document", "text": "read",
                    "documents": [{"id": scope[2], "name": "large.txt"}],
                })
                assert response.status == 202
                failed = (await response.json())["job_id"]
                assert (await scheduler.wait(failed)).status == "failed"
                result = await client.get(f"/v1/jobs/{failed}", headers=headers)
                assert (await result.json())["error"] == "context_limit_exceeded"
                assert document in store.sessions.get_run_messages(failed)[0].text
                assert not model.requests
                response = await client.post("/v1/messages", headers=headers, json={
                    "message_id": "next", "text": "short followup",
                })
                next_job = await scheduler.wait((await response.json())["job_id"])
                assert next_job.status == "completed"
                assert len(model.requests) == 1 and len(model.requests[0].messages) == 1
                assert "short followup" in model.requests[0].messages[0].text
            assert store.sessions.load_model_read_count("room", "user") == 2

    asyncio.run(exercise())


@pytest.mark.parametrize("second_device", ["phone", "desktop"])
def test_required_messages_that_only_fit_separately_get_replies(second_device: str) -> None:
    async def exercise() -> None:
        with SQLiteStore() as store:
            gateway = EventGateway(store)
            gateway.register_conversation("room", "user")
            for device in {"phone", second_device}:
                gateway.register_device(Device(device_id=device, user_id="user"))
            model = Model()
            leader = await gateway.conversation.connect("phone", "room").send("a" * 600)
            later = await gateway.conversation.connect(second_device, "room").send("b" * 600)
            async with RunScheduler(gateway, lambda _: runner(model)) as scheduler:
                await asyncio.wait_for(scheduler.wait_until_idle(), 3)
            for receipt, target in ((leader, "phone"), (later, second_device)):
                assert receipt.job_id
                assert store.sessions.get_job(receipt.job_id).status == "completed"
                output, = store.outputs.list_outputs(job_id=receipt.job_id)
                assert output.device_id == target
            assert len(model.requests) == 2
            assert "a" * 600 in model.requests[0].messages[-1].text
            assert "b" * 600 in model.requests[1].messages[-1].text

    asyncio.run(exercise())


@pytest.mark.parametrize("read_after_tools", [True, False])
def test_v50_recovers_unread_failed_inputs_and_pending_device(
    tmp_path: Path, read_after_tools: bool,
) -> None:
    async def exercise() -> None:
        path = tmp_path / "events.sqlite"
        with SQLiteStore(path) as store:
            gateway = EventGateway(store)
            gateway.register_conversation("room", "user")
            for device in ("phone", "desktop"):
                gateway.register_device(Device(device_id=device, user_id="user"))
            phone = gateway.conversation.connect("phone", "room")
            first = await phone.send("already read")
            assert first.job_id
            sessions = store.sessions
            sessions.acquire_scheduler("old")
            sessions.claim_next()
            read = sessions.get_run_messages(first.job_id)
            sessions.record_model_read(first.job_id, len(read), None, messages=read)
            call = ToolCall("call", "clock", {})
            sessions.register_tool_batch(first.job_id, messages=(*read, AssistantMessage(
                tool_calls=(call,),
            )))
            assert sessions.try_start_tool(first.job_id, call.id)
            sessions.finish_tool(first.job_id, ToolResultMessage(call.id, call.name, "10:00"))
            visible = sessions.get_run_messages(first.job_id)
            if read_after_tools:
                await phone.send("also read")
                sessions.absorb_session_inputs(first.job_id, messages=visible)
                visible = sessions.get_run_messages(first.job_id)
                sessions.record_model_read(first.job_id, len(visible), None, messages=visible)
            await phone.send("oversized" * 300)
            cross = await gateway.conversation.connect("desktop", "room").send("desktop question")
            sessions.absorb_session_inputs(first.job_id, messages=visible)
            sessions.fail_job(first.job_id, "ContextLimitError: required input")
            assert len(sessions.history("room", "user")) == len(visible) + 2
            sessions.release_scheduler("old")
            store._connection.execute("DROP TABLE session_context_failures")
            store._connection.execute("PRAGMA user_version=50")

        with SQLiteStore(path) as store:
            assert store.sessions.model_history("room", "user")[0] == visible
            gateway = EventGateway(store)
            model = Model()
            async with RunScheduler(gateway, lambda _: runner(model)) as scheduler:
                assert cross.job_id and (await scheduler.wait(cross.job_id)).status == "completed"
            assert len(model.requests) == 1
            assert "desktop question" in model.requests[0].messages[-1].text
            assert store.sessions.get_run_messages(cross.job_id)[0].text == "desktop question"
            assert store.outputs.list_outputs(job_id=cross.job_id)[0].device_id == "desktop"
            assert store.sessions.model_history("room", "user")[0][:len(visible)] == visible
            assert not store._connection.execute("PRAGMA foreign_key_check").fetchall()

    asyncio.run(exercise())
