"""Main-agent background snapshots share a renderer with the admin preview."""

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from purin.agent import AgentRunner, AssistantMessage
from purin.agent.core.activity import AgentActivity
from purin.agent.workspace import Workspaces
from purin.application.agent_architecture import AgentArchitecture
from purin.config.manager import load_config
from purin.config.models import SupportAgentSettings
from purin.events.core.types import Device, EventInput
from purin.events.ingress import EventGateway
from purin.events.runtime.scheduler import RunScheduler
from purin.events.runtime.support_worker import SUPPORT_SYSTEM_PROMPT, SupportWorker
from purin.events.storage.sqlite import SQLiteStore
from purin.memory import MemoryVault
from purin.memory.security import CURRENT_PATH, SUPPORT_PLAN_PATH


@pytest.fixture
def session(tmp_path):
    store = SQLiteStore(records_storage_path=tmp_path / "records")
    gateway = EventGateway(store)
    gateway.register_device(Device(device_id="test", user_id="u"))
    gateway.register_conversation("room", "u")
    vault = MemoryVault(tmp_path / "user")
    vault.initialize()
    vault.initialize_support_plan()
    store.support.configure(SupportAgentSettings(), {"u"})
    try:
        yield gateway, vault
    finally:
        store.close()


def test_plan_refreshes_between_runs_without_polluting_history(session):
    gateway, vault = session
    plan = vault.root / SUPPORT_PLAN_PATH
    (vault.root / "support/experience.md").write_text("PRIVATE_EXPERIENCE", encoding="utf8")
    captured = []

    class Model:
        async def stream(self, context):
            captured.append([m.text for m in context.for_model().messages])
            yield AssistantMessage("OK")

    async def chat():
        endpoint = gateway.conversation.connect("test", "room")
        scheduler = RunScheduler(
            gateway, lambda _: AgentRunner(Model()), memory_vaults={"u": vault},
            support_worker=SupportWorker(gateway.store, {"u": vault}, None),
        )
        async with scheduler:
            for i, text in enumerate(("# 支援计划\n", "PLAN_A", "PLAN_B", "")):
                plan.write_text(text, encoding="utf8")
                receipt = await endpoint.send(f"QUESTION_{i}")
                job = await asyncio.wait_for(scheduler.wait(receipt.job_id), timeout=5)
                assert job.status == "completed"
        history = gateway.store.sessions.model_history("room", "u")
        assert "PLAN_" not in str(history)

    asyncio.run(chat())
    assert len(captured) == 4
    for i, expected in enumerate((None, "PLAN_A", "PLAN_B", None)):
        messages = captured[i]
        assert "PRIVATE_EXPERIENCE" not in str(messages)
        plans = [text for text in messages if "<support_plan" in text]
        if expected:
            assert len(plans) == 1 and expected in plans[0]
            assert messages.index(plans[0]) < next(
                j for j, text in enumerate(messages) if f"QUESTION_{i}" in text
            )
        else:
            assert not plans
    assert "PLAN_A" not in str(captured[2])


def test_plan_preview_and_runtime_match(session, tmp_path):
    gateway, vault = session
    store = gateway.store
    vaults = {"u": vault}
    (vault.root / CURRENT_PATH).write_text("CURRENT", encoding="utf8")
    raw = "---\ntitle: hidden\n---\n# 支援计划\n<!-- hidden -->\nNEXT\n密码：hidden\n" + "字" * 1210
    plan = vault.root / SUPPORT_PLAN_PATH
    plan.write_text(raw, encoding="utf8")
    scheduler = RunScheduler(
        gateway, lambda _: AgentRunner(None), memory_vaults=vaults,
        support_worker=SupportWorker(store, vaults, None),
    )
    workspaces = Workspaces(tmp_path / "workspaces")
    scheduler.support_worker.workspaces = workspaces
    service = SimpleNamespace(
        scheduler=scheduler, gateway=gateway, agent_activity=AgentActivity(), base_dir=tmp_path,
        workspaces=workspaces,
        config=load_config(Path(__file__).parents[1] / "config/settings.example.json"),
        preview_conversation_tools=lambda *_: (), preview_dynamic_subagent_tools=lambda *_: (),
    )
    snapshot = asyncio.run(AgentArchitecture(service).snapshot(details=True))
    rows = {row["id"]: row for row in snapshot["agents"]}
    assert rows["support"]["configured_prompt"] == SUPPORT_SYSTEM_PROMPT
    assert rows["support"]["support_plan"] is None
    preview = rows["main"]["support_plan"]
    assert preview["injection_enabled"] and not rows["main"]["blackboard"]["injection_enabled"]
    assert preview["truncated"] and preview["chars"] == preview["limit"] == 1200
    assert "hidden" not in preview["rendered"] and "NEXT" in preview["rendered"]
    assert "NEXT" not in rows["main"]["assembled_prompt"]
    trigger = store.append(EventInput(
        device_id="test", producer_event_id="one", layer="notification", type="sample",
        conversation_id="room", payload={"text": "hello"},
    )).event
    bundle = scheduler.assembler.assemble(trigger, vault=vault, use_blackboard=True)
    current, plan_message = bundle.tail_references
    assert "CURRENT" in current.text
    assert plan_message.text == preview["rendered"] and "截断" in plan_message.text
    assert plan.read_text(encoding="utf8") == raw
    for cfg in (SupportAgentSettings(enabled=False), SupportAgentSettings(mode="observe")):
        store.support.configure(cfg, {"u"})
        assert scheduler.assembler.prepare_run(trigger, vault=vault).tail_references == (current,)
    store.support.configure(SupportAgentSettings(), {"u"})
    store._connection.execute("UPDATE support_state SET paused=1 WHERE user_id='u'")
    assert scheduler.assembler.prepare_run(trigger, vault=vault).tail_references == (current,)
    paused = asyncio.run(AgentArchitecture(service).snapshot(details=True))
    assert not paused["agents"][0]["support_plan"]["injection_enabled"]


def test_unavailable_or_empty_plan_is_skipped(session):
    gateway, vault = session
    scheduler = RunScheduler(gateway, lambda _: AgentRunner(None))
    plan = vault.root / SUPPORT_PLAN_PATH
    for content in ("# 支援计划\n   ", " \n", "<!-- private -->", "---\nbad", "x" * 140000):
        plan.write_text(content, encoding="utf8")
        assert not scheduler.assembler.support_plan(vault).rendered
    plan.unlink()
    assert not scheduler.assembler.support_plan(vault).rendered
