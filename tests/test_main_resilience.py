"""Exercise long runs, context recovery and terminal delivery without a live provider."""

import asyncio
import json
from copy import deepcopy

from purin.agent import AgentContext, AssistantMessage, ToolCall, ToolResultMessage, UserMessage
from purin.agent.context import (
    ContextBudget,
    EstimatedTokenCounter,
    MainContextManager,
    ModelSummarizer,
    SummaryError,
)
from purin.agent.core.types import ImageMessage
from purin.application.agents import create_background_manager, create_runner
from purin.application.models import ModelSet
from purin.config.models import AppConfig
from purin.events.core.types import Device
from purin.events.ingress import EventGateway
from purin.events.runtime.scheduler import RunScheduler
from purin.events.storage.sqlite import SQLiteStore
from purin.token_counting import count_tokens


def _gateway(db):
    gateway = EventGateway(db)
    gateway.register_device(Device(device_id="pc", user_id="u"))
    gateway.register_conversation("room", "u")
    return gateway


def _config():
    return AppConfig.model_validate(
        {
            "agent": {"max_turns": 1},
            "tools": {"cwd": ".", "enabled": ["write"]},
            "subagents": [
                {
                    "name": "preset",
                    "agent": {"max_turns": 1},
                    "tools": {"enabled": ["write"]},
                }
            ],
        }
    )


def _write(n):
    call = ToolCall(f"w{n}", "write", {"path": f"private-{n}.txt", "content": "secret"})
    return AssistantMessage(tool_calls=(call,), finish_reason="tool_calls")


def test_main_dynamic_and_preset_continue_after_twenty_turns(tmp_path):
    cfg = _config()
    assert "max_turns" not in cfg.agent.model_dump()
    assert "max_turns" not in cfg.subagents[0].agent.model_dump()

    class Model:
        async def stream(self, context):
            results = [m for m in context.messages if isinstance(m, ToolResultMessage)]
            assert not any(m.is_error for m in results)
            yield _write(len(results)) if len(results) < 23 else AssistantMessage("完成")

    async def publish(state):
        pass

    async def run(db):
        gateway = _gateway(db)
        models = ModelSet(Model(), {"preset": Model()})
        async with RunScheduler(
            gateway, lambda _: create_runner(cfg, models.main, base_dir=tmp_path)
        ) as scheduler:
            receipt = await gateway.conversation.connect("pc", "room").send("开始")
            job = await asyncio.wait_for(scheduler.wait(receipt.job_id), 15)
            assert job.status == "completed", job.error
            assert [o.text for o in db.outputs.list_outputs(user_id="u")] == ["完成"]
            history = db.sessions.get_run_messages(job.job_id)
            assert sum(isinstance(m, AssistantMessage) for m in history) == 24

        manager = create_background_manager(
            cfg, models, base_dir=tmp_path, notification_publisher=publish
        )
        try:
            for agent in ("dynamic", "preset"):
                task_id = manager.start(agent, "开始", system_prompt="附加指令")
                state = await asyncio.wait_for(manager.wait(task_id), 15)
                assert state.status == "completed", state.error
                assert state.turns == 24
        finally:
            await manager.aclose()

    with SQLiteStore(tmp_path / "events.db") as db:
        asyncio.run(run(db))


def test_token_estimate_counts_chinese_references_and_images():
    counter = EstimatedTokenCounter()
    text = "摘要" * 348 + "中"
    assert len(text.encode()) == 2091
    assert counter.count_text(text) == count_tokens(text) < 2048
    plain = AgentContext("提示", (UserMessage(text),), ())
    image = ImageMessage(text=text, images=("image-ref",))
    assert counter.count(AgentContext("提示", (image,), ())) == counter.count(plain) + 1024
    enriched = AgentContext("提示", plain.messages, (), reply_task=UserMessage("本轮目标"))
    assert counter.count(enriched) > counter.count(plain)


def test_summary_recompresses_only_the_draft_then_preserves_both_ends():
    budget = ContextBudget(
        context_window=500, reserve_tokens=50, keep_recent_tokens=40, max_summary_tokens=80
    )
    original = UserMessage("早期的对话经过。" * 300)
    latest = UserMessage("本轮请求")
    context = AgentContext("提示", (original, AssistantMessage("收到"), latest), ())
    draft = "目标" + "多余细节。" * 130 + "待办"
    assert count_tokens(draft) > 80

    async def run(second):
        requests = []
        traces = []

        class Model:
            async def stream(self, ctx):
                assert not ctx.tools
                requests.append(json.loads(ctx.messages[0].text))
                if len(requests) > 1 and second is None:
                    raise TimeoutError()
                yield AssistantMessage(draft if len(requests) == 1 else second)

        manager = MainContextManager(budget, ModelSummarizer(Model(), input_limit=8000))
        manager.summary_observer = lambda trace: traces.append(deepcopy(trace))
        result = await manager.prepare(context)
        assert requests[1:] == [{"previous_summary": draft, "conversation_chunk": ""}]
        assert traces[-1].status == "completed"
        assert traces[-1].retries == [count_tokens(draft)]
        assert traces[-1].unit == "估算 token"
        summary = manager.checkpoint.summary
        assert count_tokens(summary) == traces[-1].used <= 80
        if second == "浓缩结果":
            assert summary == second
        else:
            assert summary.startswith("目标") and summary.endswith("待办")
            assert "省略" in summary
        assert result.compacted and result.estimated_tokens <= result.input_limit
        assert result.context.messages[-1] == latest and context.messages[0] == original
        assert not (await manager.prepare(context)).compacted
        assert len(requests) == 2

    for second in ("浓缩结果", draft, None):
        asyncio.run(run(second))


def test_failure_delivers_only_sanitized_committed_progress_once(tmp_path):
    class Model:
        async def stream(self, context):
            if any(isinstance(m, ToolResultMessage) for m in context.messages):
                raise SummaryError("secret-token")
            yield _write(0)

    async def run(db):
        gateway = _gateway(db)
        endpoint = gateway.conversation.connect("pc", "room")
        receipt = await endpoint.send("开始", producer_event_id="once")
        followup = await endpoint.send("附加要求")
        async with RunScheduler(
            gateway, lambda _: create_runner(_config(), Model(), base_dir=tmp_path)
        ) as scheduler:
            job = await asyncio.wait_for(scheduler.wait(receipt.job_id), 10)
            assert job.status == "failed" and "SummaryError" in job.error
            merged = await asyncio.wait_for(scheduler.wait(followup.job_id), 10)
            assert merged.status == "failed"
            assert "secret-token" in job.error
            messages = db.sessions.get_run_messages(job.job_id)
            assert db.sessions.get_run_messages(merged.job_id) == messages
            assert isinstance(messages[-1], ToolResultMessage) and not messages[-1].is_error
            assert (await endpoint.send("开始", producer_event_id="once")).job_id == job.job_id
            notification = gateway.notification.connect("pc", "room", reply_device_id="pc")
            notice = await notification.publish(
                "test.event", {"text": "后台通知"}, wake_policy="checkpoint"
            )
            job = await asyncio.wait_for(scheduler.wait(notice.job_id), 10)
            assert job.status == "failed"
            (output,) = db.outputs.list_outputs(user_id="u")
            assert output.device_id == "pc" and output.job_id == receipt.job_id
            assert "写入文件 1 次" in output.text and "摘要" in output.text
            assert "secret" not in output.text and "private" not in output.text

    with SQLiteStore(tmp_path / "events.db") as db:
        asyncio.run(run(db))


def test_interrupted_run_reports_once_across_scheduler_restarts(tmp_path):
    with SQLiteStore(tmp_path / "events.db") as db:
        endpoint = _gateway(db).conversation.connect("pc", "room")
        receipt = asyncio.run(endpoint.send("开始"))
        db.sessions.acquire_scheduler("old")
        job = db.sessions.claim_next(defer_input=True)
        assert job.job_id == receipt.job_id
        db.sessions.release_scheduler("old")
        for owner in ("new", "next"):
            db.sessions.acquire_scheduler(owner)
            db.sessions.release_scheduler(owner)
        assert db.sessions.get_job(job.job_id).status == "interrupted"
        assert db.sessions.get_run_messages(job.job_id)[0].text == "开始"
        (out,) = db.outputs.list_outputs(user_id="u")
        assert out.device_id == "pc" and "中断" in out.text


def test_chunking_and_final_projection_obey_both_budgets():
    # Escaped control characters cost more inside the message envelope.
    draft = "目标" + "\x01" * 60 + "待办"
    counter = EstimatedTokenCounter()
    assert counter.count_text(draft) < 80
    chunks = []

    class Model:
        async def stream(self, context):
            assert counter.count(context) <= 950
            payload = json.loads(context.messages[0].text)
            assert payload["previous_summary"] == (draft if chunks else "")
            chunks.append(payload["conversation_chunk"])
            yield AssistantMessage(draft)

    budget = ContextBudget(
        context_window=260, reserve_tokens=40, keep_recent_tokens=20, max_summary_tokens=80
    )
    manager = MainContextManager(budget, ModelSummarizer(Model(), input_limit=950))
    history = UserMessage("前文。" * 800)
    latest = UserMessage("本轮请求")
    result = asyncio.run(manager.prepare(AgentContext("提示", (history, latest), ())))
    assert len(chunks) > 1
    assert json.loads("".join(chunks)) == [{"role": "user", "text": history.text}]
    assert "省略" in manager.checkpoint.summary
    assert result.estimated_tokens == counter.count(result.context) <= budget.input_limit
    assert result.context.messages[-1] == latest
