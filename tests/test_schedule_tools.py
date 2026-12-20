import asyncio
import json
from datetime import UTC, datetime

from purin.agent import ToolContext
from purin.agent.tools.conversation.schedule import (
    ScheduleEditRequest,
    ScheduleReadRequest,
    ScheduleWriteRequest,
    create_schedule_tools,
)
from purin.events.storage.sqlite import SQLiteStore


def test_schedule_read_write_edit_three_tools_and_schemas(tmp_path) -> None:
    read_schema = ScheduleReadRequest.model_json_schema()
    write_schema = ScheduleWriteRequest.model_json_schema()
    edit_schema = ScheduleEditRequest.model_json_schema()

    assert "required" not in read_schema
    assert write_schema["required"] == ["title"]
    assert {"recipient", "trigger_at", "daily_time", "weekdays"} <= write_schema[
        "properties"
    ].keys()
    assert "id" not in write_schema["properties"]
    assert edit_schema["required"] == ["id"]

    now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    async def run() -> None:
        with SQLiteStore(
            tmp_path / "events.db",
            clock=lambda: now,
            records_storage_path=tmp_path / "records",
        ) as store:
            store.register_conversation("main", "local")
            read_tool, write_tool, edit_tool = create_schedule_tools(store, "main", "Asia/Shanghai")
            assert (read_tool.name, write_tool.name, edit_tool.name) == (
                "schedule_read",
                "schedule_write",
                "schedule_edit",
            )
            ctx = ToolContext("call-1", 1, run_id=None)

            # Create via schedule_write
            created_res = await write_tool.execute(
                write_tool.parameters.model_validate(
                    {
                        "title": "复查日志",
                        "trigger_at": "2026-12-11T09:00:00+08:00",
                        "content": "检查记忆整理结果",
                    }
                ),
                ctx,
            )
            assert not created_res.is_error
            created = json.loads(created_res.content)["item"]
            sch_id = created["id"]

            # List via schedule_read({}) and get detail via schedule_read({"id": sch_id})
            listed_res = await read_tool.execute(read_tool.parameters.model_validate({}), ctx)
            assert not listed_res.is_error
            listed = json.loads(listed_res.content)["items"]
            assert [item["id"] for item in listed] == [sch_id]

            detail_res = await read_tool.execute(
                read_tool.parameters.model_validate({"id": sch_id}), ctx
            )
            assert not detail_res.is_error
            assert json.loads(detail_res.content)["item"]["content"] == "检查记忆整理结果"

            # Edit via schedule_edit
            edited_res = await edit_tool.execute(
                edit_tool.parameters.model_validate(
                    {
                        "id": sch_id,
                        "title": "复查后端日志",
                        "trigger_at": "2026-12-11T10:30:00+08:00",
                    }
                ),
                ctx,
            )
            assert not edited_res.is_error
            edited = json.loads(edited_res.content)["item"]
            assert edited["title"] == "复查后端日志"
            assert edited["trigger_at"].startswith("2026-12-11T10:30:00")
            assert edited["content"] == "检查记忆整理结果"

            # Delete via schedule_edit(delete=True)
            deleted_res = await edit_tool.execute(
                edit_tool.parameters.model_validate({"id": sch_id, "delete": True}),
                ctx,
            )
            assert not deleted_res.is_error
            after_list = await read_tool.execute(read_tool.parameters.model_validate({}), ctx)
            assert json.loads(after_list.content)["items"] == []

    asyncio.run(run())
