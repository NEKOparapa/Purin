"""设备工具领取、结果回传与过期处理。"""

import asyncio
import sqlite3
from collections.abc import AsyncIterator
from typing import Literal

from aiohttp import web
from pydantic import Field, field_validator

from purin.events.integrations.devices import MAIXCAM_TOOLS, SensingState, ToolName
from purin.events.storage.repositories.remote_tools import RemoteCallConflict
from purin.logging import get_logger

from .common import HTTP_INTERFACE, HTTPError, HTTPInput, read_input

routes = web.RouteTableDef()
logger = get_logger(__name__)


class ClaimInput(HTTPInput):
    tools: list[ToolName] = Field(max_length=32)
    sensing: SensingState | None = None
    active_ms: int | None = Field(default=None, ge=0, le=86_400_000)

    @field_validator("tools")
    @classmethod
    def distinct(cls, names: list[str]) -> list[str]:
        if len(set(names)) != len(names):
            raise ValueError("Repeated device tool")
        return names


class ResultInput(HTTPInput):
    status: Literal["succeeded", "failed", "timed_out"]
    claim_token: str = Field(min_length=1, max_length=256, repr=False)
    stdout: str = Field(max_length=8192)
    stderr: str = Field(max_length=8192)
    exit_code: int | None
    truncated: bool


async def lifetime(app: web.Application) -> AsyncIterator[None]:
    gateway = app[HTTP_INTERFACE].gateway

    async def expire_pending() -> None:
        while True:
            try:
                gateway.store.remote_tools.expire(on_main_notification=gateway.wakeup)
            except sqlite3.OperationalError as exc:
                logger.warning("设备工具过期检查失败", extra={"error_type": type(exc).__name__})
            await asyncio.sleep(1)

    task = asyncio.create_task(expire_pending())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@routes.post("/v1/terminal-tools/claim")
async def tool_claim(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate_tool(request)
    data = await read_input(request, ClaimInput, "invalid_terminal_tool_claim")
    camera = binding.device_type == "maixcam"
    if any((name in MAIXCAM_TOOLS) != camera for name in data.tools):
        raise HTTPError(403, "device_tool_forbidden")
    extra = {}
    if camera:
        if data.sensing == "paused":
            data.tools.clear()
        extra = {
            "audio_enabled": interface.audio.settings.enabled,
            "vision_enabled": interface.desktop_windows.model is not None,
        }
        if not extra["audio_enabled"] and "maixcam_listen" in data.tools:
            data.tools.remove("maixcam_listen")
        if not extra["vision_enabled"] and "maixcam_snapshot" in data.tools:
            data.tools.remove("maixcam_snapshot")
    interface.device_capabilities.update(
        binding.device_id, data.tools, sensing=data.sensing if camera else None
    )
    call = (
        interface.gateway.store.remote_tools.claim(
            user_id=binding.user_id,
            conversation_id=binding.conversation_id,
            device_id=binding.device_id,
            tools=data.tools,
            active_ms=data.active_ms if camera else None,
        )
        if data.tools
        else None
    )
    return web.json_response({"call": call.model_dump(mode="json") if call else None, **extra})


@routes.post("/v1/terminal-tools/{id}/result")
async def tool_result(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate_tool(request)
    data = await read_input(request, ResultInput, "invalid_terminal_tool_result")
    if binding.device_type == "maixcam":
        if data.status == "succeeded":
            raise HTTPError(400, "capture_required")
        # A failed capture must not inject an arbitrary transcript into the agent's receipt.
        data.stdout = ""
        data.stderr = "采集已取消、设备不可用或识别失败。"
        data.exit_code = None
        data.truncated = False
    try:
        call = interface.gateway.store.remote_tools.complete(
            user_id=binding.user_id,
            conversation_id=binding.conversation_id,
            device_id=binding.device_id,
            id=request.match_info["id"],
            claim_token=data.claim_token,
            status=data.status,
            stdout=data.stdout,
            stderr=data.stderr,
            exit_code=data.exit_code,
            truncated=data.truncated,
            on_main_notification=interface.gateway.wakeup,
        )
        interface.gateway.wakeup("tool_receipt", binding.user_id)
    except LookupError:
        raise HTTPError(404, "not_found") from None
    except RemoteCallConflict:
        raise HTTPError(409, "terminal_tool_conflict") from None
    except ValueError:
        raise HTTPError(400, "invalid_terminal_tool_result") from None
    return web.json_response({"id": call.id, "status": call.status})
