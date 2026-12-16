"""多端设备状态、窗口/应用停留与录音感知采集入口。"""

import json
from collections.abc import Awaitable
from datetime import datetime
from typing import Literal

from aiohttp import web
from pydantic import AwareDatetime, JsonValue, field_validator

from purin.config.models import HTTPDeviceBinding
from purin.events.core import DuplicateEventError, EventError, Receipt
from purin.events.core.activity import AUDIO_RECORDING_STATE_KEY, CAMERA_SPAN_STATE_KEY
from purin.events.core.desktop import WINDOW_SPAN_STATE_KEY
from purin.events.ingress import EventGateway
from purin.interfaces.desktop_window import DIGEST_PREFIX, DesktopSpan

from .common import HTTP_INTERFACE, ClientId, HTTPError, HTTPInput, read_input

routes = web.RouteTableDef()


class _CaptureInput(HTTPInput):
    event_id: ClientId
    occurred_at: AwareDatetime | None = None

    @field_validator("occurred_at", mode="before")
    @classmethod
    def parse_iso_time(cls, value: object) -> object:
        if isinstance(value, str):
            return datetime.fromisoformat(value)
        return value


class _PerceptionInput(_CaptureInput):
    state_key: ClientId
    value: JsonValue


class _DesktopPerceptionInput(_CaptureInput):
    state_key: Literal["desktop.window_span"]
    value: DesktopSpan


@routes.post("/v1/perceptions")
async def perception(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate(request)
    data = await read_input(request, _PerceptionInput, "invalid_perception")
    if data.state_key == CAMERA_SPAN_STATE_KEY:
        if binding.device_type != "maixcam":
            raise HTTPError(403, "camera_device_forbidden")
        raise HTTPError(400, "camera_span_required")
    if data.state_key == AUDIO_RECORDING_STATE_KEY:
        raise HTTPError(400, "event_rejected")
    return await _activity_receipt(_observe(interface.gateway, binding, data))


@routes.post("/v1/perceptions/desktop-window/metadata")
async def desktop_metadata(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate(request)
    # Multibyte text in a single visit can exceed the general JSON request budget.
    data = await read_input(
        request.clone(client_max_size=max(request.client_max_size, 1024 * 1024)),
        _DesktopPerceptionInput,
        "invalid_window_observation",
    )
    observation = _PerceptionInput.model_validate(data.model_dump(exclude_none=True))
    return await _activity_receipt(_observe(interface.gateway, binding, observation))


async def _observe(
    gateway: EventGateway, binding: HTTPDeviceBinding, data: _PerceptionInput
) -> Receipt:
    endpoint = gateway.perception.connect(
        binding.device_id, conversation_id=binding.conversation_id
    )
    try:
        return await endpoint.observe(
            data.state_key,
            data.value,
            producer_event_id=data.event_id,
            occurred_at=data.occurred_at,
        )
    except DuplicateEventError:
        if data.state_key not in (WINDOW_SPAN_STATE_KEY, "mobile.app_usage"):
            raise
        old = gateway.store.received_event(binding.device_id, data.event_id)
        if (
            old is None
            or old.source_id != "default"
            or old.conversation_id != binding.conversation_id
            or old.user_id != binding.user_id
            or old.occurred_at != data.occurred_at
        ):
            raise
        # Screenshot consent can be revoked after the compound request was accepted
        # but before its ACK arrived. A retry without frames still names the same dwell.
        if old.type == "state.observed" and (old.correlation_id or "").startswith(DIGEST_PREFIX):
            value = old.payload.get("value")
            if old.payload.get("state_key") != data.state_key or not isinstance(value, dict):
                raise
            base = {k: v for k, v in value.items() if k != "visual_observations"}
            if (
                data.state_key == "mobile.app_usage"
                and isinstance(data.value, dict)
                and "device_name" not in data.value
            ):
                base.pop("device_name", None)
            if json.dumps(data.value, sort_keys=True) != json.dumps(base, sort_keys=True):
                raise
            return Receipt(event=old, duplicate=True)
        raise


async def _activity_receipt(submission: Awaitable[Receipt]) -> web.Response:
    try:
        receipt = await submission
    except DuplicateEventError:
        raise HTTPError(409, "event_id_conflict") from None
    except (ValueError, OverflowError):
        raise HTTPError(400, "event_rejected") from None
    return web.json_response(
        {"event_id": receipt.event.event_id, "duplicate": receipt.duplicate}, status=202
    )


@routes.post("/v1/perceptions/desktop-window/batches")
@routes.post("/v1/perceptions/desktop-window")
@routes.post("/v1/perceptions/mobile-app")
async def desktop_window(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    return await interface.desktop_windows.submit(request, interface.authenticate(request))


@routes.post("/v1/perceptions/camera-span")
async def camera_span(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate(request)
    if binding.device_type != "maixcam":
        raise HTTPError(403, "camera_device_forbidden")
    return await interface.desktop_windows.submit(request, binding)


@routes.post("/v1/perceptions/audio")
async def audio_submit(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate(request)
    if binding.device_type not in ("esp32", "maixcam"):
        raise HTTPError(403, "audio_device_forbidden")
    return await interface.audio.submit(request, binding)


@routes.get("/v1/perceptions/audio/{event_id}")
async def audio_status(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = interface.authenticate(request)
    event_id = request.match_info["event_id"]
    try:
        event = interface.gateway.store.get_event(event_id, user_id=binding.user_id)
    except EventError:
        raise HTTPError(404, "not_found") from None
    if (
        event.layer != "perception"
        or event.payload.get("state_key") != AUDIO_RECORDING_STATE_KEY
        or event.device_id != binding.device_id
        or event.conversation_id != binding.conversation_id
    ):
        raise HTTPError(404, "not_found")
    status = interface.gateway.store.perception_audio_status(event_id, user_id=binding.user_id)
    return web.json_response(status)
