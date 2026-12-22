"""Authenticated, conversation-scoped inbox and follow-up controls."""

from typing import Annotated, Literal

from aiohttp import web
from pydantic import Field

from purin.config.models import HTTPDeviceBinding
from purin.events.storage.repositories import for_you

from .common import HTTP_INTERFACE, HTTPError, HTTPInput, read_input

routes = web.RouteTableDef()
_HEADERS = {"Cache-Control": "private, no-store"}


def _client(request: web.Request) -> HTTPDeviceBinding:
    binding = request.app[HTTP_INTERFACE].authenticate(request)
    if binding.device_type not in {"desktop", "mobile", "esp32"}:
        raise HTTPError(403, "unsupported_device")
    return binding


@routes.get("/v1/for-you")
async def overview(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    query = request.query
    if set(query) - {"view", "offset", "limit"} or any(
        len(query.getall(key)) != 1 for key in query
    ):
        raise HTTPError(400, "invalid_query")
    view = query.get("view", "all")
    try:
        limit = int(query.get("limit", "4"))
        offset = int(query.get("offset", "0"))
    except ValueError:
        raise HTTPError(400, "invalid_query") from None
    if view not in {"all", "materials", "focuses", "archived"} or not (
        1 <= limit <= 50 and 0 <= offset <= 2**31 - 1
    ):
        raise HTTPError(400, "invalid_query")
    store = interface.gateway.store
    data = store.for_you.overview(binding.user_id, binding.conversation_id)
    result = for_you.page(data, view, offset, limit) if query else dict(data)
    # This flag controls pause/resume only. It never gates the user's inbox.
    result["enabled"] = (
        store.support.active(binding.user_id)
        or bool(data["focuses"])
        and all(card.get("standalone") for card in data["focuses"])
    )
    return web.json_response(result, headers=_HEADERS)


@routes.post("/v1/for-you/materials/{id}/{action:read|archive|restore}")
async def material(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    try:
        result = interface.gateway.store.for_you.material(
            binding.user_id,
            binding.conversation_id,
            request.match_info["id"],
            request.match_info["action"],
        )
    except LookupError:
        raise HTTPError(404, "not_found") from None
    except ValueError:
        raise HTTPError(409, "material_unavailable") from None
    return web.json_response(result, headers=_HEADERS)


type _NoteText = Annotated[str, Field(max_length=4000, pattern=r"\S")]
type _Version = Annotated[int, Field(gt=0, le=2**63 - 1)]


class _Add(HTTPInput):
    action: Literal["add"]
    version: _Version
    text: _NoteText
    quote: str = Field(default="", max_length=8000)


class _Existing(HTTPInput):
    annotation_id: str = Field(pattern="^[0-9a-f]{32}$")
    version: _Version


class _Edit(_Existing):
    action: Literal["edit"]
    text: _NoteText


class _Delete(_Existing):
    action: Literal["delete"]


class _AnnotationRequest(HTTPInput):
    change: _Add | _Edit | _Delete = Field(discriminator="action")


@routes.get("/v1/for-you/materials/{id}/annotations")
@routes.post("/v1/for-you/materials/{id}/annotations")
async def annotations(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    if binding.device_type not in {"desktop", "mobile"}:
        raise HTTPError(403, "unsupported_device")
    change = {}
    if request.method == "POST":
        body = await read_input(request, _AnnotationRequest, "invalid_annotation")
        change = body.change.model_dump()
    try:
        notes = interface.gateway.store.for_you.annotations(
            binding.user_id, binding.conversation_id, request.match_info["id"], **change
        )
    except LookupError:
        raise HTTPError(404, "not_found") from None
    except ValueError as error:
        raise HTTPError(409, str(error)) from None
    return web.json_response({"annotations": notes}, headers=_HEADERS)


@routes.post(r"/v1/for-you/focuses/{id}/{version:[0-9]+}/{action:pause|resume}")
async def focus(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    try:
        interface.gateway.store.for_you.change_followup(
            binding.user_id,
            binding.conversation_id,
            request.match_info["id"],
            int(request.match_info["version"]),
            request.match_info["action"],
        )
    except LookupError:
        raise HTTPError(404, "not_found") from None
    except ValueError:
        raise HTTPError(409, "focus_changed") from None
    return web.json_response({}, headers=_HEADERS)
