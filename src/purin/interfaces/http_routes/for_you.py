"""Authenticated, conversation-scoped support materials and controls."""

from aiohttp import web

from purin.config.models import HTTPDeviceBinding
from purin.events.storage.repositories import for_you

from .common import HTTP_INTERFACE, HTTPError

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
    data = for_you.overview(
        interface.gateway.store.support, binding.user_id, binding.conversation_id
    )
    if query:
        return web.json_response(for_you.page(data, view, offset, limit), headers=_HEADERS)
    return web.json_response(data, headers=_HEADERS)


@routes.post("/v1/for-you/materials/{id}/{action:read|archive|restore}")
async def material(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    try:
        result = for_you.material(
            interface.gateway.store.support,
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


@routes.post(r"/v1/for-you/focuses/{id}/{version:[0-9]+}/{action:pause|resume}")
async def focus(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    binding = _client(request)
    try:
        for_you.change_focus(
            interface.gateway.store.support,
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
