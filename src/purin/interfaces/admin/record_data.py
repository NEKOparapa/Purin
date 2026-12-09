"""Read-only data for the authenticated administrator's history views."""

import json

from aiohttp import web

from purin.events.core import EventError
from purin.events.core.presentation import timestamp_text
from purin.events.storage.repositories.records import MAX_BATCH_BYTES
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError
from purin.interfaces.http_routes.history import history_file, history_page


def _scope(request: web.Request) -> tuple[str, str]:
    conversation = request.match_info["admin_conversation"]
    try:
        user = request.app[HTTP_INTERFACE].gateway.store.get_conversation_user(conversation)
    except EventError:
        raise HTTPError(404, "conversation_not_found") from None
    return user, conversation


async def history(request: web.Request) -> web.Response:
    return history_page(request, *_scope(request))


async def attachment(request: web.Request) -> web.StreamResponse:
    return history_file(request, *_scope(request), include_captures=True)


async def perception_run_activities(request: web.Request) -> web.Response:
    user, conversation = _scope(request)
    run_id = request.match_info["run_id"]
    if request.query or not (
        run_id.isascii() and run_id.isdecimal() and len(run_id) <= 19
        and 1 <= int(run_id) <= 2**63 - 1
    ):
        raise HTTPError(400, "invalid_query")
    try:
        result = request.app[HTTP_INTERFACE].gateway.store.history.perception_run_activities(
            user, conversation, int(run_id),
        )
    except LookupError:
        raise HTTPError(404, "not_found") from None
    return web.json_response(result, headers={"Cache-Control": "private, no-store"})


async def perception_stages(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    user_id, conversation_id = _scope(request)
    if request.query and list(request.query.items()) != [("record", "1")]:
        raise HTTPError(400, "invalid_query")
    try:
        result = interface.gateway.store.history.perception_stages(
            user_id, conversation_id, request.match_info["event_id"]
        )
    except LookupError:
        raise HTTPError(404, "not_found") from None
    if request.query:
        event = interface.gateway.store.get_event(request.match_info["event_id"])
        result["record"] = {
            "id": event.event_id,
            "occurred_at": timestamp_text(event.occurred_at),
            "source": event.device_id,
            "role": "event",
            "text": "",
            "raw": event.model_dump(mode="json"),
            "files": interface.history_files.describe(event),
        }
    return web.json_response(result, headers={"Cache-Control": "private, no-store"})


async def list_items(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    user_id, _ = _scope(request)
    if set(request.query) - {"limit", "cursor", "record_type"} or any(
        len(request.query.getall(key)) != 1 for key in request.query
    ):
        raise HTTPError(400, "invalid_query")
    try:
        items, cursor = interface.gateway.store.records.list_items(
            user_id,
            limit=int(request.query.get("limit", "40")),
            cursor=request.query.get("cursor"),
            record_type=request.query.get("record_type"),
        )
    except ValueError:
        raise HTTPError(400, "invalid_query") from None
    return web.json_response(
        {
            "items": [
                item.model_dump(mode="json", exclude={"user_id", "content_sha256"})
                for item in items
            ],
            "next_cursor": cursor,
        },
        headers={"Cache-Control": "private, no-store"},
    )


async def get_item_content(request: web.Request) -> web.Response:
    interface = request.app[HTTP_INTERFACE]
    user_id, _ = _scope(request)
    if set(request.query) - {"offset", "limit"} or any(
        len(request.query.getall(key)) != 1 for key in request.query
    ):
        raise HTTPError(400, "invalid_query")
    try:
        offset = int(request.query.get("offset", "0"))
        limit = int(request.query.get("limit", "16000"))
        if not 0 <= offset <= MAX_BATCH_BYTES * 6 or not 1 <= limit <= 64000:
            raise ValueError("Invalid content range")
    except ValueError:
        raise HTTPError(400, "invalid_query") from None
    records = interface.gateway.store.records
    try:
        item = records.get_item(user_id, request.match_info["item_id"])
        payload = records.payload(item)
    except LookupError:
        raise HTTPError(404, "not_found") from None
    except (OSError, ValueError, EventError):
        raise HTTPError(503, "record_storage_unavailable") from None
    text = (
        payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, indent=2)
    )
    if offset > len(text):
        raise HTTPError(400, "invalid_query")
    end = min(offset + limit, len(text))
    return web.json_response(
        {
            "item_id": item.item_id,
            "text": text[offset:end],
            "format": "text" if isinstance(payload, str) else "json",
            "offset": offset,
            "next_offset": end if end < len(text) else None,
            "total_chars": len(text),
        },
        headers={"Cache-Control": "private, no-store"},
    )
