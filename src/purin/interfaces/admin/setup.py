"""First-run administration. No device routes or runtime workers are installed here."""

import asyncio
from collections.abc import Awaitable, Callable

from aiohttp import web

from purin.application.setup import SetupError, SetupService
from purin.config.models import ModelSettings
from purin.events.core.salience import BUCKET_THRESHOLD
from purin.interfaces.admin.auth import AdminAuth, AdminSession, form_value, redirect
from purin.interfaces.admin.routes import AdminPanel, _timezones
from purin.logging import get_logger

_SETUP = "/admin/setup"


class _SetupPanel(AdminPanel):
    def __init__(self, service: SetupService, auth: AdminAuth) -> None:
        super().__init__(
            service.config.interfaces.http.admin, None, auth=auth,
            bucket_threshold=BUCKET_THRESHOLD, landing_page=_SETUP,
        )
        self.service = service
        self.timezone = service.config.events.perception.timezone
        self.templates.globals["first_setup"] = True
        self._owner: AdminSession | None = None
        self._ticket = ""

    def _model_form(
        self, request: web.Request, *, values: dict[str, str] | None = None, error: str = ""
    ) -> web.Response:
        default = self.service.config.model
        ark = ModelSettings()
        if not values:
            values = {"api": default.api, "base_url": default.base_url, "model": default.model}
        return self._render(
            request, "setup", status=400 if error else 200, error=error, values=values,
            presets=(
                ("火山方舟", ark.base_url, ark.api, ark.model),
                ("DeepSeek", "https://api.deepseek.com", "chat_completions", ""),
                ("OpenAI", "https://api.openai.com/v1", "responses", ""),
                ("自定义", "", "chat_completions", ""),
            ),
        )

    async def _preferences(self, request: web.Request, ticket: str, model: str) -> web.Response:
        events = self.service.config.events
        return self._render(
            request, "setup", ticket=ticket, verified_model=model,
            zones=await asyncio.to_thread(_timezones), timezone=self.timezone,
            share_key=events.support_active, memory=events.support_active,
            support=events.support_active,
            proactive=events.support_active and events.support_agent.mode == "proactive",
        )

    async def setup(self, request: web.Request) -> web.Response:
        if request.query.get("step") != "model" and self._owner is self.auth.session(request):
            model = self.service.verified_model(self._ticket)
            if model:
                return await self._preferences(request, self._ticket, model)
        return self._model_form(request)

    async def test_model(self, request: web.Request) -> web.Response:
        form = await request.post()
        values = {k: form_value(form, k).strip() for k in ("api", "base_url", "model")}
        try:
            ticket = await self.service.test_model(**values, api_key=form_value(form, "api_key"))
        except SetupError as exc:
            return self._model_form(
                request, values=None if exc.clear_inputs else values, error=str(exc)
            )
        # One active proof per instance. A new login must run its own test.
        self._owner = self.auth.session(request)
        self._ticket = ticket
        response = await self._preferences(request, ticket, values["model"])
        response.headers["HX-Replace-Url"] = _SETUP
        return response

    async def finish(self, request: web.Request) -> web.Response:
        form = await request.post()
        ticket = form_value(form, "ticket")
        if not ticket or self._owner is not self.auth.session(request):
            return self._model_form(request, error="请先测试主模型。")
        skip = form_value(form, "skip") == "1"
        nickname = "" if skip else form_value(form, "nickname").strip()
        character = "" if skip else form_value(form, "character").strip()
        timezone = self.timezone if skip else form_value(form, "timezone")
        share_key = not skip and form_value(form, "share_key") == "1"
        memory = not skip and form_value(form, "memory") == "1"
        perception = not skip and form_value(form, "perception") == "1"
        support = not skip and form_value(form, "support") == "1"
        proactive = not skip and form_value(form, "proactive") == "1"
        support_perception = not skip and form_value(form, "support_perception") == "1"
        try:
            await self.service.finish(
                ticket=ticket,
                nickname=nickname,
                character=character,
                timezone=timezone,
                share_key=share_key,
                memory=memory,
                perception=perception,
                support=support,
                proactive=proactive,
                support_perception=support_perception,
            )
        except SetupError as exc:
            model = self.service.verified_model(ticket)
            if exc.test_required or model is None:
                return self._model_form(request, error=str(exc))
            if exc.clear_inputs:
                nickname = character = ""
                timezone = self.timezone
            return self._render(
                request,
                "setup",
                status=400,
                error=str(exc),
                ticket=ticket,
                verified_model=model,
                nickname=nickname,
                character=character,
                zones=await asyncio.to_thread(_timezones),
                timezone=timezone,
                share_key=share_key,
                memory=memory,
                perception=perception,
                support=support,
                proactive=proactive,
                support_perception=support_perception,
            )
        self._owner = None
        self._ticket = ""
        response = redirect(request, "/admin/devices?welcome=1")
        response.force_close()  # Follow the redirect on the newly started HTTP service.
        return response


async def _health(request: web.Request) -> web.Response:
    return web.json_response({"status": "setup_required"})


@web.middleware
async def _errors(
    request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
) -> web.StreamResponse:
    try:
        return await handler(request)
    except web.HTTPException as exc:
        return web.Response(status=exc.status, text="请求无效，请检查地址或表单内容。")
    except Exception as exc:
        # Third-party exception messages may contain credentials.
        get_logger("setup").error("首次设置失败", extra={"error_type": type(exc).__name__})
        return web.Response(status=500, text="服务暂时不可用，请稍后重试。")


def create_setup_app(service: SetupService, auth: AdminAuth) -> web.Application:
    app = web.Application(middlewares=[auth.headers, _errors, auth.authorize])
    panel = _SetupPanel(service, auth)
    panel.add_session_routes(app)
    app.router.add_get("/health", _health)
    app.router.add_get(_SETUP, panel.setup)
    app.router.add_post(_SETUP + "/test", panel.test_model)
    app.router.add_post(_SETUP + "/finish", panel.finish)
    return app
