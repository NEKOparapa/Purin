"""Browser forms and memory views for the Purin administrator."""

import asyncio
import sqlite3
from collections.abc import Mapping
from functools import cache
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import available_timezones

import segno
from aiohttp import web
from jinja2 import Environment, PackageLoader, select_autoescape

from purin.config.api_keys import APIKeyUsage
from purin.config.models import HTTPAdminSettings
from purin.events.core.support import PatrolSchedule, Rule
from purin.events.integrations.devices import DEVICE_FRESH_SECONDS
from purin.events.storage.repositories.support import instant
from purin.interfaces.admin import memory_reader, record_data
from purin.interfaces.admin.auth import LOGIN, AdminAuth, form_value, redirect
from purin.interfaces.http_routes.common import HTTP_INTERFACE, HTTPError
from purin.interfaces.http_routes.pairing import PAIRING_MINUTES

_DEVICES = "/admin/devices"
_KEYS = "/admin/keys"
_MEMORY = "/admin/memory"
_RECORDS = "/admin/records"
_SETTINGS = "/admin/settings"
_AGENT_RUNS = "/admin/agent-runs"
_EVENTS = "/admin/events"
_RECORD_PAGES = {
    _AGENT_RUNS: (
        "Agent运行",
        {
            "chat": "主 Agent",
            "perceptionagent": "感知 Agent",
            "memoryagent": "记忆 Agent",
            "supportagent": "支援 Agent",
        },
    ),
    _EVENTS: (
        "事件记录",
        {
            "conversation": "交流层",
            "notification": "通知层",
            "perception": "感知层",
            "record": "记录层",
        },
    ),
}
_MEMORY_AREAS = {
    "agent-character": "角色",
    "about-user": "用户档案",
    "blackboard": "共享黑板",
    "note": "笔记",
    "log": "日志",
    "support": "支援",
}


@cache
def _timezones() -> tuple[str, ...]:
    return tuple(sorted(available_timezones()))


def _elapsed(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds} 秒前"
    if seconds < 3600:
        return f"{seconds // 60} 分钟前"
    if seconds < 86400:
        return f"{seconds // 3600} 小时前"
    return f"{seconds // 86400} 天前"


class AdminPanel:
    def __init__(
        self,
        settings: HTTPAdminSettings,
        environ: Mapping[str, str] | None,
        *,
        bucket_threshold: int,
        auth: AdminAuth | None = None,
        landing_page: str = _DEVICES,
    ) -> None:
        self.auth = auth or AdminAuth(settings, environ)
        self.landing_page = landing_page
        self.templates = Environment(
            loader=PackageLoader("purin.interfaces.admin"),
            autoescape=select_autoescape(),
        )
        self.templates.filters["elapsed"] = _elapsed
        self.templates.globals["record_pages"] = _RECORD_PAGES
        self.templates.globals["bucket_threshold"] = bucket_threshold

    def add_session_routes(self, app: web.Application) -> None:
        router = app.router
        router.add_get("/admin", self.home)
        router.add_get("/admin/", self.home)
        router.add_get(LOGIN, self.login)
        router.add_post(LOGIN, self.login)
        router.add_post("/admin/logout", self.logout)
        router.add_static("/admin/static", Path(__file__).parent / "static")

    def add_routes(self, app: web.Application) -> None:
        self.add_session_routes(app)
        router = app.router
        router.add_get("/admin/health", self.health)
        router.add_get(_DEVICES, self.devices)
        router.add_post(_DEVICES, self.devices)
        router.add_get(_KEYS, self.keys)
        router.add_post(_KEYS, self.keys)
        router.add_get(_MEMORY, self.memory)
        router.add_get("/admin/support", self.support)
        router.add_post("/admin/support", self.support)
        router.add_get(_SETTINGS, self.settings)
        router.add_post(_SETTINGS, self.settings)
        router.add_get(_RECORDS, self.records)
        for path in _RECORD_PAGES:
            router.add_get(path, self.records)
        router.add_get("/admin/agents", self.agents)
        router.add_get("/admin/agents/snapshot", self.agent_data, name="agent_snapshot")
        router.add_get("/admin/agents/activity", self.agent_data, name="agent_activity")
        router.add_get("/admin/agents/inspect", self.inspect_agent)
        scoped = _RECORDS + "/c-{admin_conversation}"
        for path, handler in (
            ("/history", record_data.history),
            ("/history/perceptions/{event_id}/stages", record_data.perception_stages),
            ("/history/perception-runs/{run_id}/activities", record_data.perception_run_activities),
            ("/history/files/{id}", record_data.attachment),
            ("/items", record_data.list_items),
            ("/items/{item_id}", record_data.get_item_content),
        ):
            router.add_get(scoped + path, handler)

    def _render(
        self,
        request: web.Request,
        page: str,
        *,
        status: int = 200,
        fragment: str | None = None,
        **context: object,
    ) -> web.Response:
        headers: dict[str, str] = {}
        if page != "login":
            context["csrf"] = self.auth.session(request).csrf
            context["has_support"] = HTTP_INTERFACE in request.app and bool(
                request.app[HTTP_INTERFACE].gateway.store.support.users
            )
            headers["Vary"] = "HX-Request"
            template = (
                f"fragments/{fragment or page}.html"
                if request.headers.get("HX-Request") == "true"
                else f"{page}.html"
            )
        else:
            template = "login.html"
        return web.Response(
            text=self.templates.get_template(template).render(page=page, **context),
            content_type="text/html",
            status=status,
            headers=headers,
        )

    async def home(self, request: web.Request) -> web.Response:
        return redirect(request, self.landing_page)

    async def health(self, request: web.Request) -> web.Response:
        architecture = request.app[HTTP_INTERFACE].agent_architecture
        if architecture is None:
            raise HTTPError(503, "runtime_unavailable")
        try:
            snapshot = architecture.health()
        except sqlite3.Error:
            raise HTTPError(503, "runtime_health_unavailable") from None
        status = 503 if snapshot["status"] == "unavailable" else 200
        return web.json_response(snapshot, status=status)

    async def agents(self, request: web.Request) -> web.Response:
        support = request.app[HTTP_INTERFACE].gateway.store.support
        return self._render(
            request, "agents", support_config=support.cfg if support.users else None
        )

    async def agent_data(self, request: web.Request) -> web.Response:
        architecture = request.app[HTTP_INTERFACE].agent_architecture
        if architecture is None:
            raise HTTPError(503, "agent_architecture_unavailable")
        details = request.match_info.route.name == "agent_snapshot"
        return web.json_response(await architecture.snapshot(details=details))

    async def inspect_agent(self, request: web.Request) -> web.Response:
        architecture = request.app[HTTP_INTERFACE].agent_architecture
        if architecture is None:
            raise HTTPError(503, "agent_architecture_unavailable")
        query = request.query
        if (
            set(query) not in ({"role"}, {"role", "request_id"}, {"role", "conversation"})
            or any(len(query.getall(key)) != 1 or not query[key] for key in query)
        ):
            raise HTTPError(400, "invalid_query")
        try:
            result = await architecture.inspect(
                query["role"], request_id=query.get("request_id"),
                conversation=query.get("conversation"),
            )
        except LookupError:
            raise HTTPError(404, "agent_input_not_found") from None
        return web.json_response(result)

    async def records(self, request: web.Request) -> web.Response:
        scopes = request.app[HTTP_INTERFACE].gateway.store.conversation_scopes()
        conversation = request.query.get("conversation", scopes[0][1] if scopes else "")
        view = request.query.get("view", "conversation" if request.path == _EVENTS else "chat")
        path = next((p for p, (_, views) in _RECORD_PAGES.items() if view in views), None)
        allowed = {"conversation", "view"}
        if view in {"perceptionagent", "memoryagent", "supportagent"}:
            allowed.add("run_id")
        if path is None or request.path not in (_RECORDS, path) or any(
            key not in allowed or len(request.query.getall(key)) != 1
            for key in request.query
        ):
            raise HTTPError(400, "invalid_query")
        run_id = request.query.get("run_id")
        if run_id is not None and (
            not run_id.isascii() or not run_id.isdecimal() or len(run_id) > 19
            or not 1 <= int(run_id) <= 2**63 - 1
        ):
            raise HTTPError(400, "invalid_query")
        if "conversation" in request.query and not any(c == conversation for _, c in scopes):
            raise HTTPError(404, "conversation_not_found")
        if request.path == _RECORDS:
            return redirect(request, str(request.rel_url.with_path(path).with_query(request.query)))
        title, views = _RECORD_PAGES[path]
        if not request.app[HTTP_INTERFACE].gateway.store.support.users and view != "supportagent":
            views = {k: v for k, v in views.items() if k != "supportagent"}
        return self._render(
            request,
            "records",
            conversation=conversation,
            record_path=path,
            record_title=title,
            views=views,
            view=view,
            run_id=run_id,
        )

    async def login(self, request: web.Request) -> web.Response:
        if self.auth.signed_in(request):
            return redirect(request, self.landing_page)
        if request.method != "POST":
            return self._render(request, "login")
        valid = await self.auth.check_password(form_value(await request.post(), "password"))
        if valid is None:
            response = self._render(
                request, "login", status=429, error="尝试次数过多，请稍后再试。"
            )
            response.headers["Retry-After"] = "60"
            return response
        if not valid:
            return self._render(request, "login", status=401, error="管理员口令错误。")
        response = redirect(request, self.landing_page)
        self.auth.start(request, response)
        return response

    async def logout(self, request: web.Request) -> web.Response:
        response = redirect(request, LOGIN)
        self.auth.end(request, response)
        return response

    async def devices(self, request: web.Request) -> web.Response:
        interface = request.app[HTTP_INTERFACE]
        store = interface.gateway.store
        error = notice = pair_url = ""
        status = 200
        history_open = False
        if request.method == "POST":
            form = await request.post()
            operation = form_value(form, "operation")
            if operation == "pair" and interface.pairing is not None:
                origin = interface.public_url or f"https://{request.host}"
                pair_url = f"{origin}/#purin-pair={interface.pairing.create()}"
            elif operation == "delete":
                device_id = form_value(form, "device_id").strip()
                try:
                    interface.devices.archive(device_id)
                    interface.device_capabilities.forget(device_id)
                    notice = "设备已移至历史设备。"
                    history_open = True
                except LookupError:
                    error, status = "找不到这台设备。", 404
            else:
                error, status = "不支持的设备操作。", 400

        bindings = interface.devices.list()
        if request.method == "GET":
            if request.query.get("section") == "wait":
                return redirect(request, _DEVICES) if bindings else web.Response(status=204)
            if not bindings and request.query.get("welcome") == "1":
                origin = interface.public_url or f"https://{request.host}"
                return self._render(
                    request, "setup", welcome=True, origin=origin,
                    local_only=urlsplit(origin).hostname in {"localhost", "127.0.0.1", "::1"},
                    pairing_minutes=PAIRING_MINUTES,
                )
        profiles = {
            user: store.devices.profiles(user)
            for user in {binding.user_id for binding, _ in bindings}
        }
        groups: dict[str, list[dict[str, object]]] = {"online": [], "offline": [], "archived": []}
        for binding, active in bindings:
            profile = profiles[binding.user_id].get(binding.device_id)
            presence, age = interface.device_capabilities.presence(binding.device_id)
            group = "archived"
            if active:
                group = "online" if presence == "online" else "offline"
            groups[group].append(
                {
                    "binding": binding,
                    "name": (profile.name if profile else None) or binding.display_name,
                    "platform": profile.platform if profile else None,
                    "age": age,
                    "sensing": interface.device_capabilities.sensing(binding.device_id),
                }
            )
        return self._render(
            request,
            "devices",
            status=status,
            fragment="device_roster"
            if request.method == "GET" and request.query.get("section") == "status"
            else None,
            groups=groups,
            fresh_seconds=DEVICE_FRESH_SECONDS,
            history_open=history_open,
            error=error,
            notice=notice,
            pair_url=pair_url,
            pair_qr=segno.make_qr(pair_url, error="M").png_data_uri(scale=6) if pair_url else "",
            pairing_minutes=PAIRING_MINUTES,
        )

    async def keys(self, request: web.Request) -> web.Response:
        registry = request.app[HTTP_INTERFACE].api_keys
        if registry is None:
            return self._render(
                request,
                "keys",
                status=503,
                error="密钥服务暂不可用。",
                groups={},
                credentials={},
                total_count=0,
                configured_count=0,
                override_count=0,
            )
        if any(key != "key" or len(request.query.getall(key)) != 1 for key in request.query):
            raise HTTPError(400, "invalid_query")
        usages, credentials = await asyncio.to_thread(registry.admin_overview)
        usages_by_id = {usage.key_id: usage for usage in usages}

        error = item_error = item_notice = ""
        active_id: str | None = None
        selected_id: str | None = None
        status = 200
        if request.method == "POST":
            form = await request.post()
            key_id = form_value(form, "key_id")
            operation = form_value(form, "operation") or "update"
            if key_id not in usages_by_id:
                error, status = "找不到这个模型密钥设置。", 404
            elif operation == "clear":
                active_id = key_id
                try:
                    await asyncio.to_thread(registry.clear, key_id)
                except OSError:
                    item_error, status = "密钥保存失败，请检查服务端存储。", 503
                else:
                    usages, credentials = await asyncio.to_thread(registry.admin_overview)
                    item_notice = (
                        "已清除独立密钥，恢复使用默认来源。"
                        if credentials[key_id].configured
                        else "已清除此项的独立密钥。"
                    )
            elif operation == "update":
                active_id = key_id
                try:
                    await asyncio.to_thread(registry.update, key_id, form_value(form, "api_key"))
                except ValueError:
                    item_error, status = "密钥格式无效，请检查是否有空格或换行。", 400
                except OSError:
                    item_error, status = "密钥保存失败，请检查服务端存储。", 503
                else:
                    if key_id == "slot:vision":
                        request.app[HTTP_INTERFACE].desktop_windows.wake.set()
                    usages, credentials = await asyncio.to_thread(registry.admin_overview)
                    item_notice = "独立密钥已保存，后续请求将使用新值。"
            else:
                error, status = "不支持的密钥操作。", 400
        elif "key" in request.query:
            queried = request.query["key"]
            if queried not in usages_by_id:
                error, status = "找不到这个模型密钥设置。", 404
            else:
                selected_id = queried

        groups: dict[str, list[APIKeyUsage]] = {}
        for usage in usages:
            groups.setdefault(usage.group, []).append(usage)
        configured_count = sum(1 for usage in usages if credentials[usage.key_id].configured)
        override_count = sum(1 for usage in usages if credentials[usage.key_id].overridden)
        return self._render(
            request,
            "keys",
            status=status,
            groups=groups,
            credentials=credentials,
            total_count=len(usages),
            configured_count=configured_count,
            override_count=override_count,
            selected_id=selected_id,
            active_id=active_id,
            error=error,
            item_error=item_error,
            item_notice=item_notice,
        )

    async def memory(self, request: web.Request) -> web.Response:
        interface = request.app[HTTP_INTERFACE]
        if any(key != "path" or len(request.query.getall(key)) != 1 for key in request.query):
            raise HTTPError(400, "invalid_query")
        vault = interface.memory_vaults.get(interface.memory_user_id)
        if vault is None:
            return self._render(request, "memory", areas=None)
        path = request.query.get("path", "")

        status = 200
        error = ""
        document: memory_reader.MemoryDocument | None = None
        areas: dict[str, list[dict[str, object]]] = {area: [] for area in _MEMORY_AREAS}
        if interface.memory_user_id not in interface.gateway.store.support.users:
            del areas["support"]
        try:
            files = await asyncio.to_thread(vault.list_files, max_depth=5)
        except (OSError, ValueError):
            error, status = "记忆目录暂不可读。", 503
        else:
            for item in files:
                area = str(item["path"]).partition("/")[0]
                if not item["is_dir"] and area in areas:
                    item["display_title"] = memory_reader.display_title(item)
                    areas[area].append(item)

        catalog_files = (item for group in areas.values() for item in group)
        if path:
            selected = next((item for item in catalog_files if item["path"] == path), None)
        else:
            selected = next(iter(areas["note"]), None) or next(catalog_files, None)
        if path and selected is None and not error:
            error, status = "找不到此记忆文件，或该文件无法读取。", 404
        if selected is not None:
            path = str(selected["path"])
            try:
                document = await asyncio.to_thread(memory_reader.read_document, vault, selected)
            except (FileNotFoundError, PermissionError, ValueError):
                error, status = "找不到此记忆文件，或该文件无法读取。", 404
            except OSError:
                error, status = "读取记忆时发生错误。", 503
        return self._render(
            request,
            "memory",
            status=status,
            path=path,
            selected=selected,
            areas=areas,
            area_labels=_MEMORY_AREAS,
            document_title=document["document_title"] if document else "",
            preview=document["preview"] if document else None,
            file_info=document["file_info"] if document else [],
            frontmatter=document["frontmatter"] if document else None,
            error=error,
        )

    async def support(self, request: web.Request) -> web.Response:
        interface = request.app[HTTP_INTERFACE]
        r = interface.gateway.store.support
        users = sorted(r.users)
        if not users:
            return self._render(request, "support", data=None)
        user = request.query.get("user", users[0])
        if user not in r.users:
            raise HTTPError(404, "unknown_support_account")
        notice = ""
        error = ""
        if request.method == "POST":
            form = await request.post()
            op = form_value(form, "op")
            key = form_value(form, "key")
            try:
                with r.store._transaction():
                    if op in {"pause", "resume"}:
                        if op == "pause":
                            r.cancel(user)
                        else:
                            r.reset_timers(user)
                        r.db.execute(
                            "UPDATE support_state SET paused=?,coverage=?,"
                            "last_review=0,policy_epoch=policy_epoch+1 WHERE user_id=?",
                            (int(op == "pause"), r.now(), user),
                        )
                    elif op in {"close", "pause_focus", "resume_focus"}:
                        r.change_focus(
                            user,
                            key,
                            {"close": "closed", "pause_focus": "paused", "resume_focus": "active"}[
                                op
                            ],
                            "user",
                        )
                    elif op in {"pause_rule", "retire", "preview", "restore"}:
                        row = r.fetch(
                            "SELECT r.*,f.room FROM support_rules r "
                            "JOIN support_focus f ON r.focus_id=f.id "
                            "WHERE r.id=? AND r.user_id=?",
                            key,
                            user,
                        )
                        version = int(form_value(form, "version"))
                        if version != row["revision"]:
                            raise ValueError("版本已改变，请刷新页面。")
                        if op in {"pause_rule", "retire"}:
                            r.rules.control(
                                user,
                                row["room"],
                                key,
                                version,
                                "paused" if op == "pause_rule" else "retired",
                                "user",
                                "用户调整规则",
                            )
                        else:
                            revision = int(form_value(form, "revision"))
                            raw = r.fetch(
                                "SELECT spec FROM support_rule_versions "
                                "WHERE user_id=? AND rule_id=? AND revision=?",
                                user,
                                key,
                                revision,
                            )
                            spec = Rule.model_validate_json(raw["spec"])
                            report = r.rules.preview(user, row["room"], spec, key, version, "user")
                            if op == "restore":
                                r.rules.publish(
                                    user,
                                    row["room"],
                                    spec,
                                    key,
                                    version,
                                    "user",
                                    f"恢复第 {revision} 版",
                                    [],
                                    report,
                                )
                            else:
                                notice = (
                                    f"规则第 {revision} 版 · 近七天试跑 {report['replay']}"
                                    f" · 下一时刻 {report['next_slots']}"
                                )
                    elif op == "forget_preference":
                        preference = r.fetch(
                            "SELECT room,target FROM support_preferences "
                            "WHERE user_id=? AND rowid=?",
                            user,
                            int(key),
                        )
                        r.db.execute(
                            "DELETE FROM support_preferences WHERE user_id=? AND rowid=?",
                            (user, int(key)),
                        )
                        r.refresh_inbox_blocks(user, preference["room"], preference["target"])
                        r.db.execute(
                            "UPDATE support_state SET policy_epoch=policy_epoch+1 WHERE user_id=?",
                            (user,),
                        )
                        r.action(
                            user,
                            preference["room"],
                            "",
                            "",
                            "user",
                            "解除限制 · " + preference["target"],
                        )
                    elif op == "retry_publication":
                        r.db.execute(
                            "UPDATE support_publications SET error=NULL WHERE user_id=? AND path=?",
                            (user, key),
                        )
                    elif op == "reset_patrol":
                        rooms = r.store.user_conversation_ids(user)
                        r.set_patrol(
                            user,
                            rooms[0] if rooms else "",
                            "admin",
                            PatrolSchedule(),
                            "恢复默认 06:00",
                            actor="user",
                        )
                    else:
                        raise ValueError("不支持此操作")
                if not notice:
                    interface.gateway.wakeup("notification", user)
                    return redirect(request, str(request.rel_url))
            except (ValueError, LookupError, sqlite3.IntegrityError, OverflowError) as exc:
                error = f"无法执行操作。请核对权限、规则版本和失效时间。{str(exc)[:150]}"
        data = r.inspect(user)

        def local(ts: float | None) -> str:
            return instant(ts).astimezone(r.zone).strftime("%m-%d %H:%M") if ts else "—"

        return self._render(
            request,
            "support",
            data=data,
            notice=notice,
            error=error,
            users=users,
            user=user,
            local=local,
            runs=r.count(user, "runs"),
            requests=r.count(user,"requests"),
            tokens=r.count(user,"input_tokens"),
            wakes=r.count(user,"main_wakes"),
            contacts=r.count(user, "contacts"),
            limits=r.cfg,
            publications=r.rows(
                "SELECT path,error FROM support_publications WHERE user_id=? AND error IS NOT NULL",
                user,
            ),
            status=400 if error else 200,
        )

    async def settings(self, request: web.Request) -> web.Response:
        interface = request.app[HTTP_INTERFACE]
        if request.query:
            raise HTTPError(400, "invalid_query")
        if not interface.memory_vaults:
            return self._render(
                request, "settings", plan=None, status=503 if request.method == "POST" else 200
            )

        gateway = interface.gateway
        memory = gateway.store.memory
        zones = await asyncio.to_thread(_timezones)
        if request.method == "POST":
            form = await request.post()
            fields = set(form) - {"csrf"}
            if not fields or not fields <= {"interval_days", "local_time", "timezone"}:
                return web.Response(status=400, text="无法识别修改的设置。")
            timezone = form_value(form, "timezone") if "timezone" in fields else None
            if timezone is not None and timezone not in zones:
                return web.Response(status=400, text="请选择有效的时间地区。")
            try:
                memory.set_schedule(
                    interface.memory_user_id,
                    interval_days=int(form_value(form, "interval_days"))
                    if "interval_days" in fields
                    else None,
                    local_time=form_value(form, "local_time") if "local_time" in fields else None,
                    timezone=timezone,
                )
            except ValueError:
                return web.Response(
                    status=400, text="整理间隔须为 1 至 3650 天，触发时间须为有效的时分。"
                )
            gateway.wakeup("memory_schedule", interface.memory_user_id)
            if (
                request.headers.get("Accept") == "text/plain"
                or request.headers.get("HX-Request") == "true"
            ):
                return web.Response(status=204)
            return redirect(request, _SETTINGS)
        return self._render(
            request,
            "settings",
            plan=memory.schedule(interface.memory_user_id),
            zones=zones,
        )
