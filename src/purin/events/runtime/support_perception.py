"""Short, account-scoped activity hints for support. Never forward a timeline transcript."""

import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem
from purin.events.core.desktop import compact_window_title, observation_time
from purin.events.core.perception_rules import RuleDecision, filter_window, is_purin_activity
from purin.events.core.support import CATALOG
from purin.events.storage.repositories.support import SupportStore, instant
from purin.memory.security import contains_secret

_PRIVATE = re.compile(
    r"[\x00-\x1f@<>\\]|://|(?:^|\s)/|[a-z0-9_-]{32,}|\d{7,}|(?:\d{1,3}\.){3}\d{1,3}"
    r"|\d+\.\d{4,}|地图|导航|定位|地址|邮箱|邮件|密码|密钥|验证码|私聊|微信|飞书|钉钉"
    r"|账[户号]|帐[户号]|口令|校验码|安全码|令牌|银行卡|订单号|支付|登录|安全活动"
    r"|account|sign[ -]?in|login|passcode|one.time.code|(?:otp|uid|user|id)\d"
    r"|maps|mail|outlook|wechat|weixin|telegram|whatsapp|discord|slack|\bqq\b|teams"
    r"|password|token|secret|api[_ -]?key|\[(?:event|activity|schedule|feedback|focus):",
    re.IGNORECASE,
)
_BACKGROUND = {
    "新标签页",
    "新建标签页",
    "new tab",
    "empty tab",
    "快速设置",
    "quick settings",
    "管理控制台",
    "admin console",
    "home",
    "首页",
    "主页",
}
_PROBLEM = re.compile(
    r"失败|超时|报错|错误|无法|不能|异常|崩溃|卡住|排查|故障|不兼容|"
    r"\b(error|failed|failure|timeout|troubleshooting|exception|crash|not working)\b",
    re.IGNORECASE,
)
# A narrow topic cue (e.g. a model number), never the full text of a fleeting visit.
_MODEL = re.compile(
    r"(?<![a-z0-9_])[a-z]{2,6}-?\d{1,5}(?:-?[a-z]\d?)?(?![a-z0-9_])", re.I | re.ASCII
)


@dataclass
class _Hint:
    text: str
    priority: int
    ref: str
    at: float
    seq: int
    count: int = 1


@dataclass
class _Brief:
    visits: list[_Hint]
    start: float
    seconds: float
    threshold: int

    @property
    def recurring(self) -> bool:
        return len(self.visits) >= 3 and round(self.seconds, 6) > self.threshold


def _label(value: object, limit: int = 64) -> str:
    if (
        not isinstance(value, str)
        or len(value) > 200
        or not value.isprintable()
        or contains_secret(value)
        or _PRIVATE.search(value)
    ):
        return ""
    return " ".join(value.split())[:limit]


def _desktop(
    row: Mapping[str, Any], app: str, since: float, now: float, brief: dict[str, _Brief]
) -> list[tuple[str, int]]:
    # Replay the recorded dwell rules without input segments. A keystroke cannot
    # rescue a fleeting title here. The rendered perception_line may include typed text.
    window = row["window"]
    if is_purin_activity(row["signal"], window):
        return []
    start = observation_time(window.get("started_at"))
    end = observation_time(window.get("ended_at"))
    if any(t and not since <= t.timestamp() <= now for t in (start, end)):
        return []
    if start and end and start > end:
        return []
    threshold = row["dwell_threshold"]
    if type(threshold) is not int or threshold < 0:
        return []
    decisions: list[RuleDecision] = []
    kept = filter_window(
        window, decisions, threshold=threshold, deduct_short=bool(row["deduct_short"])
    )
    if not kept:
        return []

    def title(value: object) -> str:
        label = compact_window_title(_label(value, 200), app)
        return (
            "" if label.casefold() in _BACKGROUND or label.casefold() == app.casefold() else label
        )

    titles: dict[str, None] = {}
    if not window.get("work_objects"):
        if name := title(kept.get("window_title")):
            titles[name] = None
    elif kept is not window and start and end:
        # Changes have already been verified and timed by filter_window. Invalid
        # sequences return the original object, so cannot contribute even partial hints.
        short: dict[str, float] = {}
        for decision in decisions:
            if decision["kind"] != "title" or not (name := title(decision["label"])):
                continue
            if decision["kept"]:
                titles[name] = None
            elif decision["seconds"] > 0:
                short[name] = short.get(name, 0) + decision["seconds"]
        for name, seconds in short.items():
            if name in titles or not (topic := _MODEL.search(name)) or topic[0] == name:
                continue
            key = f"{app} · {name}".casefold()
            item = brief.get(key)
            text = f"{app} · 多次短暂查看 {topic[0]}（弱线索）"
            hint = _Hint(text, 2, row["source_ref"], row["occurred"], row["seq"])
            if item is None:
                brief[key] = _Brief([hint], start.timestamp(), seconds, threshold)
            elif end.timestamp() <= item.start:
                # Require separate non-overlapping visits, not a flurry of tab switches.
                item.start = start.timestamp()
                item.seconds += seconds
                item.threshold = max(item.threshold, threshold)
                item.visits.append(hint)
    hints = [
        (f"{app} · {name[:64]}", 4 if _PROBLEM.search(name) else 3 if _MODEL.search(name) else 2)
        for name in reversed(titles)
    ]
    return hints or [(app, 0)]


def _summaries(
    row: Mapping[str, Any], since: float, now: float, brief: dict[str, _Brief]
) -> list[tuple[str, int]]:
    fields = row["fields"]
    match row["signal"]:
        case "desktop.window_span":
            app = _label(fields.get("foreground_app"), 32)
            return _desktop(row, app, since, now, brief) if app else []
        case "mobile.app_usage":
            app = _label(fields.get("foreground_app"), 32)
            return [(f"手机 · {app}", 0)] if app else []
        case "reader.progress":
            book = _label(fields.get("book_id"))
            chapter = fields.get("chapter")
            progress = f"第 {chapter} 章" if type(chapter) is int and 0 <= chapter < 100000 else ""
            text = " · ".join(
                filter(None, ["阅读", book, "读完" if fields.get("at_end") else progress])
            )
            return [(text, 2 if book else 0)]
        case "mobile.location":
            place = {"arrival": "到达", "departure": "离开"}.get(fields.get("kind"))
            return [(place, 0)] if place else []
    return []


def support_activity_text(
    r: SupportStore, item: ActivityItem, seq: int, threshold: int, deduct_short: bool
) -> str:
    """Use the same approved fields and title rules even after discovery signals expire."""
    if (
        not r.active(item.user_id)
        or not r.cfg.allow_perception
        or item.event_type != "state.observed"
        or not isinstance(item.content, dict)
    ):
        return ""
    key = item.content.get("state_key")
    value = item.content.get("value")
    if not isinstance(key, str) or key not in r.catalog or not isinstance(value, dict):
        return ""
    now = r.now()
    coverage = r.state(item.user_id)["coverage"]
    if (
        not coverage <= item.occurred_at.timestamp() <= now
        or not coverage <= item.known_at.timestamp() <= now
    ):
        return ""
    if item.valid_until and item.valid_until.timestamp() <= now:
        return ""
    if key == "mobile.location" and not r.cfg.allow_location:
        return ""
    fields = {
        k: v
        for k, v in value.items()
        if type(v) is CATALOG[key].get(k)
        and (not isinstance(v, str) or len(v) <= 128 and not contains_secret(v))
    }
    window = {
        k: value.get(k)
        for k in (
            "foreground_app",
            "started_at",
            "ended_at",
            "duration_seconds",
            "window_title",
            "work_objects",
        )
    }
    labels = _summaries(
        dict(
            fields=fields,
            window=window,
            signal=key,
            seq=seq,
            source_ref=f"activity:{seq}",
            occurred=item.occurred_at.timestamp(),
            dwell_threshold=threshold,
            deduct_short=deduct_short,
        ),
        coverage,
        now,
        {},
    )
    return " · ".join(text for text, _ in labels)


def _select(hints: list[_Hint], weak: list[_Hint], zone: ZoneInfo) -> list[_Hint]:
    """Reserve room for recent activity, persistent topics and diverse sources."""
    if not hints:
        return []
    ordered = sorted(hints, key=lambda h: (h.at, h.seq), reverse=True)
    ranked = sorted(ordered, key=lambda h: (h.priority, h.count), reverse=True)
    daily: dict[date, _Hint] = {}
    sources: dict[str, _Hint] = {}
    for hint in ranked:
        if hint.priority:
            daily.setdefault(instant(hint.at).astimezone(zone).date(), hint)
            sources.setdefault(hint.text.partition(" · ")[0].casefold(), hint)
    anchors = [ordered[0], *daily.values()]
    anchors.extend(h for h in ranked if h.priority == 4)
    # At most one recurring brief topic, ahead of generic titles but never errors.
    if weak:
        anchors.append(max(weak, key=lambda h: (h.count, h.at, h.seq)))
    selected: dict[str, _Hint] = {}
    for hint in [*anchors, *sources.values(), *ranked]:
        selected.setdefault(hint.text.casefold(), hint)
        if len(selected) == 12:
            break
    return sorted(selected.values(), key=lambda h: (h.at, h.seq), reverse=True)


def _observations(
    r: SupportStore, user: str, since: float, brief: dict[str, _Brief], *, sample: bool
) -> Iterator[_Hint]:
    """Apply the same account, visibility and dwell checks for startup and keyword lookup."""
    if not r.active(user) or not r.cfg.allow_perception:
        return
    now = r.now()
    since = max(since, r.state(user)["coverage"], now - 7 * 86400)
    # Sample busy hours for startup only. A keyword lookup can reach older visits in that hour.
    position = (
        "row_number() OVER (PARTITION BY CAST(occurred/3600 AS INTEGER) "
        "ORDER BY occurred DESC,seq DESC)"
        if sample
        else "1"
    )
    rows = r.db.execute(
        f"""
        WITH samples AS (
            SELECT seq,signal,source_ref,occurred,fields,user_id,room,
                {position} AS position
            FROM support_signals
            WHERE user_id=? AND occurred BETWEEN ? AND ?
                AND known BETWEEN ? AND ? AND (valid_until IS NULL OR valid_until>?)
                AND signal IN ('desktop.window_span','mobile.app_usage',
                               'reader.progress','mobile.location')
        )
        SELECT s.seq,s.signal,s.source_ref,s.occurred,s.fields,p.dwell_threshold,p.deduct_short,
            CASE WHEN s.signal='desktop.window_span' THEN json_object(
                'foreground_app',json_extract(i.data,'$.content.value.foreground_app'),
                'started_at',json_extract(i.data,'$.content.value.started_at'),
                'ended_at',json_extract(i.data,'$.content.value.ended_at'),
                'duration_seconds',json_extract(i.data,'$.content.value.duration_seconds'),
                'window_title',json_extract(i.data,'$.content.value.window_title'),
                'work_objects',json_extract(i.data,'$.content.value.work_objects')
            ) END AS window
        FROM samples s
        JOIN activity_items i ON i.seq=CAST(substr(s.source_ref,10) AS INTEGER)
            AND s.source_ref='activity:'||i.seq AND i.user_id=s.user_id AND i.canonical_change
        JOIN activity_projections p ON p.activity_seq=i.seq AND trim(p.perception_line)!=''
        JOIN perception_events e ON e.event_id=i.activity_id AND e.filter_reason IS NULL
            AND e.user_id=s.user_id AND coalesce(e.conversation_id,'')=s.room
        WHERE s.position<=96 AND i.occurred_at=s.occurred
        ORDER BY s.occurred DESC,s.seq DESC
        """,
        (user, since, now, since, now, now),
    )
    for row in rows:
        if row["signal"] not in r.catalog:
            continue
        if row["signal"] == "mobile.location" and not r.cfg.allow_location:
            continue
        data = dict(row)
        data["fields"] = json.loads(row["fields"])
        if row["window"]:
            data["window"] = json.loads(row["window"])
        for label, priority in _summaries(data, since, now, brief):
            yield _Hint(label, priority, row["source_ref"], row["occurred"], row["seq"])


def recent_perception(r: SupportStore, user: str, since: float) -> list[str]:
    """Merge recently authorized observations, retaining the latest usable reference."""
    topics: dict[str, _Hint] = {}
    brief: dict[str, _Brief] = {}
    for hint in _observations(r, user, since, brief, sample=True):
        key = hint.text.casefold()
        if key in topics:
            topics[key].count += 1
        else:
            topics[key] = hint
    weak = []
    for name, item in brief.items():
        if name not in topics and item.recurring:
            item.visits[0].count = len(item.visits)
            weak.append(item.visits[0])
    lines = []
    for h in _select(list(topics.values()), weak, r.zone):
        stamp = instant(h.at).astimezone(r.zone).strftime("%m-%d %H:%M")
        count = f"（共 {h.count} 次）" if h.count > 1 else ""
        lines.append(f"- [{h.ref}] {stamp} · {h.text}{count}")
    return lines


def search_perception(
    r: SupportStore, user: str, since: float, query: str, limit: int
) -> list[str]:
    """Match only publishable labels, never hidden titles or rendered transcripts."""
    needle = query.strip().casefold()
    if not needle or limit <= 0:
        return []
    brief: dict[str, _Brief] = {}
    matches: dict[str, _Hint] = {}
    for hint in _observations(r, user, since, brief, sample=False):
        # Finish comparing titles from the last matching activity before stopping.
        if len(matches) == limit and hint.ref not in matches:
            break
        if needle not in hint.text.casefold():
            continue
        current = matches.get(hint.ref)
        if current is None or current.priority < hint.priority:
            matches[hint.ref] = hint
    # Only fill spare slots with weak cues so repeated visits cannot bury concrete evidence.
    selected = list(matches.values())
    if len(selected) < limit:
        weak: dict[str, _Hint] = {}
        for item in brief.values():
            if item.recurring and needle in item.visits[0].text.casefold():
                for hint in item.visits[:limit]:
                    if hint.ref not in matches:
                        weak.setdefault(hint.ref, hint)
        newest = sorted(weak.values(), key=lambda h: (h.at, h.seq), reverse=True)
        selected.extend(newest[: limit - len(selected)])
    lines = []
    for hint in sorted(selected, key=lambda h: (h.at, h.seq), reverse=True):
        stamp = instant(hint.at).astimezone(r.zone).strftime("%Y-%m-%d %H:%M:%S")
        lines.append(f"- [{hint.ref}] {stamp} · {hint.text}")
    return lines
