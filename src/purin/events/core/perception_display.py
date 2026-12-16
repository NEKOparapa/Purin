"""Compact, localized descriptions of the activities actually visible to perception."""

import re
from dataclasses import dataclass, replace
from datetime import datetime, tzinfo

from pydantic import JsonValue

from purin.events.core.activity import (
    CAMERA_SPAN_STATE_KEY,
    MOBILE_USAGE_STATE_KEY,
    ActivityItem,
    timeline_line,
    window_span_details,
)
from purin.events.core.desktop import (
    WINDOW_SPAN_STATE_KEY,
    VisitInput,
    VisitRow,
    device_label,
    observation_time,
    visit_observations,
)
from purin.events.core.perception_rules import filter_perception
from purin.events.core.presentation import origin_text, timestamp_text


@dataclass(frozen=True, slots=True)
class DisplayActivity:
    start: datetime
    end: datetime
    device_kind: str
    device_name: str
    body: str
    duration_seconds: int | None = None
    group_name: str | None = None
    plain_app: bool = False


def duration_text(seconds: int) -> str:
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return (
        (f"{hours}小时" if hours else "")
        + (f"{minutes}分" if minutes else "")
        + (f"{seconds}秒" if seconds or not (hours or minutes) else "")
    )


_PLATFORMS = {
    "windows": "电脑",
    "macos": "电脑",
    "linux": "电脑",
    "desktop": "电脑",
    "android": "手机",
    "ios": "手机",
    "mobile": "手机",
    "esp32": "ESP32",
    "maixcam": "MaixCAM",
}
_APPS = {
    "chrome": "Chrome",
    "chrome.exe": "Chrome",
    "google chrome": "Chrome",
    "chatgpt": "ChatGPT",
    "chatgpt.exe": "ChatGPT",
    "leagueclientux": "英雄联盟客户端",
    "leagueclientux.exe": "英雄联盟客户端",
}
_GAME_WINDOWS = {
    ("leagueclientux", "league of legends"): "英雄联盟客户端",
    ("league of legends", "league of legends (tm) client"): "英雄联盟游戏窗口",
}
_INITIAL = r"(?:[bpmfdtnlgkhjqxrzcsyw]|[zcs]h)"
_COMPOSITION = re.compile(rf"{_INITIAL}(?:['’]{_INITIAL}){{1,3}}")
# A conservative subset; omit common short English words and shell commands.
_SHORT_SYLLABLES = frozenset(
    "ba bo bu da di fu ga ge gu ji ju ka ke ku le li lu na ne ni nu "
    "pa po pu qi qu ru sa se si ta te tu wu xi xu yi yu za ze zi zu".split()
)


def _device_kind(platform: str, key: object, device_id: str) -> str:
    if kind := _PLATFORMS.get(platform.casefold()):
        return kind
    prefix = device_id.lower().partition("-")[0]
    if kind := _PLATFORMS.get(prefix):
        return kind
    if isinstance(key, str) and key.startswith("mobile."):
        return "手机"
    if key == WINDOW_SPAN_STATE_KEY:
        return "电脑"
    return "手机" if prefix == "phone" else "设备"


def _page_name(title: str) -> str:
    page = title.removesuffix(" · Purin").strip()
    return f"Purin「{page}」" if page and title.endswith(" · Purin") else title


def _compact_inputs(row: VisitRow, clock: str, zone: tzinfo, *, timed: bool) -> str:
    samples = row.inputs
    if not samples:
        return ""
    # Summarize a short editing sequence only when the last Latin snapshot contains
    # an apostrophe-separated composition and the next snapshot has a Chinese phrase.
    # Keep standalone commands and English words. Full observed samples stay in the
    # persisted projection, including the ones represented by the count here.
    summarized: set[int] = set()
    for i in range(1, len(samples)):
        previous, current = samples[i - 1], samples[i]
        if (
            not _COMPOSITION.fullmatch(previous.text)
            or not re.search(r"[\u3400-\u9fff]{4}", current.text)
            or not 0 <= (current.at - (previous.until or previous.at)).total_seconds() <= 15
            or (row.omitted_inputs and i == 1)
        ):
            continue
        summarized.add(i - 1)
        if i > 1 and not (row.omitted_inputs and i == 2):
            first = samples[i - 2]
            if (
                first.text in _SHORT_SYLLABLES
                and 0 <= (previous.at - (first.until or first.at)).total_seconds() <= 15
            ):
                summarized.add(i - 2)

    def label(segment: VisitInput) -> str:
        if not timed:
            return f"「{segment.text}」"
        when = segment.at.astimezone(zone).strftime(clock)
        if segment.until and segment.until >= segment.at:
            until = segment.until.astimezone(zone).strftime(clock)
            if until != when:
                when += "–" + until
        return f"{when}「{segment.text}」"

    labels = [label(s) for i, s in enumerate(samples) if i not in summarized]
    if row.omitted_inputs:
        labels.insert(1, f"中间略去 {row.omitted_inputs} 段输入")
    if summarized:
        labels.append(f"另有{len(summarized)}个短输入片段")
    return "输入" + "、".join(labels)


def _compact_visit(
    visit: dict[str, JsonValue],
    key: object,
    app: str,
    seconds: int,
    start: datetime,
    end: datetime,
    zone: tzinfo,
) -> tuple[str, str | None, bool]:
    desktop = key == WINDOW_SPAN_STATE_KEY
    label = _APPS.get(app.casefold(), app) if desktop else app
    rows = visit_observations(visit, start, end, app) if desktop else []
    titles = list(dict.fromkeys(row.title for row in rows))
    single = len(titles) <= 1 and not any(row.omitted_after for row in rows)
    main = label
    if single and titles:
        title = titles[0]
        game = _GAME_WINDOWS.get((app.casefold().removesuffix(".exe"), title.casefold()))
        if game:
            main = label = game
        elif title.casefold() not in (app.casefold(), label.casefold()):
            main += " · " + _page_name(title)
    parts = [f"{main} {duration_text(seconds)}"]
    clock = "%H:%M:%S" if start.date() == end.date() else "%m-%d %H:%M:%S"
    for row in rows:
        if not single:
            parts.append(f"{row.at.astimezone(zone).strftime(clock)} {_page_name(row.title)}")
        if row.inputs:
            parts.append(_compact_inputs(row, clock, zone, timed=not single))
        if row.omitted_after:
            parts.append(f"中间略去 {row.omitted_after} 次切换")
    _, visuals = window_span_details(visit, start, end, zone)
    if visuals and desktop:
        parts.append(visuals)
    group = main if single and not any(row.inputs for row in rows) and not visuals else None
    return "，".join(parts), group, group == label


def _projection_body(item: ActivityItem, projection: str, zone: tzinfo) -> tuple[str, list[str]]:
    """Unwrap our known timestamp/source envelope without parsing arbitrary observation text."""
    body = projection.strip()
    notes: list[str] = []
    stamp, separator, remainder = body.partition(" | ")
    if separator and stamp.startswith(timestamp_text(item.occurred_at)):
        source, separator, text = remainder.partition(" | ")
        base = origin_text("感知", item.device_id, "default")
        if separator and (source == base or source.startswith(base + " · ")):
            if source != base:
                notes.append(source.removeprefix(base + " · "))
            body = text.replace("\n    ", "\n")
    if item.valid_until is not None:
        notes.append("有效至 " + item.valid_until.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S"))
    if (item.ended_at or item.occurred_at) > item.known_at:
        notes.append("来源报告的时间晚于接收时间，待确认")
    return body, notes


def _location(body: str) -> str:
    lines = body.splitlines()
    if len(lines) < 3 or not lines[1].startswith("位置：") or not lines[2].startswith("定位误差："):
        return body
    address = lines[1].removeprefix("位置：").strip().replace(" · ", "·")
    accuracy = lines[2].removeprefix("定位误差：").strip().replace(" 米", "米")
    detail = [f"定位在{address}", f"误差 {accuracy}"]
    for line in lines[3:]:
        detail.append(
            line.replace("Wi-Fi：", "Wi-Fi 为 ", 1) if line.startswith("Wi-Fi：") else line
        )
    return "，".join(detail)


def _display_visit(
    item: ActivityItem,
    value: dict[str, JsonValue],
    entry: DisplayActivity,
    projection: str,
    zone: tzinfo,
    threshold: int,
    deduct_short: bool,
) -> DisplayActivity:
    start = observation_time(value.get("started_at"))
    end = observation_time(value.get("ended_at"))
    if start is None or end is None or end < start or not entry.body:
        return entry
    start, end = start.astimezone(zone), end.astimezone(zone)
    entry = replace(entry, start=start, end=end)

    # Remove a duplicated footer from an old visit only when the known header,
    # observation layout and device label all match.
    lines = entry.body.splitlines()
    if (
        len(lines) >= 3
        and lines[0].endswith("s）")
        and (lines[1].startswith(" - ") or " → " in lines[1])
        and lines[-1] == device_label(value, item.device_id)
    ):
        entry = replace(entry, body="\n".join(lines[:-1]))

    filtered = filter_perception(item, threshold=threshold, deduct_short=deduct_short)
    if filtered is None or not isinstance(filtered.content, dict):
        return entry
    content = filtered.content
    visit = content.get("value")
    if not isinstance(visit, dict) or content.get("subject") not in (
        None,
        f"device:{item.device_id}",
    ):
        return entry
    state_key = content.get("state_key")
    seconds = visit.get("duration_seconds")
    if not isinstance(seconds, int | float) or isinstance(seconds, bool) or seconds < 0:
        return entry
    if state_key == CAMERA_SPAN_STATE_KEY:
        if timeline_line(filtered, zone=zone) != projection:
            return entry
        duration = int(seconds)
        raw_scene = visit.get("scene")
        scene = (
            " ".join(raw_scene.split())
            if isinstance(raw_scene, str) and raw_scene.strip()
            else "房间"
        )
        parts = [f"空间驻留 · {scene} {duration_text(duration)}"]
        motion = visit.get("motion_events")
        if type(motion) is int and motion > 0:
            parts.append(f"动作变化 {motion} 次")
        ambient = visit.get("ambient_audio")
        if ambient == "music":
            parts.append("环境音为外放音乐/媒体")
        elif ambient == "speech":
            parts.append("环境音为有人声")
        _, visuals = window_span_details(visit, start, end, zone)
        if visuals:
            parts.append(visuals)
        return replace(entry, body="，".join(parts), duration_seconds=duration)
    app = visit.get("foreground_app")
    if not isinstance(app, str) or not app.strip():
        return entry
    # Older persisted projections can use different rules. If reconstruction does
    # not match, the old text is authoritative, including any suppressed inputs.
    if timeline_line(filtered, zone=zone) != projection:
        return entry
    duration = int(seconds)
    body, group, plain = _compact_visit(
        visit,
        state_key,
        " ".join(app.split()),
        duration,
        start,
        end,
        zone,
    )
    return replace(entry, body=body, duration_seconds=duration, group_name=group, plain_app=plain)


def display_activity(
    item: ActivityItem, projection: str, zone: tzinfo, *, threshold: int, deduct_short: bool
) -> DisplayActivity:
    content = item.content if isinstance(item.content, dict) else {}
    key = content.get("state_key", item.event_type)
    value = content.get("value")
    value = value if isinstance(value, dict) else {}
    platform, name = value.get("device_platform"), value.get("device_name")
    kind = _device_kind(platform if isinstance(platform, str) else "", key, item.device_id)
    name = name.strip() if isinstance(name, str) and name != item.device_id else ""
    body, notes = _projection_body(item, projection, zone)

    if item.event_type == "desktop.visual":
        # Captions can be filtered after the visual activity is created. Read its
        # persisted projection and only remove a positively identified footer.
        lines = body.splitlines()
        if (
            len(lines) >= 3
            and lines[0].startswith(("应用「", "场景「"))
            and lines[1].startswith("画面记录：")
        ):
            platform, _, tail = lines[-1].partition(" ")
            original = item.content if isinstance(item.content, str) else ""
            if platform.casefold() in _PLATFORMS and tail and original.endswith("\n" + lines[-1]):
                kind = _PLATFORMS[platform.casefold()]
                name = "" if tail == item.device_id else tail
                body = "，".join(lines[:-1])
            elif lines[-1] == item.device_id:
                body = "，".join(lines[:-1])
    elif key == "mobile.location":
        body = _location(body)
    entry = DisplayActivity(
        item.occurred_at.astimezone(zone),
        (item.ended_at or item.occurred_at).astimezone(zone),
        kind,
        name,
        body,
    )
    if key in (WINDOW_SPAN_STATE_KEY, MOBILE_USAGE_STATE_KEY, CAMERA_SPAN_STATE_KEY):
        entry = _display_visit(item, value, entry, projection, zone, threshold, deduct_short)
    if notes and entry.body:
        entry = replace(
            entry,
            body=entry.body + "（" + "；".join(notes) + "）",
            group_name=None,
            plain_app=False,
        )
    return entry
