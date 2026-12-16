"""将设备观测与已完成转写/识别的媒体感知投影成可比较、有来源的活动条目。"""

import json
from datetime import datetime, timedelta, tzinfo

from pydantic import AwareDatetime, JsonValue

from purin.agent import UserMessage
from purin.events.core.desktop import (
    WINDOW_SPAN_STATE_KEY,
    compact_window_title,
    device_label,
    visit_rows,
)
from purin.events.core.presentation import body_text, origin_text, timestamp_text
from purin.events.core.types import AudioSegmentData, EventRecord, Identifier, _Record

MOBILE_USAGE_STATE_KEY = "mobile.app_usage"
CAMERA_SPAN_STATE_KEY = "camera.presence_span"
AUDIO_RECORDING_STATE_KEY = "audio.recording"
READER_PROGRESS_STATE_KEY = "reader.progress"

_AMBIENT_AUDIO_LABELS: dict[str, str] = {
    "music": "外放音乐/媒体",
    "speech": "有人声",
}


class ActivityItem(_Record):
    """activity_key 标识比较对象，content 是该对象此次报告的内容。"""

    activity_id: Identifier
    user_id: Identifier
    conversation_id: Identifier | None
    device_id: Identifier
    source_id: Identifier
    activity_key: str
    content: JsonValue
    event_type: str
    occurred_at: AwareDatetime
    known_at: AwareDatetime
    ended_at: AwareDatetime | None = None
    valid_until: AwareDatetime | None = None
    source_event_ids: tuple[Identifier, ...]


def _key(*parts: object) -> str:
    # 分隔符或 Unicode 出现在设备 ID、状态键、文件名中也不会混淆身份。
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def perception_subject(event: EventRecord) -> str | None:
    subject = event.payload.get("subject")
    if not isinstance(subject, str):
        return None
    if event.payload.get("state_key") == READER_PROGRESS_STATE_KEY:
        # The reader queues each book independently and can upload them out of time order.
        value = event.payload.get("value")
        if isinstance(value, dict):
            return _key(subject, value.get("format"), value.get("book_id"))
    return subject


def perception_activity(event: EventRecord) -> ActivityItem:
    payload = event.payload
    if event.type == "state.observed":
        content = {key: payload[key] for key in ("subject", "state_key", "value")}
        if payload.get("state_key") == "mobile.location" and "map_location" in payload:
            content["map_location"] = payload["map_location"]
        if payload.get("capture_mode") == "ambient":
            content["capture_mode"] = "ambient"
        if payload.get("state_key") == AUDIO_RECORDING_STATE_KEY and "transcript" in payload:
            content["transcript"] = payload["transcript"]
    else:
        content = {key: value for key, value in payload.items() if key != "valid_until"}
    expiry = payload.get("valid_until")
    return ActivityItem(
        activity_id=event.event_id,
        user_id=event.user_id,
        conversation_id=event.conversation_id,
        device_id=event.device_id,
        source_id=event.source_id,
        activity_key=_key(
            "perception",
            event.conversation_id,
            event.device_id,
            event.source_id,
            event.type,
            perception_subject(event),
            payload.get("state_key"),
        ),
        content=content,
        event_type=event.type,
        occurred_at=event.occurred_at,
        known_at=event.received_at,
        valid_until=datetime.fromisoformat(expiry) if isinstance(expiry, str) else None,
        source_event_ids=(event.event_id,),
    )


def audio_recording_activity(
    event: EventRecord, transcript: str, *, known_at: datetime
) -> ActivityItem:
    audio = AudioSegmentData.model_validate(event.payload["value"])
    ended_at = event.occurred_at + timedelta(seconds=audio.samples / audio.sample_rate)
    return ActivityItem(
        activity_id=event.event_id,
        user_id=event.user_id,
        conversation_id=event.conversation_id,
        device_id=event.device_id,
        source_id=event.source_id,
        activity_key=_key(
            "perception",
            event.conversation_id,
            event.device_id,
            event.source_id,
            AUDIO_RECORDING_STATE_KEY,
            audio.recording_id,
            audio.sequence,
        ),
        content={
            "state_key": AUDIO_RECORDING_STATE_KEY,
            "transcript": transcript,
            "capture_mode": event.payload.get("capture_mode", "manual"),
            "recording_id": audio.recording_id,
            "sequence": audio.sequence,
        },
        event_type=AUDIO_RECORDING_STATE_KEY,
        occurred_at=event.occurred_at,
        ended_at=ended_at,
        known_at=known_at,
        source_event_ids=(event.event_id,),
    )


def window_span_details(
    value: dict[str, JsonValue], start: datetime, end: datetime, zone: tzinfo
) -> tuple[str, str]:
    """Render only timestamped observations belonging to this visit."""
    time_format = "%H:%M:%S"
    if start.astimezone(zone).date() != end.astimezone(zone).date():
        time_format = "%m-%d %H:%M:%S"

    def entries(key: str, field: str) -> list[str]:
        rows = value.get(key)
        results: list[str] = []
        if not isinstance(rows, list):
            return results
        for row in rows:
            if not isinstance(row, dict) or not isinstance(stamp := row.get("occurred_at"), str):
                continue
            description = row.get(field)
            if not isinstance(description, str) or not description.strip():
                continue
            if field == "window_title":
                description = compact_window_title(description, value.get("foreground_app"))
            try:
                when = datetime.fromisoformat(stamp)
            except ValueError:
                continue
            if when.tzinfo is not None and start <= when <= end:
                label = when.astimezone(zone).strftime(time_format)
                title = row.get("window_title")
                if key == "visual_observations" and isinstance(title, str) and title:
                    title = compact_window_title(title, value.get("foreground_app"))
                    label += f"「{title}」"
                results.append(f"{label} {description.strip()}")
        return results

    objects = entries("work_objects", "window_title")
    omitted = value.get("work_objects_omitted")
    if len(objects) > 1 and type(omitted) is int and omitted > 0:
        objects.insert(1, f"中间略去 {omitted} 次切换")
    visuals = entries("visual_observations", "text")
    return (
        "工作对象：" + " → ".join(objects) if objects else "",
        "画面记录：" + "；".join(visuals) if visuals else "",
    )


def window_span_inputs(
    value: dict[str, JsonValue], start: datetime, end: datetime, zone: tzinfo
) -> str:
    """Render only timestamped text input segments belonging to this visit."""
    rows = value.get("input_segments")
    if not isinstance(rows, list) or not rows:
        return ""
    time_format = "%H:%M:%S"
    if start.astimezone(zone).date() != end.astimezone(zone).date():
        time_format = "%m-%d %H:%M:%S"
    results: list[str] = []
    for row in rows:
        if not isinstance(row, dict) or not isinstance(stamp := row.get("occurred_at"), str):
            continue
        text = row.get("text")
        if not isinstance(text, str) or not text.strip():
            continue
        try:
            when = datetime.fromisoformat(stamp)
        except ValueError:
            continue
        if when.tzinfo is None or not start <= when <= end:
            continue
        label = when.astimezone(zone).strftime(time_format)
        if isinstance(finish := row.get("ended_at"), str):
            try:
                until = datetime.fromisoformat(finish)
            except ValueError:
                until = None
            if until is not None and until.tzinfo is not None and when <= until <= end:
                until_label = until.astimezone(zone).strftime(time_format)
                if until_label != label:
                    label = f"{label}–{until_label}"
        title = row.get("window_title")
        if isinstance(title, str) and title:
            title = compact_window_title(title, value.get("foreground_app"))
            label += f"「{title}」"
        results.append(f"{label} {text.strip()}")
    if not results:
        return ""
    omitted = value.get("input_segments_omitted")
    if len(results) > 1 and type(omitted) is int and omitted > 0:
        results.insert(1, f"中间略去 {omitted} 段输入")
    return "输入记录：" + "；".join(results)


def desktop_visual_activity(
    event: EventRecord, known_at: datetime, *, zone: tzinfo | None = None
) -> ActivityItem:
    """New text from an existing visit, dated by the screenshots rather than the model call."""
    value, frames = event.payload["value"], event.payload["frames"]
    assert isinstance(value, dict) and isinstance(frames, list)
    first, last = frames[0], frames[-1]
    assert isinstance(first, dict) and isinstance(last, dict)
    start = datetime.fromisoformat(str(first["occurred_at"]))
    end = datetime.fromisoformat(str(last["occurred_at"]))
    assert start.tzinfo is not None
    _, visuals = window_span_details(value, start, end, zone or start.tzinfo)
    if event.payload.get("state_key") == CAMERA_SPAN_STATE_KEY:
        scene = value.get("scene")
        heading = f"场景「{scene.strip() if isinstance(scene, str) and scene.strip() else '房间'}」"
    else:
        heading = f"应用「{value['foreground_app']}」"
    return perception_activity(event).model_copy(
        update={
            "activity_id": event.event_id + ":visual",
            "activity_key": _key("desktop.visual", event.event_id),
            "event_type": "desktop.visual",
            "occurred_at": start,
            "ended_at": end,
            "known_at": known_at,
            "content": "\n".join(
                [
                    heading,
                    visuals,
                    device_label(value, event.device_id),
                ]
            ),
        }
    )


def _camera_span_lines(
    value: dict[str, JsonValue],
    device_id: str,
    started: datetime,
    ended: datetime,
    seconds: int | float,
    zone: tzinfo,
) -> list[str]:
    raw_scene = value.get("scene")
    scene = (
        " ".join(raw_scene.split()) if isinstance(raw_scene, str) and raw_scene.strip() else "房间"
    )
    local_start, local_end = started.astimezone(zone), ended.astimezone(zone)
    clock = "%H:%M:%S" if local_start.date() == local_end.date() else "%m-%d %H:%M:%S"
    lines = [
        f"空间驻留 · {scene}（{int(seconds)}s）",
        f"{local_start.strftime(clock)} → {local_end.strftime(clock)}",
    ]
    motion = value.get("motion_events")
    if type(motion) is int and motion > 0:
        lines.append(f"动作变化：{motion} 次")
    ambient = value.get("ambient_audio")
    if isinstance(ambient, str) and ambient in _AMBIENT_AUDIO_LABELS:
        lines.append(f"环境音：{_AMBIENT_AUDIO_LABELS[ambient]}")
    if value.get("visual_observations"):
        _, visuals = window_span_details(value, started, ended, zone)
        if visuals:
            lines.append(visuals)
    lines.append(device_label(value, device_id))
    return lines


def _app_span(
    content: dict[str, JsonValue], device_id: str, zone: tzinfo | None = None
) -> tuple[str, datetime] | None:
    value = content.get("value")
    key = content.get("state_key")
    if (
        key not in (WINDOW_SPAN_STATE_KEY, MOBILE_USAGE_STATE_KEY, CAMERA_SPAN_STATE_KEY)
        or not isinstance(value, dict)
    ):
        return None
    start, end = value.get("started_at"), value.get("ended_at")
    seconds = value.get("duration_seconds")
    if not (
        isinstance(start, str)
        and isinstance(end, str)
        and isinstance(seconds, (float, int))
        and not isinstance(seconds, bool)
        and seconds >= 0
    ):
        return None
    try:
        started, ended = datetime.fromisoformat(start), datetime.fromisoformat(end)
    except ValueError:
        return None
    if started.tzinfo is None or ended.tzinfo is None or started > ended:
        return None
    zone = zone or started.tzinfo
    if key == CAMERA_SPAN_STATE_KEY:
        return (
            "\n".join(_camera_span_lines(value, device_id, started, ended, seconds, zone)),
            ended,
        )
    app = value.get("foreground_app")
    if not (isinstance(app, str) and app):
        return None
    if key == MOBILE_USAGE_STATE_KEY:
        local_start, local_end = started.astimezone(zone), ended.astimezone(zone)
        clock = "%H:%M:%S" if local_start.date() == local_end.date() else "%m-%d %H:%M:%S"
        return (
            f"{' '.join(app.split())}（{int(seconds)}s）\n"
            f"{local_start.strftime(clock)} → {local_end.strftime(clock)}\n"
            f"{device_label(value, device_id)}",
            ended,
        )
    lines = [f"{app}（{int(seconds)}s）", *visit_rows(value, started, ended, app, zone)]
    if value.get("visual_observations"):
        _, visuals = window_span_details(value, started, ended, zone)
        if visuals:
            lines.append(visuals)
    lines.append(device_label(value, device_id))
    return "\n".join(lines), ended


def activity_message(item: ActivityItem) -> UserMessage:
    timestamp = timestamp_text(item.occurred_at)
    if item.ended_at and item.ended_at != item.occurred_at:
        timestamp += " 至 " + timestamp_text(item.ended_at)
    if item.valid_until is not None:
        timestamp += "（有效至 " + timestamp_text(item.valid_until) + "）"
    if (item.ended_at or item.occurred_at) > item.known_at:
        timestamp += "（来源报告的时间晚于接收时间，待确认）"
    content = item.content
    source = "录音" if item.source_id.startswith("recording:") else item.source_id
    origin = origin_text("活动更新 · 感知", item.device_id, source)
    if item.event_type == AUDIO_RECORDING_STATE_KEY and isinstance(content, dict):
        prefix = (
            "环境语音（说话者未确认）："
            if content.get("capture_mode") == "ambient"
            else "录音转写："
        )
        text = prefix + body_text(content.get("transcript", ""))
    elif item.event_type == "state.observed" and isinstance(content, dict):
        subject = content.get("subject")
        state_key = content.get("state_key")
        value = content.get("value")
        span = _app_span(content, item.device_id)
        if span:
            text = span[0]
        elif state_key == AUDIO_RECORDING_STATE_KEY:
            transcript = content.get("transcript")
            if isinstance(transcript, str):
                text = f"录音转写：{transcript}" if transcript.strip() else "录音片段未识别到语音"
            else:
                text = "录音片段等待转写"
        elif (
            state_key == READER_PROGRESS_STATE_KEY
            and isinstance(value, dict)
            and isinstance(summary := value.get("text"), str)
            and summary.strip()
        ):
            text = summary.strip()
        else:
            text = f"{state_key}：{body_text(value)}"
        if state_key == "mobile.location" and isinstance(fix := value, dict):
            place = content.get("map_location")
            address = (
                (place.get("address") or "未找到地图地址")
                if isinstance(place, dict)
                else "等待地点解析"
            )
            verb = {"arrival": "到达", "departure": "离开"}.get(str(fix.get("kind")), "位置")
            accuracy = fix.get("accuracy_m")
            text = f"{verb}：{address}"
            if isinstance(accuracy, (int, float)):
                text += f"（定位误差约 {accuracy:.0f} 米）"
        if subject and subject != f"device:{item.device_id}":
            text = f"{subject} · {text}"
    elif item.event_type == "desktop.visual" and isinstance(content, str):
        text = content
    else:
        text = f"{item.event_type}：{body_text(content)}"
    return UserMessage(text, "timeline", timestamp, origin)


def timeline_line(item: ActivityItem, *, zone: tzinfo | None = None) -> str:
    content = item.content
    if (
        item.event_type == "state.observed"
        and isinstance(content, dict)
        and content.get("subject") in (None, f"device:{item.device_id}")
        and item.source_id == "default"
        and item.valid_until is None
    ):
        if (
            content.get("state_key") == "mobile.location"
            and isinstance(place := content.get("map_location"), dict)
            and place.get("provider") == "photon"
            and isinstance(fix := content.get("value"), dict)
        ):
            accuracy = fix["accuracy_m"]
            assert isinstance(accuracy, (int, float))
            at = item.occurred_at.astimezone(zone) if zone else item.occurred_at
            lines = [
                at.strftime("%Y-%m-%d %H:%M:%S"),
                f"位置：{place['address']}",
                f"定位误差：{accuracy:.0f} 米",
            ]
            if isinstance(wifi := fix.get("wifi"), dict):
                state = wifi.get("state")
                ssid = wifi.get("ssid")
                network = (
                    "已连接（名称不可用）"
                    if state == "connected"
                    else "未连接"
                    if state == "disconnected"
                    else "状态未知"
                )
                if state == "connected" and isinstance(ssid, str) and ssid.strip():
                    network = " ".join(ssid.split())
                lines.append("Wi-Fi：" + network)
            return "\n".join(lines)
        span = _app_span(content, item.device_id, zone)
        # Clock skew is reported in activity_message's timestamp, not the visit's text layout.
        if span is not None and span[1] == item.occurred_at:
            return span[0]
    entry = activity_message(item)
    source = str(entry.origin).removeprefix("活动更新 · ")
    body = entry.text.replace("\n", "\n    ")
    return f"{entry.timestamp} | {source} | {body}"
