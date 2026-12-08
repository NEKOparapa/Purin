"""Render a local-time activity batch and retain its per-input audit lines."""

from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from purin.events.core.activity import ActivityItem
from purin.events.core.perception_display import DisplayActivity, duration_text

_SHORT_VISIT = timedelta(seconds=60)
_MAX_GAP = timedelta(seconds=30)
_MAX_GROUP = timedelta(minutes=2)


@dataclass(frozen=True, slots=True)
class PerceptionBatch:
    text: str
    lines: tuple[str, ...]
    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class _Row:
    index: int
    item: ActivityItem
    view: DisplayActivity
    start: datetime
    end: datetime

    def short_visit(self, zone: ZoneInfo) -> bool:
        seconds = self.view.duration_seconds
        return (
            self.view.group_name is not None
            and seconds is not None
            and 0 < seconds <= _SHORT_VISIT.total_seconds()
            and timedelta(0) <= self.end - self.start <= _SHORT_VISIT
            and self.start.astimezone(zone).date() == self.end.astimezone(zone).date()
        )


def _group_end(rows: list[_Row], start: int, zone: ZoneInfo) -> int:
    """Take a run of identical labels or a brief back-and-forth between two plain apps."""
    first = rows[start]
    if not first.short_visit(zone):
        return start + 1
    names = Counter([first.view.group_name])
    all_plain = first.view.plain_app
    changes = 0
    best = start + 1
    for i in range(start + 1, len(rows)):
        row, previous = rows[i], rows[i - 1]
        if (
            not row.short_visit(zone)
            or row.item.conversation_id != first.item.conversation_id
            or row.view.device_kind != first.view.device_kind
            or row.start.astimezone(zone).date() != first.start.astimezone(zone).date()
            or not timedelta(0) <= row.start - previous.end <= _MAX_GAP
            or row.end - first.start > _MAX_GROUP
        ):
            break
        name = row.view.group_name
        all_plain = all_plain and row.view.plain_app
        names[name] += 1
        if len(names) > 2 or (len(names) > 1 and not all_plain):
            break
        changes += int(name != previous.view.group_name)
        if len(names) == 1 or (changes >= 2 and min(names.values()) >= 2):
            best = i + 1
    return best


def _group_body(rows: list[_Row]) -> str:
    if len(rows) == 1:
        return rows[0].view.body
    counts: Counter[str] = Counter()
    seconds: Counter[str] = Counter()
    for row in rows:
        name, duration = row.view.group_name, row.view.duration_seconds
        assert name is not None and duration is not None
        counts[name] += 1
        seconds[name] += duration
    if len(counts) == 1:
        name = next(iter(counts))
        return f"{name} {len(rows)} 次，共 {duration_text(seconds[name])}"
    switches = "、".join(
        f"{name} {count} 次共 {duration_text(seconds[name])}" for name, count in counts.items()
    )
    return f"往返切换 {switches}"


def _device_labels(rows: list[_Row]) -> dict[tuple[str, str], str]:
    devices: dict[str, dict[str, str]] = defaultdict(dict)
    for row in rows:
        peers = devices[row.view.device_kind]
        device = row.item.device_id
        if not peers.get(device):
            name = row.view.device_name.strip()
            peers[device] = name if name != device else ""
    labels = {}
    for kind, peers in devices.items():
        names = Counter(name.casefold() for name in peers.values())
        for index, (device, name) in enumerate(peers.items(), 1):
            label = kind
            if len(peers) > 1:
                if not name or names[name.casefold()] > 1:
                    label += f" {index}"
                if name:
                    label += f"（{name}）"
            labels[kind, device] = label
    return labels


def format_perception_batch(
    entries: Sequence[tuple[ActivityItem, DisplayActivity]], zone: ZoneInfo
) -> PerceptionBatch:
    if not entries:
        raise ValueError("A perception batch requires at least one activity")
    rows = sorted(
        (
            _Row(i, item, view, view.start.astimezone(UTC), view.end.astimezone(UTC))
            for i, (item, view) in enumerate(entries)
        ),
        key=lambda row: row.start,
    )
    start = rows[0].start
    end = max(row.end for row in rows)
    local_start, local_end = start.astimezone(zone), end.astimezone(zone)
    same_day = local_start.date() == local_end.date()
    cross_year = local_start.year != local_end.year
    zone_name = "北京时间" if zone.key in {"Asia/Shanghai", "PRC"} else zone.key
    offsets = {at.astimezone(zone).utcoffset() for row in rows for at in (row.start, row.end)}

    def stamp(at: datetime, *, date: bool, minutes: bool) -> str:
        local = at.astimezone(zone)
        label = local.strftime("%H:%M" if minutes else "%H:%M:%S")
        if len(offsets) > 1:
            label += local.strftime(" %z")
        if date:
            year = f"{local.year}年" if cross_year else ""
            label = f"{year}{local.month}月{local.day}日 {label}"
        return label

    span = stamp(start, date=True, minutes=True)
    if span != stamp(end, date=True, minutes=True):
        span += "–" + stamp(end, date=not same_day, minutes=True)
    header = f"{span}（{zone_name}）｜{len(rows)} 条活动"

    streams: dict[tuple[str, str], list[_Row]] = defaultdict(list)
    for row in rows:
        streams[row.item.user_id, row.item.device_id].append(row)
    groups = []
    for stream in streams.values():
        i = 0
        while i < len(stream):
            stop = _group_end(stream, i, zone)
            groups.append(stream[i:stop])
            i = stop

    mixed_rooms = len({row.item.conversation_id for row in rows}) > 1
    labels = _device_labels(rows)
    rendered = [header, ""]
    lines = [""] * len(rows)
    for group in sorted(groups, key=lambda g: (g[0].start, g[0].index)):
        first, last = group[0], group[-1]
        merged = len(group) > 1
        minutes = merged and stamp(first.start, date=False, minutes=True) != stamp(
            last.end, date=False, minutes=True
        )
        when = stamp(first.start, date=not same_day, minutes=minutes)
        short_desktop = (
            not merged
            and first.view.device_kind == "电脑"
            and first.view.duration_seconds is not None
            and first.end - first.start <= _SHORT_VISIT
            and first.start.astimezone(zone).date() == first.end.astimezone(zone).date()
        )
        if last.end != first.start and not short_desktop:
            date_on_end = last.end.astimezone(zone).date() != first.start.astimezone(zone).date()
            when += "–" + stamp(last.end, date=date_on_end, minutes=minutes)
        source = labels[first.view.device_kind, first.item.device_id]
        if mixed_rooms:
            room = first.item.conversation_id
            source += f" · 会话 {room}" if room is not None else " · 无会话"
        line = f"{when}  {source}  {_group_body(group)}"
        rendered.append(line)
        for row in group:
            lines[row.index] = line
    return PerceptionBatch("\n".join(rendered), tuple(lines), start, end)
