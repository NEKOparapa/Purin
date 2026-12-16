"""确定性显著性积分桶计分与防抖唤醒判定（不含不稳定启发式推断）。"""

from dataclasses import dataclass

from purin.events.core.activity import (
    AUDIO_RECORDING_STATE_KEY,
    CAMERA_SPAN_STATE_KEY,
    MOBILE_USAGE_STATE_KEY,
    ActivityItem,
)
from purin.events.core.desktop import WINDOW_SPAN_STATE_KEY
from purin.events.core.perception_rules import filter_perception

URGENT_AUDIO_POINTS = 100
AMBIENT_AUDIO_POINTS = 25
DEEP_ACTIVITY_POINTS = 5
ROUTINE_ACTIVITY_POINTS = 2
ROUTINE_BATCH_CAP = 25
BUCKET_THRESHOLD = 100
DEBOUNCE_SECONDS = 3.0
MIN_COOLDOWN_SECONDS = 60.0
DEEP_DWELL_SECONDS = 300.0


@dataclass(frozen=True, slots=True)
class SalienceDecision:
    ready: bool
    wait_seconds: float = 0.0


def _audio_points(item: ActivityItem) -> tuple[int, bool]:
    if isinstance(item.content, dict) and item.content.get("capture_mode") == "ambient":
        return AMBIENT_AUDIO_POINTS, False
    return URGENT_AUDIO_POINTS, True


def score_activity_item(item: ActivityItem) -> tuple[int, bool]:
    """对单条已投影感知活动做纯确定性计分，返回 (分数, 是否高优直达)。"""
    if item.event_type == AUDIO_RECORDING_STATE_KEY:
        transcript = item.content.get("transcript") if isinstance(item.content, dict) else None
        if isinstance(transcript, str) and transcript.strip():
            return _audio_points(item)
        return 0, False

    retained = filter_perception(item)
    if retained is None:
        return 0, False
    if item.event_type == "desktop.visual":
        return DEEP_ACTIVITY_POINTS, False

    if isinstance(retained.content, dict):
        state_key = retained.content.get("state_key")
        value = retained.content.get("value")
        if state_key == AUDIO_RECORDING_STATE_KEY:
            transcript = retained.content.get("transcript")
            if isinstance(transcript, str) and transcript.strip():
                return _audio_points(retained)
            return 0, False
        if state_key == WINDOW_SPAN_STATE_KEY and isinstance(value, dict):
            duration = value.get("duration_seconds")
            has_input = bool(value.get("input_segments"))
            if has_input or (
                isinstance(duration, int | float)
                and not isinstance(duration, bool)
                and duration >= DEEP_DWELL_SECONDS
            ):
                return DEEP_ACTIVITY_POINTS, False
            return ROUTINE_ACTIVITY_POINTS, False
        if state_key in (MOBILE_USAGE_STATE_KEY, CAMERA_SPAN_STATE_KEY) and isinstance(value, dict):
            seconds = value.get("seconds", value.get("duration_seconds"))
            if (
                isinstance(seconds, int | float)
                and not isinstance(seconds, bool)
                and seconds >= DEEP_DWELL_SECONDS
            ):
                return DEEP_ACTIVITY_POINTS, False
            return ROUTINE_ACTIVITY_POINTS, False

    return ROUTINE_ACTIVITY_POINTS, False


def evaluate_bucket(
    *,
    bucket_score: int,
    urgent_pending: bool,
    pending_since: float | None,
    last_run_at: float | None,
    now: float,
    threshold: int = BUCKET_THRESHOLD,
    debounce_seconds: float = DEBOUNCE_SECONDS,
    cooldown_seconds: float = MIN_COOLDOWN_SECONDS,
) -> SalienceDecision:
    """判定当前积分桶是否满足 3s 防抖及常规 60s 最小间隔，返回剩余等待秒数。"""
    if bucket_score < threshold:
        return SalienceDecision(ready=False, wait_seconds=0.0)
    wait = 0.0
    if pending_since is not None:
        elapsed = max(0.0, now - pending_since)
        if elapsed < debounce_seconds:
            wait = max(wait, debounce_seconds - elapsed)
    if not urgent_pending and last_run_at is not None:
        since_last = max(0.0, now - last_run_at)
        if since_last < cooldown_seconds:
            wait = max(wait, cooldown_seconds - since_last)
    return SalienceDecision(ready=wait <= 0.0, wait_seconds=wait)
