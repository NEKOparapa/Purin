"""Offline exercise of the production rule matcher with synthetic events."""

import json
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from zoneinfo import ZoneInfo

from pydantic import TypeAdapter, ValidationError

from purin.events.core.support import Rule, Signal
from purin.events.core.support import evaluate as match_rule

ZONE = ZoneInfo("Asia/Shanghai")
evaluate = partial(match_rule, zone=ZONE)


def instant(day: int, hh: int, mm: int = 0) -> datetime:
    return datetime(2026, 12, day, hh, mm, tzinfo=ZONE).astimezone(UTC)


def check(label: str, actual: str, expected: str) -> None:
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected}, got {actual}")
    print(f"OK  {label:28} {actual}")


def main() -> None:
    path = Path(__file__).with_name("rules.json")
    rules = TypeAdapter(dict[str, Rule]).validate_json(path.read_bytes())
    book, gap = rules["book_end"], rules["reading_gap"]
    meeting, schedule = rules["prepare_meeting"], rules["after_schedule"]
    t = instant(16, 19, 30)
    book_fields: dict[str, str | int | bool] = {
        "book_id": "db-01",
        "format": "agent",
        "at_end": True,
    }
    read = Signal(signal="reader.progress", fields=book_fields, occurred_at=t, known_at=t)
    check("book_end", evaluate(book, t, event=read), "candidate")
    other = read.model_copy(update={"fields": {**book_fields, "book_id": "other"}})
    check("wrong_book", evaluate(book, t, event=other), "different_event")
    missing = read.model_copy(update={"fields": {"book_id": "db-01"}})
    check("missing_fields", evaluate(book, t, event=missing), "unknown")
    late = read.model_copy(update={"occurred_at": instant(16, 19)})
    check("exact_grace_boundary", evaluate(book, t, event=late), "stale")
    check("recent_hit", evaluate(book, t, event=read, last_hit=instant(16, 15)), "cooldown")
    check(
        "cooldown_over", evaluate(book, t, event=read, last_hit=t - timedelta(days=1)), "candidate"
    )
    check("expired", evaluate(book, book.expires_at, event=read), "expired")
    check("new_install", evaluate(gap, t, slot=t), "unknown")
    start = instant(14, 19, 30)

    def reading_gap(*prior: Signal) -> str:
        return evaluate(gap, t, slot=t, history=prior, coverage_from=start)

    check("no_progress_received", reading_gap(), "candidate")
    check("progress_at_slot", reading_gap(read), "count_mismatch")
    check("incomplete_progress", reading_gap(missing), "unknown")
    edge = read.model_copy(update={"occurred_at": start, "known_at": start})
    check("open_left_boundary", reading_gap(edge), "candidate")
    delayed = read.model_copy(update={"known_at": t + timedelta(minutes=10)})
    check("replay_no_lookahead", reading_gap(delayed), "candidate")
    weekend = instant(19, 19, 30)
    check("weekend", evaluate(gap, weekend, slot=weekend, coverage_from=start), "wrong_slot")
    due = instant(17, 18)
    check("once_after_restart", evaluate(meeting, instant(17, 19), slot=due), "candidate")
    check("once_before_due", evaluate(meeting, t, slot=due), "future")
    for hour, expected in [(9, "candidate"), (18, "outside_window")]:
        slot = instant(18, hour)
        notice = Signal(
            signal="schedule.due",
            fields={"schedule_id": "sch_demo"},
            occurred_at=slot,
            known_at=slot,
        )
        check(f"schedule_at_{hour}", evaluate(schedule, slot, event=notice), expected)

    invalid: list[tuple[str, dict[str, object]]] = [
        ("action_in_rule", {"action": "notify"}),
        ("unknown_signal", {"on": {"kind": "event", "signal": "user.available", "where": {}}}),
        (
            "wrong_type",
            {"on": {"kind": "event", "signal": "reader.progress", "where": {"at_end": 1}}},
        ),
        ("no_timezone", {"expires_at": "2027-01-10T10:00:00"}),
        ("fast_loop", {"cooldown_s": 0}),
    ]
    for label, bad in invalid:
        try:
            Rule.model_validate_json(json.dumps({**book.model_dump(mode="json"), **bad}))
        except ValidationError:
            print(f"OK  {label:28} rejected")
        else:
            raise AssertionError(f"{label}: invalid rule was accepted")


if __name__ == "__main__":
    main()
