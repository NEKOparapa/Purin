"""Check one-off, daily and weekly support timers using a fixed local clock."""

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from pydantic import TypeAdapter

from purin.events.core.support import Rule, evaluate, next_due

ZONE = ZoneInfo("Asia/Shanghai")


def main() -> None:
    rules = TypeAdapter(dict[str, Rule]).validate_json(
        Path(__file__).with_name("rules.json").read_bytes()
    )
    now = datetime(2026, 12, 16, 20, tzinfo=ZONE)
    for name, day, hour, minute, repeat_days in (
        ("once", 17, 9, 0, None),
        ("daily", 17, 19, 30, 1),
        ("weekly", 19, 10, 0, 7),
    ):
        timer = rules[name]
        slot = datetime(2026, 12, day, hour, minute, tzinfo=ZONE)
        assert next_due(timer, now, ZONE) == slot.timestamp()
        assert evaluate(timer, now, slot=slot, zone=ZONE) == "future"
        assert evaluate(timer, slot, slot=slot, zone=ZONE) == "candidate"
        late = slot + timedelta(seconds=timer.grace_s)
        assert evaluate(timer, late, slot=slot, zone=ZONE) == "stale"
        following = (slot + timedelta(days=repeat_days)).timestamp() if repeat_days else None
        assert next_due(timer, slot, ZONE) == following
        print(f"OK  {name:8} {slot.isoformat()}")


if __name__ == "__main__":
    main()
