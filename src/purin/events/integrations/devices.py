"""Track the presence and capabilities advertised by authenticated devices."""

from collections.abc import Iterable, Sequence
from time import monotonic
from typing import Annotated, Literal

from pydantic import Field

from purin.config.models import HTTPDeviceBinding

type ToolName = Annotated[str, Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$")]
DEVICE_FRESH_SECONDS = 15
type SensingState = Literal["active", "paused", "vision_error", "audio_error"]
NOTIFICATION_DEVICE_TYPES = frozenset({"desktop", "mobile"})
MAIXCAM_TOOLS = ("maixcam_snapshot", "maixcam_listen")


def bound_device_names(
    bindings: Iterable[HTTPDeviceBinding], user_id: str, conversation_id: str | None = None
) -> dict[str, str]:
    """Select an account's device bindings, optionally limited to one conversation."""
    return {
        binding.device_id: binding.display_name or binding.device_id
        for binding in bindings
        if binding.user_id == user_id
        and (conversation_id is None or binding.conversation_id == conversation_id)
    }


def notification_devices(
    bindings: Iterable[HTTPDeviceBinding], user_id: str, conversation_id: str
) -> frozenset[str]:
    """Only clients with chat cards and system notifications receive reminders."""
    return frozenset(
        b.device_id
        for b in bindings
        if b.user_id == user_id
        and b.conversation_id == conversation_id
        and b.device_type in NOTIFICATION_DEVICE_TYPES
    )


class DeviceCapabilities:
    """Authenticated traffic indicates presence; only claims renew advertised tools."""

    def __init__(self) -> None:
        self._last_seen: dict[str, float] = {}
        self._sensing: dict[str, tuple[float, SensingState]] = {}
        self._advertised: dict[str, tuple[float, tuple[str, ...]]] = {}

    def observe(self, device_id: str) -> None:
        self._last_seen[device_id] = monotonic()

    def forget(self, device_id: str) -> None:
        self._last_seen.pop(device_id, None)
        self._sensing.pop(device_id, None)
        self._advertised.pop(device_id, None)

    def sensing(self, device_id: str) -> SensingState | None:
        state = self._sensing.get(device_id)
        if state and monotonic() - state[0] <= DEVICE_FRESH_SECONDS:
            return state[1]
        return None

    def update(
        self, device_id: str, tools: Sequence[str], *, sensing: SensingState | None = None
    ) -> None:
        now = monotonic()
        if sensing:
            self._sensing[device_id] = (now, sensing)
        else:
            self._sensing.pop(device_id, None)
        self._last_seen[device_id] = now
        if tools:
            self._advertised[device_id] = (now, tuple(tools))
        else:
            self._advertised.pop(device_id, None)

    def tools(self, device_id: str) -> tuple[str, ...]:
        advertised = self._advertised.get(device_id)
        if advertised and monotonic() - advertised[0] <= DEVICE_FRESH_SECONDS:
            return advertised[1]
        return ()

    def presence(self, device_id: str) -> tuple[str, int | None]:
        seen = self._last_seen.get(device_id)
        if seen is None:
            return "unknown", None
        age = monotonic() - seen
        return ("online" if age <= DEVICE_FRESH_SECONDS else "offline"), int(age)
