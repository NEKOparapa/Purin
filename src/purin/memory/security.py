"""Memory permissions and credential guards, independent of model instructions."""

import re
from typing import Literal

type MemoryActor = Literal[
    "main_agent", "memory_agent", "perception_agent", "human_api", "support_agent"
]
AREAS = ("agent-character", "about-user", "blackboard", "support", "note", "log")
SNAPSHOT_AREAS = ("agent-character", "about-user", "note", "log")
SHARED_BLACKBOARD_PATH = "blackboard/shared.md"
SUPPORT_PLAN_PATH = "support/plan.md"
MAX_FILE_BYTES = 128 * 1024
MAX_BLACKBOARD_BYTES = 8 * 1024

_SECRET = re.compile(
    r"(?:sk-[\w-]{8,}|gh[pousr]_[\w]{10,}|github_pat_[\w]{10,}|AKIA[0-9A-Z]{16}|"
    r"Bearer\s+[a-z0-9._+/=-]{6,}|eyJ[\w-]+\.eyJ[\w-]+\.[\w-]+)|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----|"
    r"(?:密码|密钥|口令|令牌|password|passwd|secret|token|api[ _-]?key)"
    r"\s*(?:[:：=]|为|是|\bis\b)|"
    r"(?:验证码|校验码|动态码|verification\s*code|one[ -]time\s*(?:password|code)|OTP)"
    r"[^\n\d]{0,24}\d{4,8}(?!\d)|"
    r"(?<!\d)\d{4,8}[^\n\d]{0,24}(?:验证码|校验码|动态码|verification\s*code|OTP)|"
    r"(?:银行卡|信用卡|credit\s*card)\s*(?:号|number)?\s*[:：=]?\s*(?:\d[ -]?){13,19}",
    re.IGNORECASE,
)


def contains_secret(text: str) -> bool:
    return _SECRET.search(text) is not None


def redact(text: str) -> str:
    """Never copy an existing credential-bearing line into an audit log."""
    return "\n".join(
        "[敏感信息已隐藏]" if contains_secret(line) else line for line in text.splitlines()
    )


def _parts(path: str) -> list[str]:
    return [segment.casefold() for segment in path.strip("/").split("/") if segment]


def check_write_permission(
    path: str,
    *,
    actor: MemoryActor,
    channel: str,
    action: str,
    allow_character_write: bool,
) -> None:
    del action
    parts = _parts(path)
    area = parts[0] if parts else ""
    if actor == "support_agent":
        if area != "support":
            raise PermissionError("支援 Agent 只能写入 support/ 目录")
        return
    if area == "support" and actor != "human_api":
        raise PermissionError("Private support memory")
    if actor not in {"main_agent", "memory_agent", "perception_agent", "human_api"}:
        raise PermissionError("Unknown memory actor")
    if actor == "perception_agent":
        if area != "blackboard" and parts[:2] != ["note", "daily"]:
            raise PermissionError("感知 Agent 只能写入 blackboard/ 和 note/daily/ 目录")
        return
    if (
        actor in {"memory_agent", "main_agent"}
        and area == "agent-character"
        and channel != "maintenance"
        and not allow_character_write
    ):
        raise PermissionError("当前运行未授权修改 agent-character/ 目录")


class MemoryContentError(ValueError):
    """The document itself cannot be stored unchanged."""


def validate_content(content: str) -> None:
    if "\x00" in content:
        raise MemoryContentError("Memory content must not contain NUL bytes")
    if len(content.encode("utf-8")) > MAX_FILE_BYTES:
        raise MemoryContentError("Memory file exceeds the 128 KiB limit")
    if contains_secret(content):
        raise MemoryContentError(
            "Memory content contains a credential or verification code; redact it"
        )
