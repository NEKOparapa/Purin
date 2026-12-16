"""Memory permissions and credential guards, independent of model instructions."""

import re
from typing import Literal

type MemoryActor = Literal[
    "main_agent", "memory_agent", "perception_agent", "human_api", "support_agent"
]
AREAS = ("agent-character", "about-user", "blackboard", "note", "log", "support")
SNAPSHOT_AREAS = ("agent-character", "about-user", "note", "log")
SHARED_BLACKBOARD_PATH = "blackboard/shared.md"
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


def check_write_permission(
    path: str,
    *,
    actor: MemoryActor,
    channel: str,
    action: str,
    allow_character_write: bool,
) -> None:
    del action, allow_character_write
    if actor == "support_agent":
        if channel == "support":
            if not (
                path in ("support/focus.md", "support/strategy.md")
                or re.fullmatch(r"support/history/\d{4}-\d{2}-\d{2}(?:-\d+)?\.md", path)
            ):
                raise PermissionError("Invalid support publication path")
            return
        if path.split("/")[0].casefold() == "support":
            raise PermissionError("Private support memory")
        return
    if path.split("/")[0].casefold() == "support" and actor != "human_api":
        raise PermissionError("Private support memory")
    if actor not in {"main_agent", "memory_agent", "perception_agent", "human_api"}:
        raise PermissionError("Unknown memory actor")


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
