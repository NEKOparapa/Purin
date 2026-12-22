"""Per-account working directories. Individual tools retain their own permissions."""

import re
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

ROLES = ("main", "support")


def _account_name(user: str) -> str:
    # Avoid traversal, case-insensitive aliases and reserved Windows device names.
    if re.fullmatch("[a-z0-9_-]{1,64}", user) and not re.fullmatch(
        r"con|prn|aux|nul|com[0-9]|lpt[0-9]", user
    ):
        return user
    return "user-" + sha256(user.encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class Workspace:
    path: Path

    @property
    def instructions(self) -> str:
        sharing = "主 Agent 与子 Agent 共用此目录。" if self.path.name == "main" else ""
        return (
            f"默认工作目录为 {self.path}。{sharing}\n"
            "草稿、中间结果和交付文件优先放在这里，子目录自行组织。"
            "通过「为你」交付附件时，只向收件箱工具提供本目录下待交付文件的相对路径。"
            "任务需要时也可在授权范围内使用其他路径，交接文件时说明路径。\n"
            "已启用的本机文件和命令工具以此目录为起点，在服务端运行。远程设备使用设备端路径。"
            "记忆文件只通过记忆工具按原权限维护。"
        )

    def prompt(self, base: str) -> str:
        return "\n\n".join(filter(None, (base.rstrip(), "## 工作目录\n" + self.instructions)))


class Workspaces:
    def __init__(self, root: Path, *, memory_roots: tuple[Path, ...] = ()) -> None:
        self.root = root.resolve()
        if any(
            self.root.is_relative_to(path.resolve()) or path.resolve().is_relative_to(self.root)
            for path in memory_roots
        ):
            raise ValueError("工作目录与记忆库不能重叠")

    def for_role(self, user: str, role: str) -> Workspace:
        if role == "subagent":
            role = "main"
        if role not in ROLES:
            raise ValueError("Unknown workspace role")
        account = self.root / _account_name(user)
        directory = account / role
        if account.resolve() != account or directory.resolve() != directory:
            raise ValueError("工作目录不能指向其他路径")
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        return Workspace(directory)
