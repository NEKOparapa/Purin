"""Present one read-only vault document in the administrator's Markdown reader."""

from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import TypedDict

from markdown_it import MarkdownIt
from markupsafe import Markup

from purin.events.runtime.context import SUPPORT_PLAN_CHARS
from purin.events.runtime.perception_agent import parse_blackboard_text
from purin.memory.frontmatter import daily_reference, split_frontmatter
from purin.memory.security import CURRENT_PATH, SUPPORT_EXPERIENCE_PATH, SUPPORT_PLAN_PATH
from purin.memory.vault import MemoryVault

_MARKDOWN = MarkdownIt("commonmark", {"html": False}).disable("image")
_NAMES = {
    "agent-character/character.md": "角色设定",
    "about-user/profile.md": "用户画像",
    CURRENT_PATH: "当前动态",
    SUPPORT_EXPERIENCE_PATH: "工作经验",
    SUPPORT_PLAN_PATH: "支援计划",
}


def render_markdown(body: str) -> Markup:
    """Render a complete document with the same HTML and image policy as memory."""
    return Markup(_MARKDOWN.render(body))


def display_title(item: dict[str, object]) -> str:
    path = str(item["path"])
    return str(_NAMES.get(path) or item.get("title") or PurePosixPath(path).name)


@dataclass
class Folder:
    folders: dict[str, "Folder"] = field(default_factory=dict)
    files: list[dict[str, object]] = field(default_factory=list)


def directory(files: list[dict[str, object]]) -> Folder:
    root = Folder()
    for item in files:
        node = root
        for part in PurePosixPath(str(item["path"])).parts[1:-1]:
            node = node.folders.setdefault(part, Folder())
        node.files.append(item)
    return root


class MemoryDocument(TypedDict):
    document_title: str
    preview: Markup
    frontmatter: str | None
    file_info: list[tuple[str, str]]


def read_document(vault: MemoryVault, file: dict[str, object]) -> MemoryDocument:
    path = str(file["path"])
    content = vault.read_text(path)
    body = content
    header = None
    invalid_header = None
    title = ""
    info: list[tuple[str, str]] = []
    # The opening rule in a hand-written file may also be ordinary Markdown.
    try:
        header, body = split_frontmatter(content)
        if header is not None or path.startswith(("note/", "perception/")):
            meta = vault.metadata(path, content, strict=True)
            fields = {line.partition(":")[0] for line in (header or "").splitlines()}
            if meta.status == "archived":
                fields.add("status")
            if "title" in fields:
                title = meta.title
            for key, label, value in (
                ("tags", "标签", "、".join(meta.tags)),
                ("sources", "来源", "、".join(meta.sources)),
                ("review_at", "复核日期", meta.review_at),
                ("expires_at", "到期日期", meta.expires_at),
                ("summary", "摘要", meta.summary),
                ("status", "状态", "已归档" if meta.status == "archived" else "有效"),
                ("updated_at", "档案更新日期", meta.updated_at),
            ):
                if key in fields and value:
                    info.append((label, str(value)))
    except ValueError:
        # An unclosed header stays in the body; a closed invalid one can be inspected as text.
        invalid_header = header
    if path == CURRENT_PATH:
        body = parse_blackboard_text(content).body
        title = _NAMES[CURRENT_PATH]
    elif path == SUPPORT_PLAN_PATH:
        info.append((
            "主 Agent 临时背景",
            f"主会话每次最多读取 {SUPPORT_PLAN_CHARS} 字正文。空计划跳过，不写入会话历史。",
        ))
    elif path.startswith("perception/"):
        body = daily_reference(body)
    tokens = _MARKDOWN.parse(body)
    if tokens and tokens[0].type == "heading_open" and tokens[0].tag == "h1":
        heading = "".join(
            token.content
            for token in tokens[1].children or ()
            if token.type in {"text", "code_inline"}
        ).strip()
        if heading and (not title or title == heading):
            title = heading
            tokens = tokens[3:]
    return MemoryDocument(
        document_title=title or display_title(file),
        preview=Markup(_MARKDOWN.renderer.render(tokens, _MARKDOWN.options, {})),
        frontmatter=invalid_header,
        file_info=info,
    )
