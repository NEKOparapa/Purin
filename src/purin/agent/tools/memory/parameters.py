"""Validated parameter models for memory_read, memory_write, and memory_edit."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class _Arguments(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class MemoryReadInput(_Arguments):
    action: Literal["read", "list", "search"] = Field(
        default="read",
        description="Operation: 'read' a file (default), 'list' directory, or 'search' text.",
    )
    path: str = Field(
        default="",
        description="Relative POSIX path inside the memory directory (omit or '' to list root).",
    )
    start_line: int = Field(default=1, ge=1)
    start_column: int = Field(default=1, ge=1, description="Continue a long line at next_column.")
    end_line: int | None = Field(default=None, ge=1)
    recursive: bool = True
    max_depth: int = Field(default=3, ge=1, le=5)
    query: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Required when action='search'.",
    )
    scope: Literal[
        "all", "agent-character", "about-user", "blackboard", "support", "note", "log"
    ] = "all"
    regex: bool = False
    include_archived: bool = True
    max_results: int = Field(default=20, ge=1, le=50)
    context_lines: int = Field(default=2, ge=0, le=5)

    @model_validator(mode="after")
    def _check_mode(self) -> "MemoryReadInput":
        if self.action == "search" and not self.query:
            raise ValueError("search requires query")
        return self


class MemoryWriteInput(_Arguments):
    path: str = Field(
        min_length=1,
        description="Relative POSIX path inside the memory directory (e.g. note/topic.md).",
    )
    content: str | None = Field(
        default=None,
        description="Complete file content when creating or overwriting (action='write').",
    )
    action: Literal["write", "rename", "delete"] = Field(
        default="write",
        description=(
            "Defaults to 'write' (create or overwrite); "
            "'rename' moves to new_path; 'delete' moves to .trash."
        ),
    )
    new_path: str | None = Field(
        default=None,
        min_length=1,
        description="Destination relative POSIX path when action='rename'.",
    )
    reason: str = Field(default="", max_length=300, description="Optional short audit note.")

    @model_validator(mode="after")
    def _check_action_fields(self) -> "MemoryWriteInput":
        if self.action == "write" and self.content is None:
            raise ValueError("write requires content")
        if self.action == "rename" and not self.new_path:
            raise ValueError("rename requires new_path")
        return self


class MemoryTextEdit(_Arguments):
    old_text: str = Field(
        min_length=1,
        description="Exact text occurring once in the current file.",
    )
    new_text: str = Field(
        description="Replacement text; use an empty string to delete old_text.",
    )


class MemoryEditInput(_Arguments):
    path: str = Field(
        min_length=1,
        description="Relative POSIX path inside the memory directory (e.g. note/topic.md).",
    )
    edits: list[MemoryTextEdit] = Field(
        min_length=1,
        description="Non-overlapping exact replacements, all matched against the current file.",
    )
    reason: str = Field(default="", max_length=300, description="Optional short audit note.")
