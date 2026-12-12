import asyncio
from datetime import date
from pathlib import Path
from unittest.mock import patch

from purin.memory import MemoryVault, build_memory_prompt, scan_index


def test_note_index_reuses_metadata_and_reconciles_manual_edits(tmp_path: Path) -> None:
    vault = MemoryVault(tmp_path)
    vault.initialize()
    note = tmp_path / "note"
    a = note / "a.md"
    a.write_text("# Alpha", encoding="utf-8")
    (note / "b.md").write_text(
        "---\nexpires_at: 2026-03-01\n---\n# Beta", encoding="utf-8"
    )
    (note / "archive").mkdir()
    (note / "archive" / "old.md").write_text("# Old", encoding="utf-8")
    day = date(2026, 3, 1)
    with patch.object(vault, "read_text", wraps=vault.read_text) as read:
        assert [n.title for n in scan_index(vault, today=day)] == ["Alpha", "Beta"]
        assert read.call_count == 2
        assert "Alpha" in build_memory_prompt(vault, today=day).text
        assert "Beta" not in build_memory_prompt(vault, today=date(2026, 3, 2)).text
        assert read.call_count == 2
        stamps = vault.file_stamps()
        a.write_text("# Updated", encoding="utf-8")
        assert stamps != vault.file_stamps()
        assert [n.title for n in scan_index(vault, today=day)] == ["Updated", "Beta"]
        assert read.call_count == 3
        assert vault.list_files("note", recursive=False)[0]["title"] == "Updated"
        assert read.call_count == 3
        a.rename(note / "c.md")
        assert [n.path for n in scan_index(vault, today=day)] == ["note/b.md", "note/c.md"]
        (note / "c.md").unlink()
        assert [n.title for n in scan_index(vault, today=day)] == ["Beta"]
        assert read.call_count == 4


def test_note_index_invalidation_and_rebuild(tmp_path: Path) -> None:
    async def scenario() -> None:
        vault = MemoryVault(tmp_path)
        vault.initialize()
        original = "note/first.md"
        renamed = "note/second.md"
        await vault.write("create", original, actor="main_agent", content="# One")
        assert scan_index(vault)[0].title == "One"
        version = vault.revision
        await vault.write_perception_markdown(original, "# Two")
        assert vault.revision > version
        assert scan_index(vault)[0].title == "Two"
        await vault.write("rename", original, actor="human_api", new_path=renamed)
        assert [n.path for n in scan_index(vault)] == [renamed]
        assert scan_index(MemoryVault(tmp_path)) == scan_index(vault)
        await vault.write("delete", renamed, actor="memory_agent")
        assert not scan_index(vault)

    asyncio.run(scenario())
