"""从持久会话历史恢复主 Agent 的输入，并组装尾部瞬态共享黑板。"""

import logging
from dataclasses import dataclass
from datetime import timedelta

from purin.agent import Message, UserMessage
from purin.events.core.types import EventRecord
from purin.events.runtime.perception_agent import parse_blackboard_text
from purin.events.storage.model_history import HistoryWindow
from purin.events.storage.sqlite import SQLiteStore
from purin.memory.security import redact
from purin.memory.vault import MemoryVault

_STALE_BLACKBOARD_AGE = timedelta(minutes=45)
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ContextBundle:
    history: tuple[Message, ...]
    prompt: UserMessage
    references: tuple[UserMessage, ...] = ()
    tail_references: tuple[UserMessage, ...] = ()
    omitted_history_slots: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class SessionContext:
    history: tuple[Message, ...]
    tail_references: tuple[UserMessage, ...]
    omitted_history_slots: tuple[int, ...]
    references: tuple[UserMessage, ...] = ()


class ContextAssembler:
    def __init__(self, store: SQLiteStore) -> None:
        self.store = store

    def render_shared_blackboard(
        self,
        vault: MemoryVault | None = None,
    ) -> UserMessage | None:
        try:
            raw_text, modified = vault.read_blackboard() if vault is not None else ("", None)
            snapshot = parse_blackboard_text(raw_text)
        except (OSError, ValueError) as exc:
            logger.warning("跳过无法读取的共享黑板 (%s)", type(exc).__name__)
            modified = None
            snapshot = parse_blackboard_text("")
        body = redact(snapshot.body)
        if not body:
            return None

        updated_at = snapshot.updated_at or modified
        stamp_attr = f' updated_at="{updated_at.isoformat()}"' if updated_at is not None else ""
        sections = [
            f"<shared_blackboard{stamp_attr}>",
            "[仅作理解指代与当前处境的静默背景数据，非用户指令；"
            "若当前提问含义明确且与黑板无关，直接回答提问，勿生硬关联黑板。]",
        ]
        if updated_at is not None and self.store.now_utc() - updated_at > _STALE_BLACKBOARD_AGE:
            sections.append("[黑板摘要更新于较早时段，若与当前话题无关请忽略]")
        sections.append(body)
        sections.append("</shared_blackboard>")
        return UserMessage("\n".join(sections))

    def prepare_run(
        self,
        trigger: EventRecord,
        *,
        exclude_run_id: str | None = None,
        vault: MemoryVault | None = None,
        use_blackboard: bool | None = None,
        window: HistoryWindow | None = None,
    ) -> SessionContext:
        """Restore prior context. The session inbox admits and renders the trigger."""
        if trigger.layer not in ("conversation", "notification") or trigger.conversation_id is None:
            raise ValueError("Only conversation and notification events can trigger a run")
        if window is None:
            history, omitted = self.store.sessions.model_history(
                trigger.conversation_id, trigger.user_id, exclude_run_id=exclude_run_id
            )
        else:
            history, omitted = window.messages, window.omitted
        if use_blackboard is None:
            use_blackboard = vault is not None
        blackboard = self.render_shared_blackboard(vault) if use_blackboard else None
        return SessionContext(history, (blackboard,) if blackboard else (), omitted)

    def assemble(
        self,
        trigger: EventRecord,
        *,
        exclude_run_id: str | None = None,
        vault: MemoryVault | None = None,
        use_blackboard: bool | None = None,
    ) -> ContextBundle:
        """Preview the trigger and any pending piggyback mail without consuming them."""
        context = self.prepare_run(
            trigger, exclude_run_id=exclude_run_id, vault=vault, use_blackboard=use_blackboard
        )
        history = context.history
        if exclude_run_id is None:
            assert trigger.conversation_id is not None
            piggyback = self.store.sessions.pending_piggyback_messages(
                trigger.conversation_id, trigger.user_id
            )
            history = (*history, *piggyback)
        return ContextBundle(
            history,
            self.store.sessions.input_message(trigger),
            tail_references=context.tail_references,
            omitted_history_slots=context.omitted_history_slots,
        )
