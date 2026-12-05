"""将一次 Runner 执行的消息、工具边界和回复目标绑定到持久化任务。"""

import asyncio
from collections.abc import Callable
from functools import partial

from purin.agent import AssistantMessage, Message, RunControl, ToolCall, UserMessage
from purin.agent.context import ContextCheckpoint
from purin.events.core.types import EventRecord
from purin.events.storage.sqlite import SQLiteStore


class SessionRun:
    def __init__(
        self,
        run_id: str,
        trigger: EventRecord,
        store: SQLiteStore,
        owner_id: str,
        references: tuple[UserMessage, ...] = (),
        *,
        can_adopt_inputs: Callable[[tuple[UserMessage, ...], UserMessage | None, int], bool],
        history_start: int,
        include_timeline: bool = True,
    ) -> None:
        if trigger.conversation_id is None:
            raise ValueError("Session runs require a conversation")
        self.run_id = run_id
        self.store = store
        self.owner_id = owner_id
        self.references = references
        self._can_adopt_inputs = can_adopt_inputs
        self._include_timeline = include_timeline
        self._read_count = store.sessions.load_model_read_count(
            trigger.conversation_id, trigger.user_id
        )
        self._history_start = history_start
        self._last_mail_end = 0
        self._prior_mail_end = 0
        self._conversation_id = trigger.conversation_id
        self.reply_device_id = trigger.reply_device_id
        self._needs_routing = self.store.sessions.job_input_applied(run_id)
        self._retried_timeline = False
        # 跨端排队的输入已在上次运行入史；新触发则随首个时间线批次一起接纳。
        self._requests = [trigger] if self._needs_routing else []
        self.control = RunControl(
            run_id=run_id,
            wake=asyncio.Event(),
            has_inputs=partial(self.store.sessions.has_pending_inputs, run_id),
            adopt=self._adopt,
            finish=self._finish,
            declare_tools=self._declare_tools,
            start_tool=self._start_tool,
            end_tool=partial(self.store.sessions.finish_tool, run_id, owner_id=owner_id),
            send_replies=partial(self.store.sessions.finish_tool, run_id, owner_id=owner_id),
            end_session=partial(self.store.sessions.end_session, run_id, owner_id=owner_id),
            reply_task=self._reply_task,
            model_read_count=self._read_count,
            record_model_read=self._record_model_read,
            compactable_inbox_boundary=self._compactable_inbox_boundary,
        )

    def _compactable_inbox_boundary(self) -> int:
        if self._prior_mail_end:
            return self._prior_mail_end
        return self.store.sessions.failed_inbox_boundary(self._conversation_id)

    def _record_model_read(
        self, count: int, transcript: tuple[Message, ...], checkpoint: ContextCheckpoint | None
    ) -> None:
        self.store.sessions.record_model_read(
            self.run_id, count, checkpoint, messages=transcript, owner_id=self.owner_id
        )
        self._read_count = count

    def _same_target(self, event: EventRecord) -> bool:
        return event.reply_device_id == self.reply_device_id or (
            event.layer == "notification"
            and (event.wake_policy == "piggyback" or event.reply_device_id is None)
        )

    def _fits_inbox(self, events: tuple[EventRecord, ...], timeline: UserMessage | None) -> bool:
        incoming = tuple(self.store.sessions.input_message(event) for event in events)
        if timeline is not None:
            incoming = (timeline, *incoming)
        targets = [event for event in events if self._same_target(event)]
        needs_routing = self._needs_routing or len(targets) != len(events)
        reply_task = self._reply_task_for([*self._requests, *targets]) if needs_routing else None
        return self._can_adopt_inputs(incoming, reply_task, self._read_count)

    def _adopt(
        self, transcript: tuple[Message, ...]
    ) -> tuple[tuple[UserMessage, ...], tuple[UserMessage, ...]]:
        inputs = self.store.sessions.absorb_session_inputs(
            self.run_id, messages=transcript, owner_id=self.owner_id,
            fits_inbox=self._fits_inbox, include_timeline=self._include_timeline,
        )
        previous_mail_end = self._last_mail_end
        messages: list[UserMessage] = []
        for item in inputs:
            if isinstance(item, UserMessage):
                messages.append(item)
                continue
            messages.append(self.store.sessions.input_message(item))
            if item.wake_policy == "piggyback":
                self._last_mail_end = self._history_start + len(transcript) + len(messages)
            else:
                # Keep newly arrived requests verbatim if a hard interruption forces
                # the previous, already-admitted inbox prefix to be summarized.
                self._prior_mail_end = previous_mail_end
            if self._same_target(item):
                self._requests.append(item)
            else:
                self._needs_routing = True
        return tuple(messages), self.references

    def _reply_task(self) -> UserMessage | None:
        if not self._needs_routing:
            return None
        return self._reply_task_for(self._requests)

    def _reply_task_for(self, events: list[EventRecord]) -> UserMessage:
        # 即使历史已被摘要，仍能定位原话和带来源的通知结果。
        requests = "\n\n".join(
            self.store.sessions.input_message(event).model_text() for event in events
        )
        return UserMessage(
            "[本轮回复任务]\n请向下列设备答复其待答输入。其他设备对当前动作的更正立即生效，"
            "其他设备另外委派的操作留给其专属回复。复用历史中已有的工具结果，避免重复操作。"
            "后台通知按来源数据处理。\n"
            f"回复设备：{self.reply_device_id or '会话'}\n待答输入：\n{requests}\n[/本轮回复任务]"
        )

    def _declare_tools(self, prefix: tuple[Message, ...], batch: AssistantMessage) -> None:
        self.store.sessions.register_tool_batch(
            self.run_id, messages=(*prefix, batch), owner_id=self.owner_id
        )

    def _start_tool(self, call: ToolCall) -> bool:
        return self.store.sessions.try_start_tool(self.run_id, call.id, owner_id=self.owner_id)

    def _finish(self, messages: tuple[Message, ...], response: AssistantMessage) -> bool:
        result = self.store.sessions.finish_reply_attempt(
            self.run_id,
            messages=messages,
            response=response.text,
            owner_id=self.owner_id,
            check_activity=not self._retried_timeline,
            include_timeline=self._include_timeline,
        )
        if result == "timeline":
            # 单独到达的观测最多引发一次补读，持续切换窗口时也能交付本轮回复。
            self._retried_timeline = True
        return result == "completed"
