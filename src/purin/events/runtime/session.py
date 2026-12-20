"""将一次 Runner 执行的消息、工具边界和回复目标绑定到持久化任务。"""

import asyncio
from bisect import bisect_left
from collections.abc import Callable
from functools import partial

from purin.agent import AssistantMessage, Message, RunControl, ToolCall, UserMessage
from purin.agent.context import ContextCheckpoint
from purin.events.core.types import EventRecord
from purin.events.storage.repositories.sessions import SessionInput
from purin.events.storage.sqlite import SQLiteStore


class SessionRun:
    def __init__(
        self,
        run_id: str,
        trigger: EventRecord,
        store: SQLiteStore,
        owner_id: str,
        *,
        can_adopt_inputs: Callable[[tuple[UserMessage, ...], UserMessage | None, int, bool], bool],
        history_start: int,
        omitted_history_slots: tuple[int, ...] = (),
        audit_offset: int = 0,
    ) -> None:
        if trigger.conversation_id is None:
            raise ValueError("Session runs require a conversation")
        self.run_id = run_id
        self.store = store
        self.owner_id = owner_id
        self._can_adopt_inputs = can_adopt_inputs
        self._omitted_history_slots = omitted_history_slots
        self._audit_offset = audit_offset
        self._read_count = self._model_boundary(
            store.sessions.load_model_read_count(trigger.conversation_id, trigger.user_id)
        )
        self._history_start = history_start
        self._last_mail_end = 0
        self._prior_mail_end = 0
        self._conversation_id = trigger.conversation_id
        self.reply_device_id = trigger.reply_device_id
        self._needs_routing = self.store.sessions.job_input_applied(run_id)
        # 跨端排队的输入已在上次运行入史；新触发在第一次读取收件箱时接纳。
        self._requests = [store.sessions.input_message(trigger)] if self._needs_routing else []
        finish_batch = partial(self.store.sessions.end_session, run_id, owner_id=owner_id)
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
            end_session=finish_batch,
            finish_with_replies=finish_batch,
            reply_task=self._reply_task,
            model_read_count=self._read_count,
            record_model_read=self._record_model_read,
            record_summary=partial(store.sessions.record_summary, run_id, owner_id=owner_id),
            compactable_inbox_boundary=self._compactable_inbox_boundary,
            allow_tool=partial(store.schedules.allow_tool, run_id)
            if store.schedules.support_only(run_id)
            else None,
        )

    def _model_boundary(self, stored_boundary: int) -> int:
        local = max(0, stored_boundary - self._audit_offset)
        return local - bisect_left(self._omitted_history_slots, local)

    def _compactable_inbox_boundary(self) -> int:
        if self._prior_mail_end:
            return self._prior_mail_end
        boundary = self.store.sessions.failed_inbox_boundary(self._conversation_id)
        return self._model_boundary(boundary)

    def _record_model_read(
        self, count: int, transcript: tuple[Message, ...], checkpoint: ContextCheckpoint | None
    ) -> None:
        self.store.sessions.record_model_read(
            self.run_id, self._audit_offset + count + len(self._omitted_history_slots), checkpoint,
            messages=transcript, owner_id=self.owner_id,
        )
        self._read_count = count

    def _fits_inbox(self, inputs: tuple[SessionInput, ...]) -> bool:
        incoming = tuple(item.message for item in inputs)
        targets = [item.message for item in inputs if item.shares_target(self.reply_device_id)]
        needs_routing = self._needs_routing or len(targets) != len(inputs)
        reply_task = self._reply_task_for([*self._requests, *targets]) if needs_routing else None
        mandatory = all(item.event.wake_policy != "piggyback" for item in inputs)
        return self._can_adopt_inputs(incoming, reply_task, self._read_count, mandatory)

    def _adopt(
        self, transcript: tuple[Message, ...]
    ) -> tuple[tuple[UserMessage, ...], None]:
        inputs = self.store.sessions.absorb_session_inputs(
            self.run_id, messages=transcript, owner_id=self.owner_id,
            fits_inbox=self._fits_inbox,
        )
        previous_mail_end = self._last_mail_end
        messages: list[UserMessage] = []
        for item in inputs:
            messages.append(item.message)
            if item.event.wake_policy == "piggyback":
                self._last_mail_end = self._history_start + len(transcript) + len(messages)
            else:
                # Keep newly arrived requests verbatim if a hard interruption forces
                # the previous, already-admitted inbox prefix to be summarized.
                self._prior_mail_end = previous_mail_end
            if item.shares_target(self.reply_device_id):
                self._requests.append(item.message)
            else:
                self._needs_routing = True
        return tuple(messages), None

    def _reply_task(self) -> UserMessage | None:
        if not self._needs_routing:
            return None
        return self._reply_task_for(self._requests)

    def _reply_task_for(self, messages: list[UserMessage]) -> UserMessage:
        # 即使历史已被摘要，仍能定位原话和带来源的通知结果。
        requests = "\n\n".join(message.model_text() for message in messages)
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
        return self.store.sessions.finish_reply_attempt(
            self.run_id,
            messages=messages,
            response=response.text,
            owner_id=self.owner_id,
        )
