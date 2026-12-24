"""User-visible progress from committed receipts only. Never echo untrusted payloads."""

from collections import Counter

from purin.agent.core.types import Message, ToolResultMessage

_REASONS = {
    "SummaryError": "整理对话历史时没有得到可用的摘要",
    "ContextLimitError": "本次必须保留的内容超出了上下文容量",
    "BalancePausedError": "模型服务余额不足，调用已暂停",
    "TimeoutError": "等待模型或工具响应超时",
    "APITimeoutError": "模型服务响应超时",
    "APIConnectionError": "暂时无法连接模型服务",
    "RateLimitError": "模型服务暂时限制了请求频率",
    "AuthenticationError": "模型服务认证失败",
    "ModelProtocolError": "模型没有返回完整可用的结果",
}
_ACTIONS = {
    "read": "读取文件",
    "write": "写入文件",
    "edit": "编辑文件",
    "exec": "执行命令",
    "web_search": "搜索网页",
    "web_fetch": "读取网页",
    "schedule_read": "查询日程",
    "schedule_write": "创建日程",
    "schedule_edit": "修改日程",
    "time_query": "查询时间",
    "event_query": "查询记录",
    "user_inbox_read": "读取收件箱",
    "user_inbox_write": "投递到「为你」",
    "user_inbox_edit": "更新「为你」",
    "subagent": "调用子 Agent",
}


def failure_reply(error: str, messages: tuple[Message, ...], *, interrupted: bool) -> str:
    reason = "服务中断" if interrupted else _REASONS.get(error.partition(":")[0], "运行时发生异常")
    parts = [f"这次任务没能完成，{reason}。"]
    done: Counter[str] = Counter()
    failed = 0
    for msg in messages:
        if not isinstance(msg, ToolResultMessage):
            continue
        if msg.is_error:
            failed += 1
        else:
            done[_ACTIONS.get(msg.name, "其他工具调用")] += 1
    if done:
        actions = "、".join(f"{name} {n} 次" for name, n in done.items())
        parts.append(f"已收到成功回执的操作有{actions}。")
    if failed:
        parts.append(f"有 {failed} 次工具调用失败或结果未确认。")
    if done or failed:
        parts.append("继续前请先核对已有结果，避免重复操作。")
    return "".join(parts)
