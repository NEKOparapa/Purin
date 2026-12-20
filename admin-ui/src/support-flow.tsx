import {
  CalendarDays, FileText, HandHeart, Inbox, ListFilter, MessagesSquare, Radio,
} from 'lucide-react'
import { AgentFlow, FlowLink, type FlowLayout } from './agent-flow'

const modes = { observe: '仅观察', prepare_only: '仅准备', proactive: '主动支援' }

export function SupportFlow({ config, active }: {
  config: DOMStringMap
  active?: boolean
}) {
  const mode = config.mode as keyof typeof modes
  const paused = config.paused === 'true'
  const observe = mode === 'observe'
  const localOnly = mode !== 'proactive'
  const perception = config.perception === 'true'
  const location = config.location === 'true'
  const layout: FlowLayout = {
    steps: [
      {
        id: 'source', title: '近期线索', label: '黑板 · 笔记 · 计划', icon: Radio,
        detail: '结合共享黑板、笔记概览、支援计划和「为你」最近事项，按需回查当前账号的交流、获准感知、通知和导入记录。' +
          (perception ? '参考阅读进度、应用名和筛选后的窗口标题。' : '当前未授权感知信号。') +
          (perception && location ? '可使用到达与离开信号。' : ''),
      },
      {
        id: 'trigger', title: '唤醒条件', label: '新动态 · 日程', icon: ListFilter,
        detail: observe ? '仅记录已有支援日程的触发情况。' :
          '本会话有新动态时，距启用或上次自主发现至少 4 小时再检查。安排给支援 Agent 的日程到点时也会唤醒。',
      },
      {
        id: 'support', title: '支援 Agent', label: '发现问题 · 查资料', icon: HandHeart,
        detail: observe ? '仅观察已有支援日程，不运行支援模型。' :
          '主动查证还没解决的问题，把可行的办法放进「为你」。近期进展和下一步写进支援计划，详细资料记入笔记。通过日程表给自己或主 Agent 安排单次、每天或每周的工作。', inactive: observe,
      },
      {
        id: 'material', title: '整理资料', label: '步骤 · 验证 · 来源', icon: FileText,
        detail: '授权联网后可搜索公开信息、查阅原文。已有同题资料时，先读原文，再补充新发现。', inactive: observe,
      },
      {
        id: 'inbox', title: '为你', label: '静默投递', icon: Inbox,
        detail: '资料进入当前会话的「为你」，不会额外发送消息或提醒。关闭主动联系后仍可使用。', inactive: observe,
      },
    ],
    branch: [
      {
        id: 'schedule', title: '日程表', label: '安排主 Agent 跟进', icon: CalendarDays,
        detail: '支援 Agent 可以给主 Agent 安排工作，日程到点后由主 Agent 处理。', inactive: localOnly,
      },
      {
        id: 'main', title: '主 Agent', label: '决定是否联系你', icon: MessagesSquare,
        detail: '主 Agent 根据你的偏好、免打扰时段和联系间隔决定是否跟进。', inactive: localOnly,
      },
    ],
  }
  return <AgentFlow name="支援 Agent" support layout={layout} inactive={paused} active={active}
    badge={<span className="sf-mode">{paused ? '已暂停' : modes[mode]}</span>}
    link={<FlowLink href="/admin/dispatch">查看调度中心</FlowLink>} />
}
