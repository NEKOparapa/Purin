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
        id: 'source', title: '近期线索', label: '记忆 · 计划 · 经验', icon: Radio,
        detail: '可查阅所有记忆。启动时结合用户档案、活跃笔记概览、支援计划、工作经验和「为你」最近事项。' +
          (perception ? '自动加载当前动态，可核对阅读进度、应用名和筛选后的窗口标题。' : '当前不自动加载动态，也不查询感知事件。') +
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
          '自主查证和交付。仅写入 support/ 支援工作区，可自建子目录。用日程安排后续工作，把成果投递到「为你」。', inactive: observe,
      },
      {
        id: 'material', title: '支援工作', label: '计划 · 工作经验', icon: FileText,
        detail: '支援运行时，主 Agent 每次读取 support/plan.md 中的最新计划作为临时背景。support/experience.md 保存工作经验，主 Agent 按需查阅。',
        action: <>
          <FlowLink href="/admin/memory?path=support/plan.md">查看支援计划</FlowLink>
          <FlowLink href="/admin/memory?path=support/experience.md">查看工作经验</FlowLink>
        </>, inactive: observe,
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
