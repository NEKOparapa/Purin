import {
  Bell, BrainCircuit, HandHeart, ListFilter, MessagesSquare, Radio, UserRound,
} from 'lucide-react'
import { AgentFlow, FlowLink, type FlowLayout } from './agent-flow'

const modes = { observe: '仅观察', prepare_only: '仅准备', proactive: '主动支援' }

export function SupportFlow({ config, overview = false, active }: {
  config: DOMStringMap
  overview?: boolean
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
        id: 'source', title: '信号来源', label: perception ? '交流、日程、感知、时间' : '交流 · 日程 · 时间', icon: Radio,
        detail: '对话结束、日程到期、定时巡检和事项复查都能产生机会。' +
          (perception ? '已启用阅读进度和应用变化。' : '当前未授权感知信号。') +
          (location ? '可使用到达与离开信号。' : ''),
      },
      {
        id: 'trigger', title: '触发器', label: '匹配、去重与冷却', icon: ListFilter,
        detail: '按账号和会话匹配事件、时刻和时间窗口。去重、冷却和检查预算后才安排支援运行。覆盖不足时保留未知。',
      },
      {
        id: 'support', title: '支援 Agent', label: '评估与准备', icon: HandHeart,
        detail: '结合触发原因、关注事项和近期反馈判断能做什么。它可以准备练习或清单，只有主 Agent 可以决定如何联系用户。', inactive: observe,
      },
      {
        id: 'notification', title: '通知层', label: '信息与附件清单', icon: Bell,
        detail: '支援材料统一通过 support.handoff 交接。可以在主会话空闲时唤醒，也可以等待下次会话。附件按授权和有效期读取。', inactive: localOnly,
      },
      {
        id: 'main', title: '主 Agent', label: '决定是否推进', icon: MessagesSquare,
        detail: '选用、延后、要求补充或静默跳过。选用后才可主动回复或安排设备通知，发送前再次核对事项、免打扰时段和预算。', inactive: localOnly,
      },
    ],
    peers: [
      {
        id: 'memory', title: '支援记忆', icon: BrainCircuit, direction: 'both', inactive: observe,
        detail: '保存目标、复查时间、规则版本和行动记录。每次唤醒只加载相关上下文，反馈会更新原来的行动记录。',
      },
      {
        id: 'user', title: '用户', icon: UserRound, direction: 'both', inactive: localOnly,
        detail: '通过主会话接收回复，或通过已授权设备接收文件。可以要求稍后再看、停止某件事，或在生活支援页暂停全部支援。',
      },
    ],
    loops: [
      {
        id: 'rules', title: '维护规则', path: 'rules', inactive: observe,
        detail: '支援 Agent 查询信号目录，先用近七天样本试跑，再发布新版本。它可以收窄、暂停或停用自己的规则，用户暂停的规则须由用户恢复。',
      },
      {
        id: 'feedback', title: '决定 · 回执 · 用户反馈', path: 'feedback', inactive: localOnly,
        detail: '主 Agent 的决定、设备回执和用户意愿分别记账。已读不代表认可。支援 Agent 复查时会依据反馈调整下一步。',
      },
    ],
  }
  return <AgentFlow name="支援 Agent" support layout={layout} inactive={paused} active={active}
    badge={<span className="sf-mode">{paused ? '已暂停' : modes[mode]}</span>}
    link={<FlowLink href={overview ? '/admin/agents#support' : '/admin/support'}>
      {overview ? '查看模型与工具' : '管理生活支援'}
    </FlowLink>} />
}
