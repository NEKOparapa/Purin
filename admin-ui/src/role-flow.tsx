import {
  ArrowRight, Bell, BookOpen, BrainCircuit, CalendarClock, ClipboardList, Files, FolderOpen,
  GitBranch, Inbox, Layers3, ListFilter, ListTodo, MessagesSquare, Radio, Send, Settings2,
  Smartphone, UserRound, Wrench,
} from 'lucide-react'
import { AgentFlow, FlowLink, type FlowLayout } from './agent-flow'
import type { GraphNode } from './agent-graph'
import type { Agent } from './agent-snapshot'

interface Props {
  agent: Agent
  agents: Agent[]
  stale: boolean
  onInspect: (node: GraphNode) => void
  onAgent: (id: string) => void
  onStructure: () => void
}

const labels = {
  prompt: '查看提示词', tools: '查看工具', runtime: '查看近期活动', model: '查看模型', blackboard: '预览当前动态',
  support_plan: '预览支援计划', workspace: '查看工作目录',
}

function roleLayout({ agent, agents, onInspect, onAgent }: Props): FlowLayout {
  function inspect(node: GraphNode) {
    return <button type="button" onClick={() => onInspect(node)}>
      {labels[node]}<ArrowRight size={14} aria-hidden />
    </button>
  }
  function visit(id: string) {
    const peer = agents.find(a => a.id === id)
    return peer && <button type="button" onClick={() => onAgent(id)}>
      查看{peer.name}<ArrowRight size={14} aria-hidden />
    </button>
  }
  const perception = agents.find(a => a.kind === 'perception')?.enabled
  const memory = agents.find(a => a.kind === 'memory')?.enabled
  const events = <FlowLink href="/admin/events">查看事件记录</FlowLink>
  const vault = <FlowLink href="/admin/memory">查看记忆文件</FlowLink>
  const activity = inspect('runtime')

  if (agent.kind === 'main') {
    const hasVault = agent.blackboard?.enabled
    const inputs = [
      agent.blackboard?.injection_enabled && '当前动态',
      agent.support_plan?.injection_enabled && '支援计划',
    ].filter(Boolean)
    const subagents = agents.filter(a => a.kind === 'subagent')
    return {
      steps: [
        {
          id: 'inbox', title: '会话入口', label: '交流层 · 通知层', icon: Inbox,
          detail: '用户消息、到期日程和子任务结果按所属会话进入调度队列。主 Agent 的工具和权限保持一致。', action: events,
        },
        {
          id: 'context', title: '组装上下文', icon: Layers3,
          label: inputs.length ? '历史 · 记忆 · 临时背景' : hasVault ? '历史与长期记忆' : '历史与当前输入',
          detail: '恢复当前会话的历史与待处理输入。' +
            (hasVault ? '按预算加载角色、用户档案和笔记索引，按需只读查阅全部工作区。' : '当前预览没有可用的记忆目录。') +
            (inputs.length ? `每次运行在本轮输入前附上${inputs.join('和')}，不写入历史。` : ''),
          action: <>{inspect('prompt')}{agent.support_plan?.enabled && inspect('support_plan')}</>,
        },
        {
          id: 'main', title: agent.name, label: '理解与决策', icon: MessagesSquare,
          detail: '结合上下文和工具结果决定如何回应。可以直接回复、委派任务，或对暂时无需处理的通知保持静默。',
          action: activity,
        },
        {
          id: 'delivery', title: '回复投递', label: '消息与附件', icon: Send,
          detail: '回复按会话的目标投递。需要向指定设备发送消息或文件时，主 Agent 可以调用设备工具。', action: inspect('tools'),
        },
        {
          id: 'device', title: '用户设备', label: '接收回复', icon: Smartphone,
          detail: '设备根据绑定关系和支持的能力接收消息。用户的追问和更正从交流层回到会话。',
          action: <FlowLink href="/admin/devices">查看设备绑定</FlowLink>,
        },
      ],
      branch: [
        {
          id: 'delegate', title: '后台委派', label: '分配独立任务', icon: GitBranch,
          detail: '主 Agent 用 subagent_control 提交任务与所需背景，与子 Agent 共用工作目录。', action: <>{inspect('tools')}{inspect('workspace')}</>,
        },
        {
          id: 'workers', title: '子 Agent', icon: ListTodo,
          label: subagents.length > 1 ? '动态与预设角色' : '按需创建角色',
          detail: '各子任务使用独立上下文，结束后通过通知层把结果交回原会话。可以从 Agent 列表切换到具体角色。',
          action: visit('subagent:dynamic'),
        },
      ],
    }
  }
  if (agent.kind === 'perception') {
    return {
      steps: [
        {
          id: 'devices', title: '多端活动', label: '已授权的观察', icon: Smartphone,
          detail: '感知层按账号接收设备上报的活动，例如应用切换、阅读进度和已开启的媒体识别结果。', action: events,
        },
        {
          id: 'bucket', title: '唤醒判断', label: '积分 · 防抖 · 冷却', icon: ListFilter,
          detail: '新活动累积积分。调度器结合紧急标记、等待时间和上次运行时间判断何时唤醒，再按批次取出待处理活动。', action: activity,
        },
        {
          id: 'perception', title: agent.name, label: '归纳当前活动', icon: Radio,
          detail: '每批活动都会附上日常记录索引。感知 Agent 可按摘要回查原文，判断活动是否延续。可查阅全部记忆，仅写入 perception/。', action: inspect('prompt'),
        },
        {
          id: 'board', title: '当前动态', label: '当前处境与进展', icon: ClipboardList,
          detail: 'perception/current.md 保留近期任务、进展和未收尾的线索。新进展会替换已经过时的过程。', action: vault,
        },
        {
          id: 'main', title: '主 Agent', label: '读取即时背景', icon: MessagesSquare,
          detail: '感知 Agent 已启用且账号有记忆目录时，主会话将当前动态作为临时背景使用，内容不写入聊天历史。', action: visit('main'),
        },
      ],
      branch: [
        {
          id: 'daily', title: '日常记录', label: '感知工作区', icon: CalendarClock,
          detail: '感知 Agent 自行组织文件。除当前动态外，日常记录按路径、标题、摘要和更新时间列入索引。记忆 Agent 只读复盘。', action: vault,
        },
        {
          id: 'memory', title: '记忆 Agent', label: memory ? '定时复盘' : '未启用', icon: BookOpen, inactive: !memory,
          detail: '记忆 Agent 只读复盘记录，把核实的规律与项目变化提炼到长期记忆。', action: visit('memory'),
        },
      ],
    }
  }
  if (agent.kind === 'memory') {
    return {
      steps: [
        {
          id: 'sources', title: '资料来源', label: '会话 · 导入 · 日常记录', icon: Files,
          detail: '结合用户的表达、导入资料和日常记录，按发生时间核对来源。同一事件的多份记录只算一份证据。', action: events,
        },
        {
          id: 'batch', title: '分批调度', label: '按进度增量读取', icon: ListFilter,
          detail: '优先整理导入资料。对话结束后通常等待 90 秒再整理新增内容。定时复盘到期时会先处理待整理的会话。', action: activity,
        },
        {
          id: 'memory', title: agent.name, label: '理解用户 · 修正记忆', icon: BookOpen,
          detail: '跨时间对照用户的兴趣、习惯和目标，区分明确表达、推测和待验证的线索。结合反馈修正旧记忆，避免把一次测试当成长期偏好。', action: inspect('prompt'),
        },
        {
          id: 'vault', title: '长期记忆', label: '角色 · 画像 · 笔记', icon: FolderOpen,
          detail: '在 agent-character/ 维护角色设定，about-user/ 保留精炼画像，note/ 自主组织专题笔记。标题和摘要说明适用场景与可信程度，详细依据留在正文。', action: vault,
        },
        {
          id: 'main', title: '使用记忆', label: '主 Agent · 支援 Agent', icon: MessagesSquare,
          detail: '主 Agent 按预算加载角色、画像和笔记索引。支援 Agent 从用户档案和活跃笔记概览了解需求，按需查阅原文。', action: <>{visit('main')}{visit('support')}</>,
        },
      ],
      peers: [
        {
          id: 'review', title: '定时复盘', icon: CalendarClock, direction: 'in',
          detail: '完整读完日记且本轮复盘成功后，系统记录进度。新增或补写的记录会再次进入复盘。' +
            (perception ? '感知 Agent 整理的每日活动记录可作为复盘依据。' : '当前感知 Agent 未启用。'),
          action: visit('perception'),
        },
        {
          id: 'lookup', title: '记忆工具', icon: Wrench, direction: 'both',
          detail: '主 Agent 只读查阅各工作区。感知与支援 Agent 分别维护自己的工作区，记忆 Agent 整理长期记忆。', action: visit('main'),
        },
      ],
      loops: [{
        id: 'read', path: 'notes', title: '复查已有记忆',
        detail: '查阅相关专题，结合用户的拒绝、纠正和行为变化，合并重复内容，保留仍有价值的历史脉络。', action: inspect('tools'),
      }],
    }
  }
  const dynamic = agent.id === 'subagent:dynamic'
  return {
    steps: [
      {
        id: 'main', title: '主 Agent', label: '拆分任务', icon: MessagesSquare,
        detail: '主 Agent 提供具体任务和必要背景，按需指定角色。子任务不会自动获得主会话的聊天记录。', action: visit('main'),
      },
      {
        id: 'queue', title: '任务队列', label: '并发调度 · 可取消', icon: ListTodo,
        detail: '后台管理器为每个任务分配编号，按并发限制启动。主 Agent 可以查询进度，或取消排队中和运行中的任务。', action: activity,
      },
      {
        id: 'worker', title: agent.name, label: '独立上下文', icon: GitBranch,
        detail: dynamic ? '主 Agent 为任务临时指定角色和指令。每个子任务独立执行，使用主模型和动态角色可用的工具。'
          : '按预设角色的提示词、模型和工具配置独立执行。主 Agent 可以在委派时补充本次任务的要求。', action: <>{inspect('tools')}{inspect('workspace')}</>,
      },
      {
        id: 'notification', title: '通知层', label: '结果与执行状态', icon: Bell,
        detail: '任务结束后，后台管理器将结果或错误作为通知交回原会话。通知已发布仅表示入口收到了结果。', action: events,
      },
      {
        id: 'session', title: '原会话', label: '主 Agent 汇总', icon: MessagesSquare,
        detail: '主 Agent 根据任务结果和会话中的最新要求，决定继续处理、补充调查还是回复用户。', action: visit('main'),
      },
    ],
    peers: [
      {
        id: 'role', title: dynamic ? '动态指令' : '预设指令', icon: dynamic ? BrainCircuit : Settings2, direction: 'in',
        detail: dynamic ? '基础提示词与委派时指定的角色名、补充指令组合成任务提示词。'
          : '角色名称匹配预设配置时，使用该角色的基础提示词，再追加本次委派的补充指令。', action: inspect('prompt'),
      },
      {
        id: 'user', title: '用户', icon: UserRound, direction: 'both',
        detail: '用户在主会话提出要求并接收最终答复。子任务结果先回到主会话。', action: visit('main'),
      },
    ],
    loops: [{
      id: 'task', path: 'queue', title: '返回任务编号',
      detail: '提交后立即返回 task_id。主 Agent 可用 subagent_status 查询该任务的状态、输出和错误。', action: visit('main'),
    }],
  }
}

export function RoleFlow(props: Props) {
  const { agent, stale } = props
  return <AgentFlow name={agent.name} layout={roleLayout(props)} inactive={!agent.enabled}
    active={!stale && agent.enabled && agent.runtime.active_count > 0}
    badge={!agent.enabled ? <span className="sf-mode sf-disabled">未启用 · 流程预览</span>
      : agent.kind === 'subagent' && <span className="sf-mode">
        {agent.id === 'subagent:dynamic' ? '动态角色' : '预设角色'}
      </span>}
    link={<button type="button" onClick={props.onStructure}>查看运行结构<ArrowRight size={14} aria-hidden /></button>} />
}
