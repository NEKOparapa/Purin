import { ClipboardList, Cpu, FileText, FolderOpen, ListTodo, Wrench } from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

export type GraphNode = 'runtime' | 'prompt' | 'blackboard' | 'support_plan' | 'model' | 'tools' | 'workspace'
export type GraphActivity = 'idle' | 'running' | 'model' | 'tool' | 'unknown'

interface GraphProps {
  icon: LucideIcon
  name: string
  model: string
  promptTitle?: string
  promptSummary: string
  background?: { blackboard: string; support_plan: string }
  workingDirectory: string | null
  toolCount: number
  statusLabel: string
  activity: GraphActivity
  modelActive: boolean
  selected: GraphNode
  onSelect: (node: GraphNode) => void
}

const baseNodes = [
  { id: 'prompt', title: '系统提示词', icon: FileText },
  { id: 'blackboard', title: '当前动态', icon: ClipboardList },
  { id: 'support_plan', title: '支援计划', icon: ListTodo },
  { id: 'runtime', title: 'Agent', icon: null },
  { id: 'model', title: '模型', icon: Cpu },
  { id: 'tools', title: '工具', icon: Wrench },
  { id: 'workspace', title: '工作目录', icon: FolderOpen },
] as const

// Each connector occupies the grid gap between the buttons. Portrait paths use
// the same node anchors after the output nodes move underneath the runner.
function Connections({ portrait, hasBackground, hasWorkspace, modelActive, toolActive }: {
  portrait: boolean; hasBackground: boolean; hasWorkspace: boolean; modelActive: boolean; toolActive: boolean
}) {
  const direct = portrait ? 'M50 0 V100' : 'M0 50 H100'
  const inputs = hasBackground
    ? (portrait
      ? [direct, 'M16.67 0 V35 Q16.67 50 20 50 H50', 'M83.33 0 V35 Q83.33 50 80 50 H50']
      : [direct, 'M0 16.67 H35 Q50 16.67 50 20 V50', 'M0 83.33 H35 Q50 83.33 50 80 V50'])
    : [direct]
  const first = hasWorkspace ? 16.67 : 25
  const last = 100 - first
  const model = portrait
    ? `M50 0 V36 Q50 50 47 50 H${first + 3} Q${first} 50 ${first} 64 V100`
    : `M0 50 H36 Q50 50 50 47 V${first + 3} Q50 ${first} 64 ${first} H100`
  const bottom = portrait
    ? `M50 0 V36 Q50 50 53 50 H${last - 3} Q${last} 50 ${last} 64 V100`
    : `M0 50 H36 Q50 50 50 53 V${last - 3} Q50 ${last} 64 ${last} H100`
  const tools = hasWorkspace ? direct : bottom
  const layout = portrait ? 'portrait' : 'landscape'
  return (
    <>
      <svg className={`agent-wire agent-wire-input agent-wire-${layout}`}
        viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true" focusable="false">
        {inputs.map(d => <path key={d} d={d} />)}
      </svg>
      <svg className={`agent-wire agent-wire-output agent-wire-${layout}`}
        viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true" focusable="false">
        <path d={model} />
        <path d={tools} />
        {hasWorkspace && <path d={bottom} />}
        {modelActive && <path className="agent-wire-active" d={model} />}
        {toolActive && <path className="agent-wire-active" d={tools} />}
      </svg>
    </>
  )
}

export function AgentGraph({
  icon: RoleIcon,
  name,
  model,
  promptTitle,
  promptSummary,
  background,
  workingDirectory,
  toolCount,
  statusLabel,
  activity,
  modelActive,
  selected,
  onSelect,
}: GraphProps) {
  const hasBackground = Boolean(background)
  const hasWorkspace = Boolean(workingDirectory)
  const nodes = baseNodes.filter(({ id }) => {
    if (id === 'workspace') return hasWorkspace
    if (id === 'blackboard' || id === 'support_plan') return hasBackground
    return true
  })
  const summary: Record<GraphNode, string> = {
    runtime: statusLabel,
    prompt: promptSummary,
    blackboard: background?.blackboard ?? '',
    support_plan: background?.support_plan ?? '',
    model: model || '未指定',
    workspace: workingDirectory?.split(/[\\/]/).slice(-2).join('/') ?? '',
    tools: `${toolCount} 个工具`,
  }
  const running = activity === 'running' || activity === 'model' || activity === 'tool'
  const gridClass = ['agent-graph-grid', hasBackground && 'agent-graph-has-context',
    hasWorkspace && 'agent-graph-has-workspace'].filter(Boolean).join(' ')
  return (
    <div className="agent-graph" role="group" aria-label={`${name}架构节点`}>
      <div className={gridClass}>
        <Connections portrait={false} hasBackground={hasBackground} hasWorkspace={hasWorkspace}
          modelActive={modelActive} toolActive={activity === 'tool'} />
        <Connections portrait hasBackground={hasBackground} hasWorkspace={hasWorkspace}
          modelActive={modelActive} toolActive={activity === 'tool'} />
        {nodes.map(({ id, title, icon }) => {
          const Icon = icon ?? RoleIcon
          const label = id === 'runtime' ? name : (id === 'prompt' && promptTitle ? promptTitle : title)
          const active = (id === 'runtime' && running) || (id === 'model' && modelActive)
            || (id === 'tools' && activity === 'tool')
          return (
            <button key={id} type="button" className={`agent-node agent-node-${id}`}
              aria-pressed={selected === id} aria-controls="agent-node-detail" data-active={active || undefined}
              aria-label={`${label}，${summary[id]}`}
              title={summary[id]} onClick={() => onSelect(id)}>
              <span className="agent-node-icon"><Icon size={18} strokeWidth={1.7} aria-hidden /></span>
              <span className="agent-node-copy">
                <strong>{label}</strong>
                <span className="agent-node-summary">{summary[id]}</span>
              </span>
            </button>
          )
        })}
      </div>
    </div>
  )
}
