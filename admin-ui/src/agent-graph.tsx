import { ClipboardList, Cpu, FileText, ListTodo, Wrench } from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

export type GraphNode = 'runtime' | 'prompt' | 'blackboard' | 'support_plan' | 'model' | 'tools'
export type GraphActivity = 'idle' | 'running' | 'model' | 'tool' | 'unknown'

interface GraphProps {
  icon: LucideIcon
  name: string
  model: string
  promptTitle?: string
  promptSummary: string
  background?: { blackboard: string; support_plan: string }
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
] as const

// Each connector occupies the grid gap between the buttons. Portrait paths use
// the same node anchors after the two output nodes move underneath the runner.
function Connections({ portrait, hasBackground, modelActive, toolActive }: {
  portrait: boolean; hasBackground: boolean; modelActive: boolean; toolActive: boolean
}) {
  const direct = portrait ? 'M50 0 V100' : 'M0 50 H100'
  const inputs = hasBackground
    ? (portrait
      ? [direct, 'M16.67 0 V35 Q16.67 50 20 50 H50', 'M83.33 0 V35 Q83.33 50 80 50 H50']
      : [direct, 'M0 16.67 H35 Q50 16.67 50 20 V50', 'M0 83.33 H35 Q50 83.33 50 80 V50'])
    : [direct]
  const model = portrait
    ? 'M50 0 V36 Q50 50 47 50 H28 Q25 50 25 64 V100'
    : 'M0 50 H36 Q50 50 50 47 V28 Q50 25 64 25 H100'
  const tools = portrait
    ? 'M50 0 V36 Q50 50 53 50 H72 Q75 50 75 64 V100'
    : 'M0 50 H36 Q50 50 50 53 V72 Q50 75 64 75 H100'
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
  toolCount,
  statusLabel,
  activity,
  modelActive,
  selected,
  onSelect,
}: GraphProps) {
  const hasBackground = Boolean(background)
  const nodes = hasBackground ? baseNodes : baseNodes.filter(node =>
    node.id !== 'blackboard' && node.id !== 'support_plan')
  const summary: Record<GraphNode, string> = {
    runtime: statusLabel,
    prompt: promptSummary,
    blackboard: background?.blackboard ?? '',
    support_plan: background?.support_plan ?? '',
    model: model || '未指定',
    tools: `${toolCount} 个工具`,
  }
  const running = activity === 'running' || activity === 'model' || activity === 'tool'
  const gridClass = hasBackground
    ? 'agent-graph-grid agent-graph-has-context'
    : 'agent-graph-grid'
  return (
    <div className="agent-graph" role="group" aria-label={`${name}架构节点`}>
      <div className={gridClass}>
        <Connections portrait={false} hasBackground={hasBackground}
          modelActive={modelActive} toolActive={activity === 'tool'} />
        <Connections portrait hasBackground={hasBackground}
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
