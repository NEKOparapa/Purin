import { ClipboardList, Cpu, FileText, Wrench } from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

export type GraphNode = 'runtime' | 'prompt' | 'blackboard' | 'model' | 'tools'
export type GraphActivity = 'idle' | 'running' | 'model' | 'tool' | 'unknown'

interface GraphProps {
  icon: LucideIcon
  name: string
  model: string
  promptTitle?: string
  promptSummary: string
  blackboardSummary?: string
  toolCount: number
  statusLabel: string
  activity: GraphActivity
  modelActive: boolean
  selected: GraphNode
  onSelect: (node: GraphNode) => void
}

const baseNodes = [
  { id: 'prompt', title: '系统提示词', icon: FileText },
  { id: 'blackboard', title: '共享黑板', icon: ClipboardList },
  { id: 'runtime', title: 'Agent', icon: null },
  { id: 'model', title: '模型', icon: Cpu },
  { id: 'tools', title: '工具', icon: Wrench },
] as const

// Each connector occupies the grid gap between the buttons. Portrait paths use
// the same node anchors after the two output nodes move underneath the runner.
function Connections({ portrait, hasBlackboard, modelActive, toolActive }: {
  portrait: boolean; hasBlackboard: boolean; modelActive: boolean; toolActive: boolean
}) {
  const inputs = hasBlackboard
    ? (portrait
      ? [
          'M25 0 V36 Q25 50 28 50 H47 Q50 50 50 64 V100',
          'M75 0 V36 Q75 50 72 50 H53 Q50 50 50 64 V100',
        ]
      : [
          'M0 25 H36 Q50 25 50 28 V47 Q50 50 64 50 H100',
          'M0 75 H36 Q50 75 50 72 V53 Q50 50 64 50 H100',
        ])
    : [portrait ? 'M50 0 V100' : 'M0 50 H100']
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
  blackboardSummary,
  toolCount,
  statusLabel,
  activity,
  modelActive,
  selected,
  onSelect,
}: GraphProps) {
  const hasBlackboard = blackboardSummary !== undefined
  const nodes = hasBlackboard ? baseNodes : baseNodes.filter(node => node.id !== 'blackboard')
  const summary: Record<GraphNode, string> = {
    runtime: statusLabel,
    prompt: promptSummary,
    blackboard: blackboardSummary ?? '',
    model: model || '未指定',
    tools: `${toolCount} 个工具`,
  }
  const running = activity === 'running' || activity === 'model' || activity === 'tool'
  const gridClass = hasBlackboard
    ? 'agent-graph-grid agent-graph-has-blackboard'
    : 'agent-graph-grid'
  return (
    <div className="agent-graph" role="group" aria-label={`${name}架构节点`}>
      <div className={gridClass}>
        <Connections portrait={false} hasBlackboard={hasBlackboard}
          modelActive={modelActive} toolActive={activity === 'tool'} />
        <Connections portrait hasBlackboard={hasBlackboard}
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
