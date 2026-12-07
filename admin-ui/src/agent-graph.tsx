import { Bot, Cpu, FileText, Wrench } from 'lucide-react'
import type { LucideIcon } from 'lucide-react'

export type GraphNode = 'runtime' | 'prompt' | 'model' | 'tools'
export type GraphActivity = 'idle' | 'running' | 'model' | 'tool' | 'unknown'

interface GraphProps {
  name: string
  model: string
  promptSummary: string
  toolCount: number
  statusLabel: string
  activity: GraphActivity
  modelActive: boolean
  selected: GraphNode
  onSelect: (node: GraphNode) => void
}

const nodes: { id: GraphNode; title: string; icon: LucideIcon }[] = [
  { id: 'prompt', title: '系统提示词', icon: FileText },
  { id: 'runtime', title: 'Agent', icon: Bot },
  { id: 'model', title: '模型', icon: Cpu },
  { id: 'tools', title: '工具', icon: Wrench },
]

// Each connector occupies the grid gap between the buttons. Portrait paths use
// the same node anchors after the two output nodes move underneath the runner.
function Connections({ portrait, modelActive, toolActive }: {
  portrait: boolean; modelActive: boolean; toolActive: boolean
}) {
  const input = portrait ? 'M50 0 V100' : 'M0 50 H100'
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
        <path d={input} />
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
  name, model, promptSummary, toolCount, statusLabel, activity, modelActive, selected, onSelect,
}: GraphProps) {
  const summary: Record<GraphNode, string> = {
    runtime: statusLabel,
    prompt: promptSummary,
    model: model || '未指定',
    tools: `${toolCount} 个工具`,
  }
  const running = activity === 'running' || activity === 'model' || activity === 'tool'
  return (
    <div className="agent-graph" role="group" aria-label={`${name}架构节点`}>
      <div className="agent-graph-grid">
        <Connections portrait={false} modelActive={modelActive} toolActive={activity === 'tool'} />
        <Connections portrait modelActive={modelActive} toolActive={activity === 'tool'} />
        {nodes.map(({ id, title, icon: Icon }) => {
          const active = (id === 'runtime' && running) || (id === 'model' && modelActive)
            || (id === 'tools' && activity === 'tool')
          return (
            <button key={id} type="button" className={`agent-node agent-node-${id}`}
              aria-pressed={selected === id} aria-controls="agent-node-detail" data-active={active || undefined}
              aria-label={`${id === 'runtime' ? name : title}，${summary[id]}`}
              title={summary[id]} onClick={() => onSelect(id)}>
              <span className="agent-node-icon"><Icon size={18} strokeWidth={1.7} aria-hidden /></span>
              <span className="agent-node-copy">
                <strong>{id === 'runtime' ? name : title}</strong>
                <span className="agent-node-summary">{summary[id]}</span>
              </span>
            </button>
          )
        })}
      </div>
    </div>
  )
}
