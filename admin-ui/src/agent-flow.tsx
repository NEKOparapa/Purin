import { useState, type ReactNode } from 'react'
import { ArrowDown, ArrowDownUp, ArrowRight, type LucideIcon } from 'lucide-react'

interface Item {
  id: string
  title: string
  detail: string
  inactive?: boolean
  action?: ReactNode
}
interface Step extends Item {
  icon: LucideIcon
  label: string
}
interface Peer extends Item {
  icon: LucideIcon
  direction: 'in' | 'both'
}
interface Loop extends Item {
  path: 'queue' | 'rules' | 'notes' | 'feedback'
}

// The middle step is always the current role. A fork has two independent
// destinations, while a linear flow can show inputs and return paths.
export type FlowLayout = { steps: [Step, Step, Step, Step, Step] } & (
  | { branch: [Step, Step] }
  | { peers: [Peer, Peer]; loops: Loop[] }
)

export function AgentFlow({ name, badge, link, layout, inactive = false, active = false, support = false }: {
  name: string
  badge: ReactNode
  link?: ReactNode
  layout: FlowLayout
  inactive?: boolean
  active?: boolean
  support?: boolean
}) {
  const [selected, select] = useState('')
  const { steps } = layout
  const branch = 'branch' in layout ? layout.branch : null
  const peers = 'peers' in layout ? layout.peers : []
  const loops = 'loops' in layout ? layout.loops : []
  const nodes = branch ? [...steps, ...branch] : steps
  const current = [...nodes, ...peers, ...loops].find(n => n.id === selected) ?? steps[2]
  const prefix = support ? 'support' : 'agent'
  const detailId = prefix + '-step-detail'
  function props(item: Item) {
    return {
      type: 'button' as const,
      onClick: () => select(item.id),
      'aria-pressed': current.id === item.id,
      'aria-controls': detailId,
      'data-inactive': inactive || item.inactive || undefined,
    }
  }
  return <section className={'card agent-flow' + (support ? ' support-flow' : '')}
    aria-labelledby={prefix + '-flow-title'}>
    <div className="sf-heading">
      <h2 id={prefix + '-flow-title'} title={name}>{name} 架构</h2>
      {badge}
      {link}
    </div>
    <div className="sf-map" role="group" aria-label={name + ' 流程，选择节点查看说明'}>
      <div className={branch ? 'sf-fork' : 'sf-diagram'}>
        {nodes.map((item, i) => {
          const Icon = item.icon
          const next = branch ? i === 0 || i === 1 || i === 3 || i === 5 : i < 4
          return <button key={item.id} {...props(item)} className={'sf-step sf-' + item.id}
              data-step={i} data-running={(i === 2 && active) || undefined}>
            <Icon size={21} aria-hidden />
            <b>{item.title}</b><span>{item.label}</span>
            {next && <i className="sf-line" aria-hidden />}
          </button>
        })}
        {branch && <div className="sf-junction" aria-hidden><i /><i /></div>}
        {peers.map(item => {
          const Icon = item.icon
          const Arrow = item.direction === 'both' ? ArrowDownUp : ArrowDown
          return <button key={item.id} {...props(item)} className={'sf-peer sf-' + item.id}>
            <Icon size={17} aria-hidden />{item.title}<Arrow size={16} className="sf-both" aria-hidden />
          </button>
        })}
        {loops.map(item => <button key={item.id} {...props(item)} data-path={item.path}
            className={'sf-loop sf-' + item.id}><span>{item.title}</span></button>)}
        {!branch && <div className="sf-key" aria-hidden>
          <span>处理流程</span><span>{support ? '反馈与调整' : '返回路径'}</span>
        </div>}
      </div>
    </div>
    <div id={detailId} aria-live="polite" className="sf-detail">
      <b>{current.title}</b><span>{current.detail}</span>{current.action}
    </div>
  </section>
}

export function FlowLink({ href, children }: { href: string; children: ReactNode }) {
  return <a href={href}>{children}<ArrowRight size={14} aria-hidden /></a>
}
