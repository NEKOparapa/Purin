import { useMemo, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import {
  Activity, BookOpen, Boxes, ChevronRight,
  Cpu, FileText, GitBranch, Layers3, Radio, RefreshCw, Search, Wrench,
} from 'lucide-react'
import { AgentGraph, type GraphNode } from './agent-graph'
import { useAgentSnapshot, type Agent, type AgentEvent } from './agent-snapshot'

const roleIcons = { main: Layers3, perception: Radio, memory: BookOpen, subagent: GitBranch }
const phases = { idle: '空闲', running: '运行中', model: '请求模型', tool: '执行工具' }
const nodeLabels = { prompt: '系统提示词', model: '模型配置', tools: '工具清单' }
const nodeIcons = { prompt: FileText, model: Cpu, tools: Wrench }
const timeFormat = new Intl.DateTimeFormat('zh-CN', {
  hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
})

function Time({ at }: { at: string }) {
  const date = new Date(at)
  return <time dateTime={at} title={date.toLocaleString('zh-CN')}>{timeFormat.format(date)}</time>
}

function statusText(agent: Agent, stale: boolean) {
  if (!agent.enabled) return '未启用'
  return stale ? '状态待更新' : phases[agent.runtime.phase]
}

function Status({ agent, stale }: { agent: Agent; stale: boolean }) {
  const state = !agent.enabled ? 'disabled' : stale ? 'unknown' : agent.runtime.phase
  return <span className={'agent-status agent-status-' + state}>
    <i aria-hidden="true" />{statusText(agent, stale)}
  </span>
}

function ToolList({ agent }: { agent: Agent }) {
  const [filter, setFilter] = useState('')
  const query = filter.trim().toLowerCase()
  const tools = agent.tools.filter(tool =>
    (tool.name + ' ' + tool.description).toLowerCase().includes(query),
  )
  if (!agent.tools.length) return <p className="muted">当前没有注册工具。</p>
  return <>
    <label className="agent-tool-filter">
      <Search size={15} aria-hidden="true" />
      <input type="search" aria-label="筛选工具" placeholder="筛选工具名称或说明" value={filter}
        onChange={event => setFilter(event.target.value)} />
    </label>
    <div className="agent-tool-list">
      {tools.map(tool => <details key={tool.name}>
        <summary><code>{tool.name}</code><ChevronRight size={15} aria-hidden="true" /></summary>
        <p>{tool.description}</p>
        <div className="agent-field-label">参数定义</div>
        <pre>{JSON.stringify(tool.parameters, null, 2)}</pre>
      </details>)}
      {!tools.length && <p className="muted">没有匹配的工具。</p>}
    </div>
  </>
}

function RuntimeStatus({ agent, stale }: { agent: Agent; stale: boolean }) {
  return <section id="agent-runtime" className="card agent-runtime" aria-labelledby="runtime-title">
    <div className="agent-panel-title"><Activity size={19} aria-hidden="true" />
      <h2 id="runtime-title">运行状态</h2><Status agent={agent} stale={stale} />
    </div>
    <dl className="agent-fields">
      <div><dt>活跃运行数</dt><dd>{stale ? '待更新' : agent.runtime.active_count}</dd></div>
      <div><dt>模型请求中</dt><dd>{stale ? '待更新' : agent.runtime.model_count}</dd></div>
      <div><dt>正在执行的工具</dt><dd>{stale ? '待更新' : agent.runtime.active_tools.join('、') || '无'}</dd></div>
      <div><dt>最近活动</dt><dd>{agent.runtime.last_event_at
        ? new Date(agent.runtime.last_event_at).toLocaleString('zh-CN') : '暂无记录'}</dd></div>
    </dl>
  </section>
}

function Inspector({ agent, selected }: { agent: Agent; selected: Exclude<GraphNode, 'runtime'> }) {
  const Icon = nodeIcons[selected]
  return <section id="agent-inspector" className="card agent-inspector" aria-labelledby="inspector-title">
    <div className="agent-panel-title"><Icon size={19} aria-hidden="true" />
      <h2 id="inspector-title">{nodeLabels[selected]}</h2>
      {selected === 'tools' && <span className="agent-count">{agent.tools.length}</span>}
    </div>
    {(selected === 'prompt' || selected === 'tools') && <p className="agent-source">{agent.source}</p>}
    <div className={selected === 'tools' ? 'agent-tool-browser' : undefined} key={agent.id + selected}>
      {selected === 'prompt' && (agent.system_prompt
        ? <pre className="agent-prompt" aria-label="系统提示词全文">{agent.system_prompt}</pre>
        : <p className="muted">此 Agent 没有系统提示词。</p>)}
      {selected === 'tools' && <ToolList agent={agent} />}
      {selected === 'model' && <dl className="agent-fields">
        <div><dt>模型名称</dt><dd><code>{agent.model}</code></dd></div>
        <div><dt>接口类型</dt><dd>{agent.model_api === 'responses' ? 'Responses API' : 'Chat Completions API'}</dd></div>
        <div><dt>配置来源</dt><dd>{agent.model_source}</dd></div>
      </dl>}
    </div>
  </section>
}

function eventText(event: AgentEvent) {
  switch (event.type) {
    case 'agent_start': return '开始运行'
    case 'model_start': return '请求模型'
    case 'model_end': return event.status === 'error' ? '模型请求失败'
      : event.status === 'cancelled' ? '模型请求已取消' : '模型请求结束'
    case 'tool_start': return '开始调用工具'
    case 'tool_end': return event.status === 'error' ? '工具返回错误' : '工具调用结束'
    case 'turn_interrupted': return '本轮已中断'
    case 'agent_end': return event.status === 'error' ? '运行失败'
      : event.status === 'cancelled' ? '运行已取消' : '运行完成'
    default: return event.type
  }
}

function RecentActivity({ agent }: { agent: Agent }) {
  const events = agent.runtime.events
  return <section className="card agent-events" aria-labelledby="events-title">
    <div className="agent-events-heading">
      <div className="agent-panel-title"><Activity size={19} aria-hidden="true" />
        <h2 id="events-title">近期活动</h2>
      </div>
      <span className="muted">本次服务启动以来 · 跨会话</span>
    </div>
    {events.length ? <ol className="agent-event-list" aria-label="最近事件在前">
      {events.map(event => <li key={event.id} className={event.status === 'error' ? 'event-error' : ''}>
        <Time at={event.at} />
        <span className="agent-event-label"><i aria-hidden="true" />{eventText(event)}</span>
        {event.tool && <code>{event.tool}</code>}
        {event.turn != null && event.turn > 0 && <span className="agent-event-turn">第 {event.turn} 轮</span>}
      </li>)}
    </ol> : <p className="agent-empty-activity">{agent.enabled
      ? '暂无运行活动。'
      : '此 Agent 未启用。'}</p>}
  </section>
}

function AgentBrowser() {
  const { snapshot, error, refresh } = useAgentSnapshot()
  const [selectedId, setSelectedId] = useState('')
  const [selectedNode, setSelectedNode] = useState<GraphNode>('runtime')
  const detail = useRef<HTMLDivElement>(null)
  const agent = snapshot?.agents.find(item => item.id === selectedId) ?? snapshot?.agents[0]
  const prompt = agent?.system_prompt || ''
  const promptSummary = useMemo(() => prompt
    ? Array.from(prompt).length.toLocaleString('zh-CN') + ' 字符' : '无提示词', [prompt])
  const stale = Boolean(error)
  const related = snapshot?.agents.filter(item =>
    (agent?.kind === 'main' && item.kind === 'subagent') ||
    (agent?.kind === 'subagent' && item.kind === 'main'),
  )

  function selectAgent(id: string) {
    if (id === agent?.id) return
    setSelectedId(id)
    setSelectedNode('runtime')
  }

  function inspect(node: GraphNode) {
    setSelectedNode(node)
    const panel = detail.current
    if (panel && window.matchMedia('(max-width: 40rem)').matches &&
        panel.getBoundingClientRect().top > window.innerHeight - 70) {
      const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches
      panel.scrollIntoView({ behavior: reduceMotion ? 'instant' : 'smooth', block: 'start' })
    }
  }

  return <div className="agent-browser">
    <div className="agent-toolbar">
      <div className="agent-panel-title"><Boxes size={18} aria-hidden="true" /><h2>Agent 列表</h2>
        {snapshot && <span className="agent-count">{snapshot.agents.length}</span>}
      </div>
      <div className="agent-sync">
        {error ? <span className="agent-sync-error" role="status">{error}</span>
          : snapshot ? <span>每 2 秒刷新 · <Time at={snapshot.observed_at} /></span>
          : <span role="status">正在读取…</span>}
        <button type="button" className="button secondary compact" onClick={refresh}>
          <RefreshCw size={14} aria-hidden="true" />刷新
        </button>
      </div>
    </div>
    {snapshot && !agent && <p className="card empty">暂无可查看的 Agent。</p>}
    {snapshot && agent && <>
      <div className="agent-roster" role="group" aria-label="选择 Agent">
        {snapshot.agents.map(item => {
          const Icon = roleIcons[item.kind]
          return <button className="agent-choice" key={item.id} aria-pressed={item.id === agent.id}
            onClick={() => selectAgent(item.id)}>
            <span className="agent-choice-icon"><Icon size={20} aria-hidden="true" /></span>
            <span className="agent-choice-body"><strong>{item.name}</strong><Status agent={item} stale={stale} /></span>
          </button>
        })}
      </div>
      <div className="agent-workbench">
        <section className="card agent-map" aria-labelledby="agent-map-title">
          <div className="agent-map-heading">
            <h2 id="agent-map-title">{agent.name}</h2>
          </div>
          {agent.description && <p className="agent-description">{agent.description}</p>}
          <AgentGraph name={agent.name} model={agent.model}
            promptSummary={promptSummary}
            toolCount={agent.tools.length} statusLabel={statusText(agent, stale)}
            activity={stale || !agent.enabled ? 'unknown' : agent.runtime.phase}
            modelActive={!stale && agent.enabled && agent.runtime.model_count > 0}
            selected={selectedNode} onSelect={inspect} />
          {related && related.length > 0 && <div className="agent-relations">
            <GitBranch size={14} aria-hidden="true" /><span>{agent.kind === 'main' ? '可委派给' : '接受委派自'}</span>
            {related.map(item => <button type="button" key={item.id} onClick={() => selectAgent(item.id)}>
              {item.name}
            </button>)}
          </div>}
        </section>
        <RuntimeStatus agent={agent} stale={stale} />
      </div>
      <div ref={detail} id="agent-node-detail" className="agent-node-detail" key={agent.id}>
        {selectedNode === 'runtime'
          ? <RecentActivity agent={agent} />
          : <Inspector agent={agent} selected={selectedNode} />}
      </div>
    </>}
  </div>
}

const root = document.getElementById('agent-browser')
if (root) createRoot(root).render(<AgentBrowser />)
