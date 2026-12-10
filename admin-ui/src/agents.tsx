import { useMemo, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import {
  Activity, BookOpen, Boxes, ClipboardList,
  Cpu, FileText, GitBranch, Layers3, Radio, RefreshCw, Wrench,
} from 'lucide-react'
import { AgentGraph, type GraphNode } from './agent-graph'
import { useAgentSnapshot, type Agent, type AgentBlackboard, type AgentEvent } from './agent-snapshot'

const roleIcons = { main: Layers3, perception: Radio, memory: BookOpen, subagent: GitBranch }
const phases = { idle: '空闲', running: '运行中', model: '请求模型', tool: '执行工具' }
const nodeLabels = { prompt: '系统提示词', blackboard: '共享黑板', model: '模型配置', tools: '工具清单' }
const nodeIcons = { prompt: FileText, blackboard: ClipboardList, model: Cpu, tools: Wrench }
const timeFormat = new Intl.DateTimeFormat('zh-CN', {
  hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
})

type JsonRecord = Record<string, unknown>

interface ParamRow {
  path: string
  required: boolean
  typeLabel: string
  enumValues: string[]
  defaultText: string | null
  constraints: string[]
  description: string
}

function isRecord(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function resolveRef(node: JsonRecord, defs: JsonRecord): JsonRecord {
  const ref = node.$ref
  if (typeof ref === 'string' && ref.startsWith('#/$defs/')) {
    const target = defs[ref.slice('#/$defs/'.length)]
    if (isRecord(target)) return { ...target, ...node, $ref: undefined }
  }
  return node
}

function describeSchema(raw: JsonRecord, defs: JsonRecord): {
  typeLabel: string
  enumValues: string[]
  constraints: string[]
  resolved: JsonRecord
  itemObject: JsonRecord | null
} {
  const node = resolveRef(raw, defs)
  const enumValues: string[] = []
  const constraints: string[] = []
  let itemObject: JsonRecord | null = null

  const variants = Array.isArray(node.anyOf) ? node.anyOf
    : Array.isArray(node.oneOf) ? node.oneOf : null

  const types: string[] = []
  const inspectBranch = (branchRaw: unknown) => {
    if (!isRecord(branchRaw)) return
    const branch = resolveRef(branchRaw, defs)
    if (Array.isArray(branch.enum)) {
      for (const item of branch.enum) enumValues.push(JSON.stringify(item))
    } else if (branch.const !== undefined) {
      enumValues.push(JSON.stringify(branch.const))
    }
    const t = typeof branch.type === 'string' ? branch.type
      : Array.isArray(branch.type) ? branch.type.join(' | ') : ''
    if (t === 'array' && isRecord(branch.items)) {
      const itemInfo = describeSchema(branch.items, defs)
      types.push(`array<${itemInfo.typeLabel}>`)
      if (isRecord(itemInfo.resolved.properties)) itemObject = itemInfo.resolved
    } else if (t) {
      types.push(t)
    } else if (isRecord(branch.properties)) {
      types.push('object')
    }
    for (const [key, label] of [
      ['minLength', 'minLen'],
      ['maxLength', 'maxLen'],
      ['minimum', 'min'],
      ['maximum', 'max'],
      ['exclusiveMinimum', '>'],
      ['exclusiveMaximum', '<'],
      ['minItems', 'minItems'],
      ['maxItems', 'maxItems'],
      ['pattern', 'pattern'],
    ] as const) {
      if (branch[key] !== undefined) constraints.push(`${label}=${String(branch[key])}`)
    }
  }

  if (variants) {
    for (const v of variants) inspectBranch(v)
  } else {
    inspectBranch(node)
  }

  const uniqueTypes = Array.from(new Set(types))
  return {
    typeLabel: uniqueTypes.join(' | ') || (enumValues.length ? 'enum' : 'any'),
    enumValues: Array.from(new Set(enumValues)),
    constraints: Array.from(new Set(constraints)),
    resolved: node,
    itemObject,
  }
}

function collectParams(schema: JsonRecord): ParamRow[] {
  const defs = isRecord(schema.$defs) ? schema.$defs : {}
  const rows: ParamRow[] = []

  function walkObject(obj: JsonRecord, prefix: string, depth: number) {
    if (depth > 4) return
    const props = isRecord(obj.properties) ? obj.properties : null
    if (!props) return
    const requiredSet = new Set(
      Array.isArray(obj.required) ? obj.required.filter((x): x is string => typeof x === 'string') : [],
    )
    for (const [name, rawField] of Object.entries(props)) {
      if (!isRecord(rawField)) continue
      const info = describeSchema(rawField, defs)
      const path = prefix ? `${prefix}.${name}` : name
      const hasDefault = rawField.default !== undefined
      rows.push({
        path,
        required: requiredSet.has(name),
        typeLabel: info.typeLabel,
        enumValues: info.enumValues,
        defaultText: hasDefault ? JSON.stringify(rawField.default) : null,
        constraints: info.constraints,
        description: typeof rawField.description === 'string'
          ? rawField.description
          : typeof info.resolved.description === 'string' ? info.resolved.description : '',
      })
      if (isRecord(info.resolved.properties)) {
        walkObject(info.resolved, path, depth + 1)
      } else if (info.itemObject) {
        walkObject(info.itemObject, `${path}[]`, depth + 1)
      }
    }
  }

  walkObject(resolveRef(schema, defs), '', 0)
  return rows
}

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
  if (!agent.tools.length) return <p className="muted">当前没有注册工具。</p>
  return <div className="agent-tool-list">
    {agent.tools.map((tool, index) => {
      const params = collectParams(tool.parameters)
      const topLevelCount = isRecord(tool.parameters.properties)
        ? Object.keys(tool.parameters.properties).length : 0
      const requiredCount = Array.isArray(tool.parameters.required)
        ? tool.parameters.required.length : 0
      const strict = tool.parameters.additionalProperties === false
      const fullDefinition = JSON.stringify(
        { name: tool.name, description: tool.description, parameters: tool.parameters },
        null,
        2,
      )
      return <article className="agent-tool-card" key={tool.name}>
        <header className="agent-tool-header">
          <div className="agent-tool-title">
            <span className="agent-tool-index">#{index + 1}</span>
            <code>{tool.name}</code>
          </div>
          <div className="agent-tool-badges">
            <span className="agent-tool-badge">
              {topLevelCount ? `${topLevelCount} 个顶层参数（${requiredCount} 必填）` : '无参数'}
            </span>
            {strict && <span className="agent-tool-badge">严格参数校验</span>}
          </div>
        </header>

        <div className="agent-tool-section">
          <div className="agent-field-label">工具说明（Description）</div>
          <p className="agent-tool-desc">{tool.description || '（无说明）'}</p>
        </div>

        <div className="agent-tool-section">
          <div className="agent-field-label">参数结构明细</div>
          {params.length ? <div className="agent-param-table" role="list">
            {params.map(param => <div className="agent-param-row" role="listitem" key={param.path}>
              <div className="agent-param-head">
                <code className="agent-param-name">{param.path}</code>
                <span className={param.required ? 'agent-param-req is-required' : 'agent-param-req'}>
                  {param.required ? '必填' : '可选'}
                </span>
                <code className="agent-param-type">{param.typeLabel}</code>
                {param.defaultText !== null && <span className="agent-param-meta">
                  默认值: <code>{param.defaultText}</code>
                </span>}
                {param.constraints.map(item => <span className="agent-param-meta" key={item}>
                  <code>{item}</code>
                </span>)}
              </div>
              {param.enumValues.length > 0 && <div className="agent-param-enums">
                可选值：{param.enumValues.map(v => <code key={v}>{v}</code>)}
              </div>}
              {param.description && <p className="agent-param-desc">{param.description}</p>}
            </div>)}
          </div> : <p className="muted">此工具无对象属性字段（请结合下方完整 JSON Schema 查看）。</p>}
        </div>

        <div className="agent-tool-section">
          <div className="agent-field-label">完整工具定义（JSON）</div>
          <pre>{fullDefinition}</pre>
        </div>
      </article>
    })}
  </div>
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

function BlackboardPanel({ blackboard }: { blackboard: AgentBlackboard | null }) {
  if (!blackboard || !blackboard.enabled) {
    return <p className="muted">当前未启用记忆目录，主 Agent 未挂载共享黑板。</p>
  }
  return <div className="agent-tool-section">
    <dl className="agent-fields">
      <div><dt>黑板路径</dt><dd><code>{blackboard.path}</code></dd></div>
      <div><dt>注入方式</dt><dd>尾部瞬态背景（<code>tail_references</code>），每次请求动态读取最新内容，不固化进会话历史</dd></div>
      <div><dt>最后更新</dt><dd>{blackboard.updated_at
        ? new Date(blackboard.updated_at).toLocaleString('zh-CN') : '暂无记录'}</dd></div>
    </dl>
    <div className="agent-field-label" style={{ marginTop: '0.6rem' }}>实际注入主 Agent 的上下文内容</div>
    {blackboard.rendered
      ? <pre className="agent-prompt" aria-label="共享黑板全文">{blackboard.rendered}</pre>
      : <p className="muted">当前共享黑板为空，待感知 Agent 写入后将自动在主会话尾部注入。</p>}
  </div>
}

function Inspector({ agent, selected }: { agent: Agent; selected: Exclude<GraphNode, 'runtime'> }) {
  const Icon = nodeIcons[selected]
  const bbChars = agent.blackboard?.chars ?? 0
  return <section id="agent-inspector" className="card agent-inspector" aria-labelledby="inspector-title">
    <div className="agent-panel-title"><Icon size={19} aria-hidden="true" />
      <h2 id="inspector-title">{nodeLabels[selected]}</h2>
      {selected === 'tools' && <span className="agent-count">{agent.tools.length}</span>}
      {selected === 'blackboard' && agent.blackboard?.enabled && <span className="agent-count">
        {bbChars.toLocaleString('zh-CN')} 字符
      </span>}
    </div>
    {(selected === 'prompt' || selected === 'tools') && <p className="agent-source">{agent.source}</p>}
    {selected === 'blackboard' && <p className="agent-source">
      由感知 Agent 持续刷新，供主 Agent 理解用户当下处境与指代背景。
    </p>}
    <div className={selected === 'tools' ? 'agent-tool-browser' : undefined} key={agent.id + selected}>
      {selected === 'prompt' && (agent.system_prompt
        ? <pre className="agent-prompt" aria-label="系统提示词全文">{agent.system_prompt}</pre>
        : <p className="muted">此 Agent 没有系统提示词。</p>)}
      {selected === 'blackboard' && <BlackboardPanel blackboard={agent.blackboard} />}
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
  const blackboardSummary = useMemo(() => {
    if (agent?.kind !== 'main') return undefined
    if (!agent.blackboard?.enabled) return '未启用'
    return agent.blackboard.chars > 0
      ? agent.blackboard.chars.toLocaleString('zh-CN') + ' 字符'
      : '暂无内容'
  }, [agent])
  const activeNode: GraphNode = selectedNode === 'blackboard' && agent?.kind !== 'main'
    ? 'runtime' : selectedNode
  const stale = Boolean(error)
  const related = snapshot?.agents.filter(item =>
    (agent?.kind === 'main' && item.kind === 'subagent') ||
    (agent?.kind === 'subagent' && item.kind === 'main'),
  )
  const perceptionPeer = agent?.kind === 'main'
    ? snapshot?.agents.find(item => item.kind === 'perception' && item.enabled)
    : agent?.kind === 'perception'
      ? snapshot?.agents.find(item => item.kind === 'main')
      : undefined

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
            blackboardSummary={blackboardSummary}
            toolCount={agent.tools.length} statusLabel={statusText(agent, stale)}
            activity={stale || !agent.enabled ? 'unknown' : agent.runtime.phase}
            modelActive={!stale && agent.enabled && agent.runtime.model_count > 0}
            selected={activeNode} onSelect={inspect} />
          {((related && related.length > 0) || perceptionPeer) && <div className="agent-relations">
            {perceptionPeer && <>
              <ClipboardList size={14} aria-hidden="true" />
              <span>{agent.kind === 'main' ? '共享黑板来自' : '写入共享黑板供'}</span>
              <button type="button" onClick={() => selectAgent(perceptionPeer.id)}>
                {perceptionPeer.name}
              </button>
            </>}
            {related && related.length > 0 && <>
              <GitBranch size={14} aria-hidden="true" />
              <span>{agent.kind === 'main' ? '可委派给' : '接受委派自'}</span>
              {related.map(item => <button type="button" key={item.id} onClick={() => selectAgent(item.id)}>
                {item.name}
              </button>)}
            </>}
          </div>}
        </section>
        <RuntimeStatus agent={agent} stale={stale} />
      </div>
      <div ref={detail} id="agent-node-detail" className="agent-node-detail" key={agent.id}>
        {activeNode === 'runtime'
          ? <RecentActivity agent={agent} />
          : <Inspector agent={agent} selected={activeNode} />}
      </div>
    </>}
  </div>
}

const root = document.getElementById('agent-browser')
if (root) createRoot(root).render(<AgentBrowser />)
