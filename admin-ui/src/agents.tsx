import { useEffect, useMemo, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import {
  Activity, BookOpen, Boxes, ChevronRight, ClipboardList,
  Cpu, FileText, FolderOpen, GitBranch, HandHeart, Layers3, ListTodo, Radio, RefreshCw, Wrench,
} from 'lucide-react'
import { AgentGraph, type GraphNode } from './agent-graph'
import { RoleFlow } from './role-flow'
import { SupportFlow } from './support-flow'
import {
  useInspection,
  useAgentSnapshot,
  type Agent,
  type AgentBackground,
  type AgentEvent,
  type AgentPromptSection,
  type RequestSummary,
} from './agent-snapshot'

const roleIcons = { main: Layers3, perception: Radio, memory: BookOpen, support: HandHeart, subagent: GitBranch }
const phases = { idle: '空闲', running: '运行中', model: '请求模型', tool: '执行工具' }
const nodeLabels = { prompt: '系统提示词', blackboard: '当前动态', support_plan: '支援计划', model: '模型配置', tools: '工具清单', workspace: '工作目录' }
const nodeIcons = { prompt: FileText, blackboard: ClipboardList, support_plan: ListTodo, model: Cpu, tools: Wrench, workspace: FolderOpen }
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

function ToolList({
  agent,
  openNames,
  onToggle,
}: {
  agent: Agent
  openNames: Set<string>
  onToggle: (name: string) => void
}) {
  if (!agent.tools.length) return <p className="muted">当前没有注册工具。</p>
  return <div className="agent-tool-list">
    {agent.tools.map((tool, index) => {
      const isOpen = openNames.has(tool.name)
      const topLevelCount = isRecord(tool.parameters.properties)
        ? Object.keys(tool.parameters.properties).length : 0
      const requiredCount = Array.isArray(tool.parameters.required)
        ? tool.parameters.required.length : 0
      const strict = tool.parameters.additionalProperties === false
      const params = isOpen ? collectParams(tool.parameters) : []
      const fullDefinition = isOpen
        ? JSON.stringify(
            { name: tool.name, description: tool.description, parameters: tool.parameters },
            null,
            2,
          )
        : ''
      return <details className="agent-tool-card" key={tool.name} open={isOpen}>
        <summary
          className="agent-tool-header"
          onClick={event => {
            event.preventDefault()
            onToggle(tool.name)
          }}
        >
          <div className="agent-tool-title">
            <ChevronRight className="agent-tool-chevron" size={16} aria-hidden="true" />
            <span className="agent-tool-index">#{index + 1}</span>
            <code>{tool.name}</code>
            {!isOpen && tool.description && (
              <span className="agent-tool-preview">{tool.description}</span>
            )}
          </div>
          <div className="agent-tool-badges">
            <span className="agent-tool-badge">
              {topLevelCount ? `${topLevelCount} 参数（${requiredCount} 必填）` : '无参数'}
            </span>
            {strict && <span className="agent-tool-badge">严格校验</span>}
          </div>
        </summary>

        {isOpen && <div className="agent-tool-body">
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
        </div>}
      </details>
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

function FullPrompt({ text }: { text: string }) {
  return text
    ? <pre className="agent-prompt" aria-label="系统提示词全文">{text}</pre>
    : <p className="muted">此 Agent 没有系统提示词。</p>
}

function readableSection(section: AgentPromptSection) {
  if (section.id !== 'agent-character' && section.id !== 'about-user') return section.content
  try {
    return section.content.split('\n').map(line => {
      const file = JSON.parse(line)
      return `<!-- ${file.path} -->\n${file.content}`
    }).join('\n\n')
  } catch {
    // A byte-budget truncation can end inside a JSON record. Keep it verbatim.
    return section.content
  }
}

function PromptSections({
  assembled,
  sections,
  openIds,
  onToggle,
}: {
  assembled: string
  sections: AgentPromptSection[]
  openIds: Set<string>
  onToggle: (id: string) => void
}) {
  if (sections.length <= 1) {
    const single = sections[0]
    return <div className="agent-tool-section">
      {single?.source && <div className="agent-field-label">来源：{single.source}</div>}
      <FullPrompt text={single?.content || assembled} />
    </div>
  }

  return <div className="agent-tool-list">
    {sections.map((section, index) => {
      const isOpen = openIds.has(section.id)
      const chars = Array.from(section.content).length
      return <details className="agent-tool-card" key={section.id} open={isOpen}>
        <summary
          className="agent-tool-header"
          onClick={event => {
            event.preventDefault()
            onToggle(section.id)
          }}
        >
          <div className="agent-tool-title">
            <ChevronRight className="agent-tool-chevron" size={16} aria-hidden="true" />
            <span className="agent-tool-index">第 {index + 1} 部分</span>
            <strong className="agent-section-title">{section.title}</strong>
            <span className="agent-tool-preview">{section.source}</span>
          </div>
          <div className="agent-tool-badges">
            {section.budget && <span className="agent-tool-badge">预算 {section.budget}</span>}
            <span className="agent-tool-badge">{chars.toLocaleString('zh-CN')} 字符</span>
          </div>
        </summary>
        {isOpen && <div className="agent-tool-body">
          <div className="agent-field-label">来源：{section.source}</div>
          {section.content
            ? <pre className="agent-prompt">{readableSection(section)}</pre>
            : <p className="muted">（此部分当前为空）</p>}
        </div>}
      </details>
    })}
  </div>
}

function backgroundSummary(data: AgentBackground | null) {
  if (!data?.enabled) return '未启用'
  if (!data.injection_enabled) return '仅预览'
  if (!data.rendered) return '暂无内容'
  return data.chars.toLocaleString('zh-CN') + ' 字符' + (data.truncated ? ' · 已截断' : '')
}

function BackgroundPanel({ data, label }: { data: AgentBackground | null; label: string }) {
  if (!data?.enabled) return <p className="muted">当前没有可用的记忆目录。</p>
  const mode = !data.injection_enabled ? '仅预览，当前未启用注入'
    : data.rendered ? '每次运行时附在本轮输入前，不写入会话历史' : '已启用，正文为空时跳过'
  return <div className="agent-tool-section">
    <dl className="agent-fields">
      <div><dt>文件路径</dt><dd><a href={`/admin/memory?path=${encodeURIComponent(data.path)}`}>
        <code>{data.path}</code></a></dd></div>
      <div><dt>注入方式</dt><dd>{mode}</dd></div>
      {data.limit && <div><dt>正文上限</dt><dd>{data.limit.toLocaleString('zh-CN')} 字符
        {data.truncated && ' · 已截断，可点击文件路径查看全文'}</dd></div>}
      <div><dt>最后更新</dt><dd>{data.updated_at
        ? new Date(data.updated_at).toLocaleString('zh-CN') : '暂无记录'}</dd></div>
    </dl>
    <div className="agent-field-label">{label}预览（独立于历史请求）</div>
    {data.rendered
      ? <pre className="agent-prompt" aria-label={`${label}预览`}>{data.rendered}</pre>
      : <p className="muted">{label}暂无可注入的内容。</p>}
  </div>
}

function describeRequest(request: RequestSummary) {
  const scope = request.conversation ?? request.user ?? '未指定会话'
  const run = request.run_id ? ' · ' + request.run_id.slice(-8) : ''
  return `${new Date(request.at).toLocaleString('zh-CN')} · ${scope}${run} · 第 ${request.turn} 轮`
}

function previewQuery(room: string) {
  return room ? new URLSearchParams({ conversation: room }).toString() : 'preview'
}

function PreviewRoom({ conversations, room, onChange }: {
  conversations: string[]
  room: string
  onChange: (room: string) => void
}) {
  if (!conversations.length) return null
  return <select aria-label="预览会话" value={room} onChange={event => onChange(event.target.value)}>
    {conversations.map(id => <option key={id} value={id}>会话 · {id}</option>)}
  </select>
}

function PromptInspector({ preview, error, conversations, room, onChange }: {
  preview?: Agent
  error?: string
  conversations: string[]
  room: string
  onChange: (room: string) => void
}) {
  const [full, setFull] = useState(false)
  return <div className="agent-input">
    <div className="agent-input-controls" role="group" aria-label="提示词预览">
      <div className="agent-input-modes">
        <button type="button" aria-pressed={!full} onClick={() => setFull(false)}>拼接内容</button>
        <button type="button" aria-pressed={full} onClick={() => setFull(true)}>完整预览</button>
      </div>
      <PreviewRoom conversations={conversations} room={room} onChange={onChange} />
    </div>
    {preview
      ? <Inspector key={room} agent={preview} selected="prompt" fullPreview={full} />
      : <p className="card" role="status">{error ?? '正在读取…'}</p>}
  </div>
}

function ToolInspector({ agent, conversations, defaultConversation, revision }: {
  agent: Agent
  conversations: string[]
  defaultConversation: string | null
  revision: string
}) {
  const [mode, setMode] = useState<'request' | 'preview'>(agent.request ? 'request' : 'preview')
  const [room, setRoom] = useState(defaultConversation ?? '')
  const [pinned, setPinned] = useState('')
  const previewing = mode !== 'request'
  const query = mode === 'request' && pinned
    ? new URLSearchParams({ request_id: pinned }).toString()
    : previewing && (agent.request || room !== (defaultConversation ?? ''))
      ? previewQuery(room)
      : ''
  const result = useInspection(agent.id, query, previewing ? revision : '')
  const visible = query ? result?.data && { ...agent, ...result.data } : agent
  const expired = pinned && !agent.requests.some(r => r.id === pinned)
  return <div className="agent-input">
    <div className="agent-input-controls" role="group" aria-label="查看来源">
      <div className="agent-input-modes">
        <button type="button" aria-pressed={mode === 'request'} disabled={!agent.request}
          onClick={() => setMode('request')}>实际请求</button>
        <button type="button" aria-pressed={mode === 'preview'}
          onClick={() => setMode('preview')}>实时预览</button>
      </div>
      {mode === 'request' && <select aria-label="选择模型请求" value={pinned}
        onChange={event => setPinned(event.target.value)}>
        <option value="">跟随最新请求</option>
        {expired && <option value={pinned}>已移出最近请求</option>}
        {agent.requests.map(r => <option key={r.id} value={r.id}>{describeRequest(r)}</option>)}
      </select>}
      {previewing && <PreviewRoom conversations={conversations}
        room={room || defaultConversation || ''} onChange={setRoom} />}
    </div>
    {!visible
      ? <p className="card" role="status">{result?.error ?? '正在读取…'}</p>
      : <Inspector key={(previewing ? 'preview' : 'request') + query}
          agent={visible} selected="tools" />}
  </div>
}

function Inspector({ agent, selected, fullPreview = false }: {
  agent: Agent
  selected: Exclude<GraphNode, 'runtime'>
  fullPreview?: boolean
}) {
  const Icon = nodeIcons[selected]
  const background = selected === 'blackboard' || selected === 'support_plan' ? agent[selected] : undefined
  const sections = agent.prompt_sections ?? []
  const assembled = agent.assembled_prompt ?? agent.system_prompt
  const showParts = selected === 'prompt' && !fullPreview && sections.length > 1
  const [openTools, setOpenTools] = useState<Set<string>>(() => new Set())
  const [openPrompts, setOpenPrompts] = useState<Set<string>>(
    () => new Set(sections.map(s => s.id)),
  )
  const allToolsOpen = agent.tools.length > 0 && agent.tools.every(t => openTools.has(t.name))
  const allPromptIds = sections.map(s => s.id)
  const anyPromptOpen = allPromptIds.some(id => openPrompts.has(id))
  const headingLabel = selected === 'prompt' && agent.kind === 'support'
    ? '提示词与启动拼接'
    : nodeLabels[selected]

  function toggleSet(setter: React.Dispatch<React.SetStateAction<Set<string>>>, key: string) {
    setter(prev => {
      const next = new Set(prev)
      if (next.has(key)) next.delete(key)
      else next.add(key)
      return next
    })
  }

  return <section id="agent-inspector" className="card agent-inspector" aria-labelledby="inspector-title">
    <div className="agent-inspector-heading">
      <div className="agent-panel-title"><Icon size={19} aria-hidden="true" />
        <h2 id="inspector-title">{headingLabel}</h2>
        {showParts && (
          <span className="agent-count">{sections.length} 部分</span>
        )}
        {fullPreview && <span className="agent-count">{Array.from(assembled).length.toLocaleString('zh-CN')} 字符</span>}
        {selected === 'tools' && <span className="agent-count">{agent.tools.length}</span>}
        {background?.enabled && <span className="agent-count">
          {background.chars.toLocaleString('zh-CN')} 字符
        </span>}
      </div>
      {selected === 'tools' && agent.tools.length > 0 && (
        <button
          type="button"
          className="button secondary compact"
          onClick={() => setOpenTools(allToolsOpen ? new Set() : new Set(agent.tools.map(t => t.name)))}
        >
          {allToolsOpen ? '全部折叠' : '全部展开'}
        </button>
      )}
      {showParts && (
        <button
          type="button"
          className="button secondary compact"
          onClick={() => setOpenPrompts(anyPromptOpen ? new Set() : new Set(allPromptIds))}
        >
          {anyPromptOpen ? '全部折叠' : '全部展开'}
        </button>
      )}
    </div>
    {(selected === 'prompt' || selected === 'tools') && <div className="agent-source">
      {selected === 'tools' && agent.request ? <>
        <p><strong>{describeRequest(agent.request)}</strong></p>
        <p>运行 ID · <code>{agent.request.run_id ?? '未知'}</code></p>
        <p>每个角色仅保留本次服务启动以来最近 8 次请求。{agent.source}</p>
      </> : <>
        <p>按当前配置预览，实际内容可能受任务和上下文预算影响。{agent.source}</p>
        {agent.kind === 'main' && selected === 'prompt' &&
          <p>当前动态和支援计划随本轮输入提供。可在架构图的对应节点查看最新内容。</p>}
        {agent.kind === 'memory' && selected === 'prompt' &&
          <p>整理会话、导入资料和定时复盘共用这份提示词。记忆文件规范单独列出，已有记忆、近期审计日志和本批资料随任务提供。</p>}
        {agent.kind === 'perception' && selected === 'prompt' &&
          <p>系统提示词包含日常记录索引。当前动态和今日记录全文随本批活动单独提供。</p>}
        {agent.kind === 'support' && selected === 'prompt' &&
          <p>启动资料包含用户档案、活跃笔记概览、唤醒原因、支援计划和「为你」最近事项。其他支援文件只列目录，按需读取。允许感知时还会提供当前动态。</p>}
      </>}
    </div>}
    {selected === 'support_plan' && <p className="agent-source">
      支援 Agent 在这里记录目标和下一步。主 Agent 按需核实进度，其他支援文件不自动注入。
    </p>}
    {selected === 'blackboard' && <p className="agent-source">
      由感知 Agent 持续刷新，供主 Agent 理解用户当下处境与指代背景。
    </p>}
    <div className={selected === 'tools' ? 'agent-tool-browser' : undefined} key={agent.id + selected}>
      {fullPreview && <FullPrompt text={assembled} />}
      {selected === 'prompt' && !fullPreview && (
        <PromptSections
          assembled={assembled}
          sections={sections}
          openIds={openPrompts}
          onToggle={id => toggleSet(setOpenPrompts, id)}
        />
      )}
      {background !== undefined && <BackgroundPanel data={background} label={headingLabel} />}
      {selected === 'tools' && (
        <ToolList
          agent={agent}
          openNames={openTools}
          onToggle={name => toggleSet(setOpenTools, name)}
        />
      )}
      {selected === 'workspace' && <dl className="agent-fields">
        <div><dt>默认路径</dt><dd><code style={{ overflowWrap: 'anywhere' }}>{agent.working_directory}</code></dd></div>
        <div><dt>使用角色</dt><dd>{agent.kind === 'support'
          ? '支援 Agent 单独使用，支援计划仍保存在记忆库。'
          : '主 Agent 与同账号的动态、预设子 Agent 共用。'}</dd></div>
        <div><dt>使用方式</dt><dd>子目录自行组织。可在已有工具和授权范围内使用其他路径。</dd></div>
      </dl>}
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
    case 'summary_start': return '生成上下文摘要'
    case 'summary_end': return event.status === 'error' ? '摘要生成失败'
      : event.status === 'cancelled' ? '摘要生成已取消' : '摘要生成完成'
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

const mainRelations = {
  memory: '长期记忆', perception: '日常记录', subagent: '任务委派', support: '支援计划',
}
const otherRelations = {
  memory: '记忆使用方', perception: '动态使用方', subagent: '任务来源', support: '计划与日程',
}

function Relations({ agent, agents, onVisit }: {
  agent: Agent
  agents: Agent[]
  onVisit: (id: string) => void
}) {
  const peers = agents.filter(peer => peer.enabled &&
    (agent.kind === 'main' ? peer.kind !== 'main' : peer.kind === 'main'))
  if (!peers.length) return null
  return <div className="agent-relations" role="group" aria-label="协作关系">
    {peers.map(peer => {
      const Icon = roleIcons[peer.kind]
      const label = agent.kind === 'main'
        ? peer.kind !== 'main' && mainRelations[peer.kind]
        : otherRelations[agent.kind]
      return <button type="button" key={peer.id} onClick={() => onVisit(peer.id)}>
        <Icon size={15} aria-hidden /><span>{label}</span><b>{peer.name}</b><ChevronRight size={14} aria-hidden />
      </button>
    })}
  </div>
}

function agentFromHash() {
  try {
    return decodeURIComponent(window.location.hash.slice(1))
  } catch {
    return ''
  }
}

function AgentBrowser({ config }: { config: DOMStringMap }) {
  const { snapshot, error, manualRevision, refresh } = useAgentSnapshot()
  const [selectedId, setSelectedId] = useState(agentFromHash)
  const [selectedNode, setSelectedNode] = useState<GraphNode>('runtime')
  const [promptRoom, setPromptRoom] = useState('')
  const workbench = useRef<HTMLDivElement>(null)
  const flowPanel = useRef<HTMLDivElement>(null)
  const detail = useRef<HTMLDivElement>(null)
  const agent = snapshot?.agents.find(item => item.id === selectedId) ?? snapshot?.agents[0]
  // Runtime snapshots can carry a previous model request. Read the current configuration
  // once per selected role and conversation, independently of the activity poll.
  const room = snapshot?.conversations.includes(promptRoom) ? promptRoom : snapshot?.default_conversation ?? ''
  const query = (selectedNode === 'prompt' || selectedNode === 'workspace') && agent ? previewQuery(room) : ''
  const preview = useInspection(agent?.id ?? '', query, manualRevision)
  const promptAgent = query
    ? preview?.data && agent && { ...agent, ...preview.data }
    : agent?.request ? undefined : agent
  const prompt = promptAgent?.assembled_prompt ?? promptAgent?.system_prompt
  const sectionCount = promptAgent?.prompt_sections?.length ?? 0
  const promptSummary = useMemo(() => {
    if (prompt === undefined) return '按当前配置预览'
    if (!prompt) return '无提示词'
    const chars = Array.from(prompt).length.toLocaleString('zh-CN') + ' 字符'
    return sectionCount > 1 ? `${sectionCount} 部分 · ${chars}` : chars
  }, [prompt, sectionCount])
  const background = agent?.kind === 'main' ? {
    blackboard: backgroundSummary(agent.blackboard),
    support_plan: backgroundSummary(agent.support_plan),
  } : undefined
  const activeNode: GraphNode = (selectedNode === 'blackboard' || selectedNode === 'support_plan') && !background
    ? 'runtime' : selectedNode
  const stale = Boolean(error)
  useEffect(() => {
    function handleHash() {
      setSelectedId(agentFromHash())
      setSelectedNode('runtime')
    }
    window.addEventListener('hashchange', handleHash)
    return () => window.removeEventListener('hashchange', handleHash)
  }, [])

  function selectAgent(id: string) {
    if (id === agent?.id) return
    window.history.replaceState(null, '', '#' + encodeURIComponent(id))
    setSelectedId(id)
    setSelectedNode('runtime')
  }

  function reveal(panel: HTMLElement | null, focus = true) {
    if (!panel) return
    if (focus) panel.focus({ preventScroll: true })
    const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    panel.scrollIntoView({ behavior: reduceMotion ? 'instant' : 'smooth', block: 'start' })
  }

  function visitAgent(id: string) {
    selectAgent(id)
    reveal(flowPanel.current)
  }

  function inspect(node: GraphNode, jump = false) {
    setSelectedNode(node)
    const panel = detail.current
    if (jump || (panel && panel.getBoundingClientRect().top > window.innerHeight - 100)) {
      reveal(panel, jump)
    }
  }

  return <div className="agent-browser">
    <div className="agent-toolbar">
      <div className="agent-panel-title"><Boxes size={18} aria-hidden="true" /><h2>Agent 列表</h2>
        {snapshot && <span className="agent-count">{snapshot.agents.length}</span>}
      </div>
      <div className="agent-sync">
        {error ? <span className="agent-sync-error" role="status">{error}</span>
          : snapshot ? <span>运行状态每 2 秒刷新 · <Time at={snapshot.observed_at} /></span>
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
      <div className="agent-flow-panel" ref={flowPanel} tabIndex={-1}>
        {agent.kind === 'support'
          ? <SupportFlow config={config} active={!stale && agent.runtime.active_count > 0} />
          : <RoleFlow key={agent.id} agent={agent} agents={snapshot.agents} stale={stale}
              onInspect={node => inspect(node, true)} onStructure={() => reveal(workbench.current)}
              onAgent={visitAgent} />}
      </div>
      <div className="agent-workbench" ref={workbench} tabIndex={-1}>
        <section className="card agent-map" aria-labelledby="agent-map-title">
          <div className="agent-map-heading">
            <h2 id="agent-map-title">{agent.name} · 运行结构</h2>
            {agent.kind === 'support' && (
              <button
                type="button"
                className="button secondary compact"
                aria-pressed={activeNode === 'prompt'}
                onClick={() => inspect('prompt', true)}
              >
                <FileText size={14} aria-hidden="true" />预览启动拼接
              </button>
            )}
          </div>
          {agent.description && <p className="agent-description">{agent.description}</p>}
          <AgentGraph icon={roleIcons[agent.kind]} name={agent.name} model={agent.model}
            promptTitle={agent.kind === 'support' ? '提示词与启动拼接' : undefined}
            promptSummary={promptSummary}
            background={background}
            workingDirectory={promptAgent?.working_directory ?? agent.working_directory}
            toolCount={agent.tools.length} statusLabel={statusText(agent, stale)}
            activity={stale || !agent.enabled ? 'unknown' : agent.runtime.phase}
            modelActive={!stale && agent.enabled && agent.runtime.model_count > 0}
            selected={activeNode} onSelect={inspect} />
          <Relations agent={agent} agents={snapshot.agents} onVisit={visitAgent} />
        </section>
        <RuntimeStatus agent={agent} stale={stale} />
      </div>
      <div ref={detail} tabIndex={-1} id="agent-node-detail" className="agent-node-detail" key={agent.id}>
        {activeNode === 'runtime'
          ? <RecentActivity agent={agent} />
          : activeNode === 'prompt'
          ? <PromptInspector preview={promptAgent} error={preview?.error}
              conversations={snapshot.conversations} room={room} onChange={setPromptRoom} />
          : activeNode === 'workspace'
          ? <div className="agent-input">
              <PreviewRoom conversations={snapshot.conversations} room={room} onChange={setPromptRoom} />
              {promptAgent
                ? <Inspector agent={promptAgent} selected="workspace" />
                : <p className="card" role="status">{preview?.error ?? '正在读取…'}</p>}
            </div>
          : activeNode === 'tools'
          ? <ToolInspector agent={agent}
              conversations={snapshot.conversations} defaultConversation={snapshot.default_conversation}
              revision={snapshot.revision} />
          : <Inspector key={agent.id} agent={agent} selected={activeNode} />}
      </div>
    </>}
  </div>
}

const root = document.getElementById('agent-browser')
if (root) createRoot(root).render(<AgentBrowser config={root.dataset} />)
