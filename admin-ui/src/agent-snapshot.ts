import { useEffect, useRef, useState } from 'react'

export type AgentKind = 'main' | 'memory' | 'support' | 'perception' | 'subagent'
export type Phase = 'idle' | 'running' | 'model' | 'tool'

export interface AgentEvent {
  id: number
  at: string
  type: string
  tool: string | null
  turn: number | null
  status: string | null
  prompt_chars?: number | null
}

export interface AgentBackground {
  enabled: boolean
  injection_enabled: boolean
  truncated: boolean
  limit: number | null
  path: string
  updated_at: string | null
  chars: number
  body: string
  rendered: string
}

export interface AgentPromptSection {
  id: string
  title: string
  source: string
  budget: string | null
  content: string
}

export interface RequestSummary {
  id: string
  at: string
  run_id: string | null
  conversation: string | null
  user: string | null
  turn: number
}

export interface Agent {
  id: string
  name: string
  kind: AgentKind
  description: string
  enabled: boolean
  model: string
  model_api: string
  model_source: string
  system_prompt: string
  configured_prompt: string
  request: RequestSummary | null
  requests: RequestSummary[]
  working_directory: string | null
  assembled_prompt: string
  prompt_sections: AgentPromptSection[]
  tools: { name: string; description: string; parameters: Record<string, unknown> }[]
  source: string
  blackboard: AgentBackground | null
  support_plan: AgentBackground | null
  runtime: {
    active_count: number
    model_count: number
    phase: Phase
    active_tools: string[]
    last_event_at: string | null
    events: AgentEvent[]
  }
}

interface Snapshot {
  agents: Agent[]
  conversations: string[]
  default_conversation: string | null
  observed_at: string
  revision: string
}

interface Activity extends Pick<Snapshot, 'observed_at' | 'revision'> {
  agents: Pick<Agent, 'id' | 'runtime'>[]
}

type Inspection = Pick<Agent, 'working_directory' | 'system_prompt' | 'assembled_prompt' | 'prompt_sections' |
  'tools' | 'source' | 'request'>

export function useInspection(role: string, query: string, revision: string) {
  const [result, setResult] = useState<{key: string; data?: Inspection; error?: string}>()
  const key = role + '?' + query
  useEffect(() => {
    if (!query) {
      setResult(undefined)
      return
    }
    const controller = new AbortController()
    const timeout = window.setTimeout(() => controller.abort(), 15000)
    let disposed = false
    const params = query === 'preview' ? '' : '&' + query
    read<Inspection>('inspect?role=' + encodeURIComponent(role) + params, controller.signal)
      .then(data => { if (!disposed) setResult({ key, data }) })
      .catch(() => {
        if (!disposed) setResult({ key, error: '无法读取所选内容，快照可能已过期，请重新选择。' })
      })
      .finally(() => window.clearTimeout(timeout))
    return () => {
      disposed = true
      window.clearTimeout(timeout)
      controller.abort()
    }
  }, [role, query, key, revision])
  return result?.key === key ? result : undefined
}

async function read<T>(resource: string, signal: AbortSignal): Promise<T> {
  const response = await fetch('/admin/agents/' + resource, { signal, cache: 'no-store' })
  if (response.redirected && new URL(response.url).pathname === '/admin/login') {
    window.location.assign('/admin/login')
    throw new Error('登录已过期')
  }
  if (!response.ok) throw new Error()
  return response.json()
}

export function useAgentSnapshot() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null)
  const [error, setError] = useState('')
  const [revision, setRevision] = useState(0)
  const latest = useRef<Snapshot | null>(null)

  useEffect(() => {
    let timer: number | undefined
    let current: AbortController | undefined
    let disposed = false

    async function poll() {
      if (document.hidden || current || disposed) return
      const controller = new AbortController()
      current = controller
      const timeout = window.setTimeout(() => controller.abort(), 15000)
      try {
        const previous = latest.current
        const activity = previous ? await read<Activity>('activity', controller.signal) : null
        let next: Snapshot
        if (previous && activity && activity.revision === previous.revision) {
          const byId = new Map(activity.agents.map(agent => [agent.id, agent.runtime]))
          next = {
            ...previous,
            observed_at: activity.observed_at,
            agents: previous.agents.map(agent => ({
              ...agent, runtime: byId.get(agent.id) ?? agent.runtime,
            })),
          }
        } else {
          next = await read<Snapshot>('snapshot', controller.signal)
        }
        if (!disposed) {
          latest.current = next
          setSnapshot(next)
          setError('')
        }
      } catch {
        if (!disposed) setError('暂时无法读取 Agent 状态')
      } finally {
        window.clearTimeout(timeout)
        current = undefined
        if (!disposed && !document.hidden) timer = window.setTimeout(poll, 2000)
      }
    }

    function visibilityChanged() {
      window.clearTimeout(timer)
      if (!document.hidden) void poll()
    }

    void poll()
    document.addEventListener('visibilitychange', visibilityChanged)
    return () => {
      disposed = true
      current?.abort()
      window.clearTimeout(timer)
      document.removeEventListener('visibilitychange', visibilityChanged)
    }
  }, [revision])

  return { snapshot, error, manualRevision: String(revision), refresh: () => {
    latest.current = null
    setRevision(n => n + 1)
  } }
}
