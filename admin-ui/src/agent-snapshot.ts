import { useEffect, useRef, useState } from 'react'

export type AgentKind = 'main' | 'memory' | 'perception' | 'subagent'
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

export interface AgentBlackboard {
  enabled: boolean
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
  assembled_prompt: string
  prompt_sections: AgentPromptSection[]
  tools: { name: string; description: string; parameters: Record<string, unknown> }[]
  source: string
  blackboard: AgentBlackboard | null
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
  observed_at: string
  revision: string
}

interface Activity extends Omit<Snapshot, 'agents'> {
  agents: Pick<Agent, 'id' | 'runtime'>[]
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

  return { snapshot, error, refresh: () => setRevision(n => n + 1) }
}
