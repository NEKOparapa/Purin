export type HistoryView =
  | 'conversation' | 'notification' | 'perception' | 'chat'
  | 'perceptionagent' | 'memoryagent' | 'supportagent'

export type RecordType = 'sms' | 'call_log' | 'contacts' | 'notion' | 'recording_list' | 'document'
export interface ImportedRecord {
  id: string
  record_type: RecordType
  source_name: string
  batch_id: string
  occurred_at: string
  received_at: string
  title: string | null
  external_id: string | null
  status: 'pending' | 'filtered' | 'processing' | 'processed' | 'failed'
  attempts: number
  error: string | null
}
export interface RecordContent {
  text: string
  format: 'text' | 'json'
  offset: number
  next_offset: number | null
  total_chars: number
}

export interface ChatFileRef {
  id: string
  name: string
}

export interface HistoryFile extends ChatFileRef {
  content_type?: string
  occurred_at?: string
  window_title?: string
}

export interface RunTriggerInfo {
  bucket_score: number
  threshold: number
  is_continuation: boolean
}

export interface AgentRun {
  id: number
  channel: string
  status: 'running' | 'completed' | 'failed' | 'cancelled' | 'deferred'
  started_at: string
  finished_at: string | null
  error: string | null
  trigger?: RunTriggerInfo
}

export const runStatuses: Record<AgentRun['status'], string> = {
  running: '运行中',
  completed: '已完成',
  failed: '失败',
  cancelled: '已取消',
  deferred: '已推迟',
}

export interface SalienceInfo {
  points: number
  raw_points: number
  credited_points: number | null
  visual_points: number
  capped: boolean
  batch_caps: number[]
  urgent: boolean
  status: 'scored' | 'pending'
}

export interface HistoryItem {
  id: string
  occurred_at: string | null
  role: string
  source: string
  text: string
  files: HistoryFile[]
  run?: AgentRun
  run_id?: string
  run_triggered_at?: string
  assistant_text?: string
  tool_calls?: { id: string; name: string; arguments: Record<string, unknown> }[]
  tool_call_id?: string
  tool_name?: string
  summary?: {
    status: 'running' | 'completed' | 'failed' | 'cancelled'
    added?: number
    covered?: number
    used?: number | null
    limit?: number
    unit?: string
    retries?: number[]
    error?: string | null
  }
  is_error?: boolean
  raw?: Record<string, unknown>
  filter_result?: 'filtered' | 'partial' | 'kept' | 'pending' | 'unprojected'
  layer?: 'perception' | 'conversation' | 'notification'
  salience?: SalienceInfo
  members?: {
    id: string
    occurred_at: string
    device_id: string
    via: 'batch' | 'tool'
    text: string
    points: number | null
  }[]
  usage?: TimelineUsage
}

export interface HistoryPage {
  items: HistoryItem[]
  next_cursor: string | null
  latest_trigger_id?: number
  current_summary?: { text: string; covered: number; compactions: number } | null
}

export interface PerceptionRunActivities {
  raw: { id: string; device_id: string; occurred_at: string; text: string }[]
  formatted: string | null
  paragraph_breaks?: number[]
  partial: boolean
}

export interface ResultsPage<T> {
  items: T[]
  next_cursor: string | null
}

export interface PerceptionStages {
  dwell_threshold_seconds?: number
  audio_transcription?: 'pending' | 'retrying' | 'ready' | 'filtered' | null
  filter_reason?:
    | 'purin_app'
    | 'before_perception_trigger'
    | 'mobile_home'
    | 'mobile_zero_duration'
    | 'mobile_short_dwell'
    | 'location_nearby'
    | 'location_stale'
    | 'location_unresolved'
    | 'short_dwell'
    | 'audio_empty'
    | 'audio_ambient_noise'
    | null
  decisions: (
    | { kind: 'application' | 'title'; label: string; seconds: number; kept: boolean }
    | {
        kind: 'input'
        label: string
        kept: boolean
        action: 'kept' | 'normalized' | 'redacted' | 'empty' | 'too_long' | 'invalid_time'
      }
  )[]
  retained: unknown
  parts: {
    kind: 'observation' | 'visual'
    text: string
    tokens?: number
    points: number | null
    raw_points?: number
  }[]
}

export interface TimelineUsage {
  tokens: number
  tokenizer?: 'deepseek-v4'
  devices: string[]
  duration_seconds: number | null
}
