import { bucketThreshold, currentConversation, perceptionRunActivities, perceptionStages } from './api'
import { useEffect, useState } from 'react'
import { ArrowUpRight, BrainCircuit, ChevronRight } from 'lucide-react'
import {
  runStatuses,
  type HistoryItem,
  type PerceptionRunActivities,
  type PerceptionStages,
  type SalienceInfo,
} from './types'
import { batchInputs, duration, formatVisitText, perceptionLabel, record, text } from './perception'
import { PerceptionRecord } from './perception-record'
import type { HistoryOrder } from './history-order'

const date = new Intl.DateTimeFormat('zh-CN', { dateStyle: 'medium' })
const clock = new Intl.DateTimeFormat('zh-CN', {
  timeStyle: 'medium',
  hour12: false,
})
const fullClock = new Intl.DateTimeFormat('zh-CN', {
  dateStyle: 'short',
  timeStyle: 'medium',
  hour12: false,
})

export const outcomes = {
  kept: '完整保留',
  partial: '部分内容已过滤',
  filtered: '整条过滤',
  pending: '处理中',
  unprojected: '未形成活动',
} as const

const inputOutcomes = {
  kept: '保留',
  normalized: '已整理空白字符',
  redacted: '已脱敏',
  empty: '空文本，已过滤',
  too_long: '超过 500 字，已过滤',
  invalid_time: '时间无效，已过滤',
}

function SalienceBadge({ salience }: { salience?: SalienceInfo }) {
  if (!salience) return null
  if (salience.points <= 0) {
    if (salience.status === 'pending') {
      return (
        <span className="trace-points" data-tone="pending" title="正在等待处理或积分桶扫描">
          待计分
        </span>
      )
    }
    if (salience.capped) {
      return (
        <span
          className="trace-points"
          data-tone="capped"
          title={`规则 +${salience.raw_points} 分，补传批次上限 ${salience.batch_caps.join('、')} 分，实际入桶 +0 分`}
        >
          +0 分（封顶）
        </span>
      )
    }
    return (
      <span className="trace-points" data-tone="zero" title="已过滤或未形成新活动，不计入积分桶">
        0 分
      </span>
    )
  }
  const tone = salience.urgent ? 'urgent' : salience.points >= 5 ? 'deep' : 'routine'
  const notes: string[] = []
  if (salience.urgent) notes.push('主动录音按高优积分入桶')
  if (salience.visual_points > 0) {
    const base = Math.max(0, salience.points - salience.visual_points)
    notes.push(`基础活动 +${base} 分 · 截图识别 +${salience.visual_points} 分`)
  }
  if (salience.capped) {
    notes.push(`规则 +${salience.raw_points} 分，补传批次上限 ${salience.batch_caps.join('、')} 分，实际入桶 +${salience.points} 分`)
  }
  if (salience.status === 'pending') notes.push('其余积分等待处理或积分桶扫描')
  return (
    <span className="trace-points" data-tone={tone} title={notes.join('；') || undefined}>
      +{salience.points} 分{salience.status === 'pending' && '（部分待计分）'}
    </span>
  )
}

function RuleResult({ data }: { data: PerceptionStages }) {
  if (data.filter_reason === 'before_perception_trigger')
    return <p>这条感知在上一次触发后补传，发生时间早于该次触发，已整条过滤（0 分）。</p>
  if (data.filter_reason === 'purin_app') return <p>Purin 自身活动固定整条过滤。</p>
  if (data.filter_reason === 'location_nearby') return <p>与上一有效位置相距不足 300 米，已过滤。</p>
  if (data.filter_reason === 'location_stale') return <p>采样早于上一有效位置，已过滤。</p>
  if (data.filter_reason === 'location_unresolved') return <p>Photon 未找到对应地点。</p>
  if (data.filter_reason === 'mobile_home') return <p>已过滤手机桌面启动器的停留记录。</p>
  if (data.filter_reason === 'mobile_zero_duration')
    return <p>手机上报的前台停留时长不足 1 秒，已整条过滤。</p>
  if (data.filter_reason === 'mobile_short_dwell')
    return <p>手机应用前台停留时间过短，已整条过滤。</p>
  if (data.filter_reason === 'audio_ambient_noise')
    return <p>环境音转写仅包含音乐标记、字幕等内容，已过滤（0 分）。</p>
  if (data.filter_reason === 'audio_empty')
    return <p>录音片段未识别到有效语音，已过滤（0 分）。</p>
  if (data.audio_transcription === 'pending') return <p className="stage-note">录音正在后台转写…</p>
  if (data.audio_transcription === 'retrying')
    return <p className="stage-note">录音转写暂时失败，正在等待重试…</p>
  if (!data.parts.length && data.filter_reason !== 'short_dwell')
    return <p className="stage-note">这次上报没有在本会话形成新的活动记录。</p>
  const threshold = data.dwell_threshold_seconds ?? 8
  const titles = data.decisions.flatMap((row) => (row.kind === 'title' ? [row] : []))
  const inputs = data.decisions.filter((row) => row.kind === 'input')
  return (
    <>
      {data.retained === null && <p>整次停留已过滤</p>}
      {titles.length > 0 && (
        <table className="rule-decisions">
          <thead>
            <tr>
              <th>工作对象</th>
              <th>停留</th>
              <th>结果</th>
            </tr>
          </thead>
          <tbody>
            {titles.map((row, index) => (
              <tr key={index} data-kept={row.kept}>
                <td>{row.label}</td>
                <td>{Math.trunc(row.seconds).toLocaleString('zh-CN')} 秒</td>
                <td>
                  {row.seconds > threshold
                    ? `保留（超过 ${threshold} 秒）`
                    : row.kept
                      ? '保留（有文本输入）'
                      : `过滤（${threshold} 秒及以内）`}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {inputs.length > 0 && (
        <ul aria-label="输入文本过滤结果">
          {inputs.map((row) => (
            <li key={row.label}>
              {row.label} · {inputOutcomes[row.action]}
            </li>
          ))}
        </ul>
      )}
      {data.retained !== null && (
        <details className="stage-disclosure">
          <summary>查看过滤后保留的字段</summary>
          <pre className="perception-json">{JSON.stringify(data.retained, null, 2)}</pre>
        </details>
      )}
    </>
  )
}

function Formatted({ data }: { data: PerceptionStages }) {
  const parts = data.parts.filter((part) => part.text)
  if (!parts.length)
    return (
      <p className="stage-note">
        {data.parts.length || data.filter_reason ? '整条记录已过滤。' : '暂无精简文本。'}
      </p>
    )
  return (
    <>
      {parts.map((part) => (
        <div key={part.kind} className="stage-section">
          <div className="stage-caption">
            <span>{part.kind === 'visual' ? '截图识别补充' : '精简文本'}</span>
            <small>
              {part.points === null ? '待计分' : `+${part.points} 分`}
              {part.tokens != null && ' · '}
              {part.tokens != null && `${part.tokens.toLocaleString('zh-CN')} tokens`}
            </small>
          </div>
          <pre className="stage-text">
            {part.kind === 'observation' ? formatVisitText(part.text) : part.text}
          </pre>
        </div>
      ))}
    </>
  )
}

function VisitDetails({
  item,
  revision,
}: {
  item: HistoryItem
  revision: number
}) {
  const [data, setData] = useState<PerceptionStages>()
  const [error, setError] = useState('')
  const [retry, setRetry] = useState(0)
  const id = item.id
  const pending = item.salience?.status === 'pending'
  useEffect(() => {
    let mounted = true
    let reading = false
    async function read() {
      if (reading) return
      reading = true
      try {
        const next = await perceptionStages(id)
        if (mounted) {
          setData(next)
          setError('')
        }
      } catch (e) {
        if (mounted)
          setError(e instanceof Error ? e.message.replace(/^.*?Error: /, '') : '读取失败。')
      } finally {
        reading = false
      }
    }
    void read()
    function refreshVisible() {
      if (document.visibilityState === 'visible') void read()
    }
    const timer = pending ? window.setInterval(refreshVisible, 5000) : undefined
    if (pending) window.addEventListener('focus', refreshVisible)
    return () => {
      mounted = false
      clearInterval(timer)
      window.removeEventListener('focus', refreshVisible)
    }
  }, [id, revision, retry, pending])
  return (
    <div className="perception-stage">
      <section>
        <h3>原始信息</h3>
        <PerceptionRecord item={item} />
      </section>
      {error && (
        <div role="alert" className="history-error">
          {error} <button onClick={() => setRetry((n) => n + 1)}>重试</button>
        </div>
      )}
      {!data && !error && <p role="status">正在读取处理记录…</p>}
      {data && (
        <>
          <section>
            <h3>过滤与转写处理</h3>
            <RuleResult data={data} />
          </section>
          <section>
            <h3>时间线文本与积分</h3>
            <Formatted data={data} />
          </section>
        </>
      )}
    </div>
  )
}

function RawActivityRow({ activity, points }: {
  activity: PerceptionRunActivities['raw'][number]
  points: number | null | undefined
}) {
  const stamp = new Date(activity.occurred_at)
  const tone = points == null ? 'pending' : points >= 100 ? 'urgent' : points >= 5 ? 'deep' : points > 0 ? 'routine' : 'zero'
  return (
    <li>
      <div className="merged-read-meta">
        <time dateTime={activity.occurred_at}>
          {Number.isFinite(+stamp) ? fullClock.format(stamp) : activity.occurred_at}
        </time>
        {activity.device_id && <span>设备 {activity.device_id}</span>}
        {points !== undefined && (
          <span className="trace-points" data-tone={tone}>
            {points === null ? '待计分' : `+${points} 分`}
          </span>
        )}
      </div>
      <pre className="raw-activity-text">{activity.text}</pre>
    </li>
  )
}

function formattedActivityText(text: string, paragraphBreaks?: number[]) {
  if (!paragraphBreaks?.length) return text
  const starts = new Set(paragraphBreaks)
  return text.split('\n').map((line, index) => {
    const source = index === 0 ? line : '\n' + line
    if (!starts.has(index)) return source
    return <span className="activity-paragraph-start" key={index}>{source}</span>
  })
}

function TriggerRunDetails({ item, revision }: { item: HistoryItem; revision: number }) {
  const run = item.run!
  const pointsById = new Map(batchInputs(item).map((member) => [member.id, member.points]))
  const batchCount = pointsById.size
  const [data, setData] = useState<PerceptionRunActivities>()
  const [error, setError] = useState('')
  const [retry, setRetry] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    setError('')
    setData(undefined)
    perceptionRunActivities(run.id, controller.signal).then(
      (next) => {
        if (!controller.signal.aborted) setData(next)
      },
      (cause) => {
        if (!controller.signal.aborted) setError(cause instanceof Error ? cause.message : '读取失败。')
      },
    )
    return () => controller.abort()
  }, [run.id, run.status, batchCount, revision, retry])
  const query = new URLSearchParams({ view: 'perceptionagent', run_id: String(run.id) })
  if (currentConversation) query.set('conversation', currentConversation)
  const agentRunsHref = `/admin/agent-runs?${query}`
  let emptyRaw = '本次运行在当前会话没有本批输入。'
  if (batchCount || data?.formatted) emptyRaw = '此运行缺少可查看的原始活动记录。'
  else if (run.status === 'running') emptyRaw = '正在读取并归纳本批感知活动…'
  const emptyFormatted = batchCount || data?.raw.length
    ? '无法还原这次运行的整理后活动文本。'
    : '暂无整理后的活动记录。'
  return (
    <div className="perception-stage trigger-run-stage">
      <div className="trigger-run-toolbar">
        <span>
          运行开始：{fullClock.format(new Date(run.started_at))}
          {run.finished_at && ` · 完成于 ${clock.format(new Date(run.finished_at))}`}
        </span>
        <a className="trace-run-link" href={agentRunsHref}>
          查看感知 Agent 完整运行 <ArrowUpRight size={13} aria-hidden />
        </a>
      </div>
      {run.error && (
        <p className="history-error" role="alert">
          {run.error}
        </p>
      )}
      {error && (
        <div className="history-error" role="alert">
          {error} <button onClick={() => setRetry((n) => n + 1)}>重试</button>
        </div>
      )}
      {!data && !error && <p className="stage-note" role="status">正在读取本批活动…</p>}
      {data?.partial && <p className="stage-note">本次运行涉及多个会话，仅显示当前会话可见的活动。</p>}
      {data && (
        <div className="run-activity-comparison">
          <section>
            <h3>原始活动记录</h3>
            {data.raw.length ? (
              <ol className="merged-reads" aria-label="原始活动记录">
                {data.raw.map((activity) => (
                  <RawActivityRow key={activity.id} activity={activity} points={pointsById.get(activity.id)} />
                ))}
              </ol>
            ) : (
              <p className="stage-note">{emptyRaw}</p>
            )}
          </section>
          <section>
            <h3>规则整理后的活动记录</h3>
            {data.formatted !== null ? (
              <pre className="stage-text">{formattedActivityText(data.formatted, data.paragraph_breaks)}</pre>
            ) : (
              <p className="stage-note">{emptyFormatted}</p>
            )}
          </section>
        </div>
      )}
    </div>
  )
}

function spanLabel(started: string, ended: string) {
  const s = new Date(started)
  const e = new Date(ended)
  if (!Number.isFinite(+s) || !Number.isFinite(+e)) return ''
  const sTime = clock.format(s)
  const eTime = clock.format(e)
  return sTime === eTime ? sTime : `${sTime}–${eTime}`
}

function timelineRow(item: HistoryItem) {
  if (item.run) {
    return {
      kind: 'trigger' as const,
      id: item.id,
      at: item.occurred_at || item.run.started_at,
      item,
    }
  }
  const info = perceptionLabel(item)
  const payload = record(item.raw?.payload)
  const value = record(payload.value)
  const stateKey = text(payload.state_key)
  const startedAt = text(value.started_at)
  const endedAt = text(value.ended_at) || item.occurred_at || ''
  return {
    kind: 'visit' as const,
    id: item.id,
    // Order by completion / occurrence instant so cumulative points align with bucket-100 triggers.
    at: item.occurred_at || endedAt || startedAt,
    span: startedAt && endedAt ? spanLabel(startedAt, endedAt) : '',
    title: info.title,
    stateKey,
    usage: item.usage,
    salience: item.salience,
    device: [text(value.device_platform), text(value.device_name) || text(item.raw?.device_id)]
      .filter(Boolean)
      .join(' '),
    duration: info.duration,
    status: item.filter_result ? outcomes[item.filter_result] : '',
    item,
  }
}

export function PerceptionBrowser({
  items,
  revision,
  order,
}: {
  items: HistoryItem[]
  revision: number
  order: HistoryOrder
}) {
  const [selected, setSelected] = useState<string | null>(null)
  // The API orders each trigger next to its source, including timestamp ties.
  const ordered = items.map(timelineRow)
  if (order === 'asc') ordered.reverse()

  return (
    <div className="perception-timeline">
      <div className="trace-heading">
        <h2>活动时间轴</h2>
        <small className="trace-legend">积分桶满 {bucketThreshold} 分自动触发感知 Agent 运行</small>
      </div>
      <ol className="trace-axis" aria-label="感知活动与积分桶触发时间轴">
        {ordered.map((row, i) => {
          const at = row.at ? new Date(row.at) : null
          const stamp = at && Number.isFinite(+at) ? at : null
          const day = stamp ? date.format(stamp) : '时间未记录'
          const previous = i && ordered[i - 1].at ? new Date(ordered[i - 1].at!) : null
          const previousDay =
            previous && Number.isFinite(+previous) ? date.format(previous) : '时间未记录'
          const open = selected === row.id

          if (row.kind === 'trigger') {
            const run = row.item.run!
            const trigger = run.trigger
            const batchCount = batchInputs(row.item).length
            const heading = trigger?.is_continuation
              ? `分页续跑感知 Agent · 运行 #${run.id}`
              : `积分桶满触发感知 Agent · 运行 #${run.id}`
            const scoreText = trigger
              ? `${trigger.bucket_score} / ${trigger.threshold} 分`
              : '满桶触发'
            const subtitle = batchCount > 0
              ? `消费 ${batchCount} 条感知活动`
              : run.status === 'running' ? '正在执行感知归纳' : '感知归纳运行'

            return (
              <li key={row.id} className="trace-trigger-item">
                {(i === 0 || day !== previousDay) && <h3 className="trace-day">{day}</h3>}
                <button
                  type="button"
                  className="trace-toggle trace-trigger-toggle"
                  aria-expanded={open}
                  aria-controls={open ? 'perception-detail-' + row.id : undefined}
                  onClick={() => setSelected(open ? null : row.id)}
                >
                  <time dateTime={row.at ?? undefined}>{stamp ? clock.format(stamp) : '—'}</time>
                  <span className="trace-trigger-point" aria-hidden>
                    <BrainCircuit size={13} />
                  </span>
                  <span className="trace-title">
                    <span className="trace-title-line">
                      <strong>{heading}</strong>
                      <span className="trace-bucket-pill">{scoreText}</span>
                    </span>
                    <small>{subtitle}</small>
                  </span>
                  <span className="record-state" data-status={run.status}>
                    {runStatuses[run.status]}
                  </span>
                  <ChevronRight size={14} className="trace-chevron" aria-hidden />
                </button>
                {open && (
                  <div className="trace-detail trace-trigger-detail" id={'perception-detail-' + row.id}>
                    <TriggerRunDetails item={row.item} revision={revision} />
                  </div>
                )}
              </li>
            )
          }

          const usage = row.usage
          const devices = usage?.devices.join('、') || row.device || '未记录'
          const elapsed =
            usage?.duration_seconds != null
              ? duration(usage.duration_seconds)
              : row.duration || ''
          const durationLabel =
            row.stateKey === 'audio.recording' ? '录音时长' : '使用时长'
          const metaParts = [
            row.span ? `时段 ${row.span}` : '',
            `来源设备 ${devices}`,
            elapsed ? `${durationLabel} ${elapsed}` : '',
          ].filter(Boolean)
          const metaText = metaParts.join(' · ')

          return (
            <li key={row.id}>
              {(i === 0 || day !== previousDay) && <h3 className="trace-day">{day}</h3>}
              <button
                type="button"
                className="trace-toggle"
                aria-expanded={open}
                aria-controls={open ? 'perception-detail-' + row.id : undefined}
                onClick={(event) => {
                  if (!open) event.currentTarget.scrollIntoView({ block: 'start' })
                  setSelected(open ? null : row.id)
                }}
              >
                <time dateTime={row.at ?? undefined}>{stamp ? clock.format(stamp) : '—'}</time>
                <span
                  className="trace-point"
                  data-scored={(row.salience?.points ?? 0) > 0 || undefined}
                  aria-hidden
                />
                <span className="trace-title">
                  <span className="trace-title-line">
                    <strong>{row.title}</strong>
                    <SalienceBadge salience={row.salience} />
                    {usage && usage.tokens > 0 && (
                      <span
                        className="trace-budget"
                        title={usage.tokenizer ? 'DeepSeek 分词器统计的文本用量' : undefined}
                      >
                        {`${usage.tokenizer ? '' : '约 '}${usage.tokens.toLocaleString('zh-CN')} tokens`}
                      </span>
                    )}
                  </span>
                  <small title={metaText}>{metaText}</small>
                </span>
                <span className="trace-status">{row.status}</span>
                <ChevronRight size={14} className="trace-chevron" aria-hidden />
              </button>
              {open && (
                <div className="trace-detail" id={'perception-detail-' + row.id}>
                  <VisitDetails item={row.item} revision={revision} />
                </div>
              )}
            </li>
          )
        })}
      </ol>
    </div>
  )
}
