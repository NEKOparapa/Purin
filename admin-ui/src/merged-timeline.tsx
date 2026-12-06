import { useState } from 'react'
import { BrainCircuit, ChevronRight, StickyNote } from 'lucide-react'
import { runStatuses, type HistoryItem } from './types'
import { Files } from './history-files'

const dayFormat = new Intl.DateTimeFormat('zh-CN', { dateStyle: 'long' })
const timeFormat = new Intl.DateTimeFormat('zh-CN', { timeStyle: 'medium', hour12: false })
const fullTimeFormat = new Intl.DateTimeFormat('zh-CN', {
  dateStyle: 'short', timeStyle: 'medium', hour12: false,
})
const envelope = /^\d{4}-\d\d-\d\dT[^|\n]+? \| (感知|切片)( · [^\n|]+)? \| /

function formatTime(at: string | null, format: Intl.DateTimeFormat) {
  const date = new Date(at ?? '')
  return Number.isFinite(+date) ? format.format(date) : '时间未记录'
}

function RunReads({ item }: { item: HistoryItem }) {
  const members = item.members ?? []
  return (
    <>
      {item.run?.error && <p className="history-error">{item.run.error}</p>}
      {members.length > 0 ? (
        <ol className="merged-reads" aria-label="本次运行读取的会话活动">
          {members.map((member, index) => (
            <li key={member.id + '-' + index}>
              <div className="merged-read-meta">
                <strong>{member.via === 'tool' ? 'perception_read 回查' : '本批输入'}</strong>
                <time dateTime={member.occurred_at}>
                  {formatTime(member.occurred_at, fullTimeFormat)}
                </time>
                <span>{member.layer === 'slice' ? '切片' : '感知'} · {member.device_id}</span>
              </div>
              <p>{member.text}</p>
            </li>
          ))}
        </ol>
      ) : (
        <p>暂无本会话的读取明细。</p>
      )}
    </>
  )
}

export function MergedTimeline({ items }: { items: HistoryItem[] }) {
  const [selected, setSelected] = useState<string | null>(null)
  return (
    <section className="merged-timeline" aria-label="合并线">
      <ol aria-label="按时间排列的活动和感知 Agent 运行">
        {items.map((item, index) => {
          const day = formatTime(item.occurred_at, dayFormat)
          const run = item.run
          const open = selected === item.id
          const title = run ? '感知 Agent 运行 #' + run.id : item.source
          const preview = run
            ? '本会话读取 ' + (item.members?.length ?? 0) + ' 条'
            : item.text.replace(envelope, '') || item.files[0]?.name
          return (
            <li key={item.id}>
              {(!index || day !== formatTime(items[index - 1].occurred_at, dayFormat)) && (
                <h2 className="merged-day">{day}</h2>
              )}
              <button
                type="button"
                className="merged-row"
                aria-expanded={open}
                onClick={() => setSelected(open ? null : item.id)}
              >
                <time dateTime={item.occurred_at ?? undefined}>
                  {formatTime(item.occurred_at, timeFormat)}
                </time>
                <span className="merged-mark" aria-hidden="true">
                  {run ? (
                    <BrainCircuit size={16} />
                  ) : item.layer === 'slice' ? (
                    <StickyNote size={14} />
                  ) : (
                    <i />
                  )}
                </span>
                <span className="merged-label">
                  <strong>{title}</strong>
                  {preview && <span>{preview}</span>}
                </span>
                {run && (
                  <span className="record-state" data-status={run.status}>{runStatuses[run.status]}</span>
                )}
                <ChevronRight className="merged-chevron" size={14} aria-hidden="true" />
              </button>
              {open && (
                <div className="merged-details" role="group" aria-label={run ? title : '活动原文'}>
                  {run ? (
                    <RunReads item={item} />
                  ) : (
                    <>
                      <p>{item.text}</p>
                      <Files files={item.files} />
                    </>
                  )}
                </div>
              )}
            </li>
          )
        })}
      </ol>
    </section>
  )
}
