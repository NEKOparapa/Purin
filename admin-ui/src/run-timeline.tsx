import { useLayoutEffect, useRef, useState } from 'react'
import { ChevronRight } from 'lucide-react'
import { dateFormat, groupTime, runChannels, timeFormat } from './history-format'
import { Files } from './history-files'
import type { HistoryOrder } from './history-order'
import { runStatuses, type AgentRun, type HistoryItem, type HistoryView } from './types'

type ToolCall = NonNullable<HistoryItem['tool_calls']>[number]
interface Tool {
  name: string
  call?: ToolCall
  receipt?: HistoryItem
}
interface TimelineNode {
  id: string
  row: HistoryItem
  text?: string
  tools?: Tool[]
  failed?: boolean
  runOnly?: boolean
}
interface Day {
  key: string
  label: string
  nodes: TimelineNode[]
}

export function RunHeading({ run }: { run: AgentRun }) {
  return (
    <div className="history-run-heading">
      <header>
        <h3>{runChannels[run.channel] ?? run.channel}</h3>
        <span>运行 #{run.id}</span>
        <span className="record-state" data-status={run.status}>{runStatuses[run.status]}</span>
        <time dateTime={run.started_at}>
          {groupTime(run.started_at, run.finished_at ?? run.started_at)}
        </time>
      </header>
      {run.error && <p className="history-error">{run.error}</p>}
    </div>
  )
}

function dayOf(row: HistoryItem) {
  const at = row.occurred_at ?? row.run_triggered_at ?? row.run?.started_at
  const time = at ? Date.parse(at) : NaN
  return Number.isFinite(time) ? dateFormat.format(time) : '日期未记录'
}

interface TimelineRecord {
  id: string
  row: HistoryItem
  text?: string
  tool?: Tool
  turn?: string
}

// Keep the request and its receipt together, including when a later filter hides siblings.
function timelineRecords(items: HistoryItem[]) {
  const rows = [...items].reverse()
  const records: TimelineRecord[] = []
  for (let index = 0; index < rows.length; index++) {
    const row = rows[index]
    if (!row.tool_calls?.length) {
      if (row.role === 'tool') {
        records.push({ id: row.id, row, tool: { name: row.tool_name ?? row.source, receipt: row } })
      } else {
        records.push({ id: row.id, row, text: row.text })
      }
      continue
    }
    if (row.assistant_text || row.files.length) {
      records.push({ id: row.id, row, text: row.assistant_text })
    }
    const outstanding = new Map(row.tool_calls.map(call => [call.id, call]))
    const receipts: Tool[] = []
    // A declaration and its immediately following receipts belong to one model turn.
    // IDs, run boundaries and transcript adjacency all have to agree.
    while (index + 1 < rows.length) {
      const receipt = rows[index + 1]
      if (receipt.role !== 'tool' || !receipt.tool_call_id ||
          receipt.run_id !== row.run_id || receipt.run?.id !== row.run?.id) break
      const call = outstanding.get(receipt.tool_call_id)
      if (!call) break
      outstanding.delete(call.id)
      receipts.push({ name: call.name, call, receipt })
      index++
    }
    for (const call of outstanding.values()) {
      records.push({ id: row.id + '/' + call.id, row, tool: { name: call.name, call } })
    }
    for (const tool of receipts) {
      const receipt = tool.receipt!
      records.push({ id: receipt.id, row: receipt, tool, turn: row.id })
    }
  }
  return records
}

export function filterTimeline(
  items: HistoryItem[], filter: string, term: string, matches: (row: HistoryItem, term: string) => boolean,
) {
  const records = timelineRecords(items)
  const visible = new Map<TimelineRecord, TimelineNode>()
  const failedRuns = new Map<number, TimelineRecord>()
  const runsWithFailures = new Set<number>()
  for (const record of records) {
    const { id, row, tool, text } = record
    if (filter === 'failed' && row.run?.status === 'failed' && !failedRuns.has(row.run.id)) {
      // A run can fail independently of its tools, even before its first message.
      const status = { id, role: 'event', source: '', text: '', files: [], occurred_at: null, run: row.run }
      if (!term || matches(status, term))
        failedRuns.set(row.run.id, record)
    }
    const receipt = tool?.receipt
    const failed = row.summary?.status === 'failed' ||
      (!!receipt && (receipt.is_error ?? receipt.source.endsWith('（失败）')))
    if (filter === 'summary' && !row.summary) continue
    if ((filter === 'tools' && !tool) || (filter === 'failed' && !failed)) continue
    if (term) {
      const call = tool?.call
      const body = text ?? receipt?.text ?? ''
      const searchable = call ? body + ' ' + call.name + ' ' + JSON.stringify(call.arguments) : body
      if (!matches({ ...row, text: searchable }, term)) continue
    }
    visible.set(record, { id, row, text, tools: tool ? [tool] : undefined, failed })
    if (failed && row.run) runsWithFailures.add(row.run.id)
  }
  for (const [runId, record] of failedRuns) {
    if (!runsWithFailures.has(runId))
      visible.set(record, { id: 'failure-' + runId, row: record.row, runOnly: true })
  }

  const days: Day[] = []
  const occurrences = new Map<string, number>()
  let previousTurn: string | undefined
  for (const record of records) {
    const node = visible.get(record)
    if (!node) {
      previousTurn = undefined
      continue
    }
    const label = dayOf(node.row)
    let day = days.at(-1)
    if (day?.label !== label) {
      const occurrence = (occurrences.get(label) ?? 0) + 1
      occurrences.set(label, occurrence)
      day = { key: label + '-' + occurrence, label, nodes: [] }
      days.push(day)
    }
    const last = day.nodes.at(-1)
    if (record.turn && record.turn === previousTurn && !node.failed && node.tools && last?.tools)
      last.tools.push(...node.tools)
    else day.nodes.push(node)
    previousTurn = node.failed ? undefined : record.turn
  }
  return days
}

function Clock({ at }: { at: string | null }) {
  const time = at ? Date.parse(at) : NaN
  return at && Number.isFinite(time)
    ? <time dateTime={at}>{timeFormat.format(time)}</time>
    : <span aria-label="时间未记录" title="时间未记录">—</span>
}

function MessageText({ text }: { text: string }) {
  const [expanded, setExpanded] = useState(false)
  const short = text.trim().split('\n').slice(0, 3).join('\n').slice(0, 150)
  const long = short.length < text.trim().length
  return (
    <>
      <p className="log-text">{long && !expanded ? short.trimEnd() + '…' : text}</p>
      {long && <button className="log-more" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        {expanded ? '收起全文' : '展开全文'}
      </button>}
    </>
  )
}

function SummaryNode({ row }: { row: HistoryItem }) {
  const summary = row.summary!
  const status = { running: '生成中', completed: '已生成', failed: '生成失败', cancelled: '已中断' }
  return <div className="log-summary" data-status={summary.status}>
    <header>
      <strong>上下文摘要 · {status[summary.status]}</strong>
      {summary.covered != null && <small>本次压缩 {summary.added} 条 · 累计覆盖 {summary.covered} 条</small>}
      {summary.used != null && <small>{summary.used} / {summary.limit} {summary.unit}</small>}
    </header>
    {!!summary.retries?.length && <small>
      超长后重试 {summary.retries.length} 次，超限输出为 {summary.retries.join('、')} {summary.unit}
    </small>}
    {summary.error && <p className="log-summary-error">{summary.error}</p>}
    {row.text && <MessageText text={row.text} />}
  </div>
}

function ToolDetails({ tools, failed }: { tools: Tool[]; failed: boolean }) {
  const [expanded, setExpanded] = useState(false)
  const heading = failed ? '工具执行失败' : tools[0].receipt ? '工具回执' : '工具请求'
  return (
    <div className="log-tool">
      <button className="log-tool-toggle" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        <strong>{heading}{tools.length > 1 && ' × ' + tools.length}</strong>
        <span className="log-tool-names">{[...new Set(tools.map(tool => tool.name))].join(' · ')}</span>
        <ChevronRight size={15} aria-hidden="true" />
      </button>
      {failed && !expanded && tools[0].receipt?.text && (
        <p className="log-error-preview">{tools[0].receipt.text}</p>
      )}
      {expanded && <ul className="log-tool-details">
        {tools.map(({ name, call, receipt }) => (
          <li key={receipt?.id ?? call?.id}>
            <header><strong>{name}</strong>{receipt?.occurred_at && <Clock at={receipt.occurred_at} />}</header>
            {call && <><small>调用参数</small><pre>{JSON.stringify(call.arguments, null, 2)}</pre></>}
            {receipt ? (
              <><small>执行结果</small><pre>{receipt.text || '（空）'}</pre><Files files={receipt.files} /></>
            ) : <p>已加载的记录中暂无回执</p>}
          </li>
        ))}
      </ul>}
    </div>
  )
}

function TimelineDay({ day, view, order, open, toggle }: {
  day: Day; view: HistoryView; order: HistoryOrder; open: boolean; toggle: () => void
}) {
  const nodes = order === 'desc' ? [...day.nodes].reverse() : day.nodes
  const failed = day.nodes.filter(node => node.failed && node.tools).length
  const summaryErrors = day.nodes.filter(node => node.failed && node.row.summary).length
  const failedRuns = new Set(day.nodes.filter(node => node.row.run?.status === 'failed').map(node => node.row.run!.id))
  return (
    <section className="log-day">
      <h2><button className="log-day-toggle" aria-expanded={open} onClick={toggle}>
        <ChevronRight size={16} aria-hidden="true" />
        <strong>{day.label}</strong>
        <span>{day.nodes.length} 个节点</span>
        {failed > 0 && <span className="log-day-errors">{failed} 个工具失败</span>}
        {summaryErrors > 0 && <span className="log-day-errors">{summaryErrors} 次摘要失败</span>}
        {failedRuns.size > 0 && <span className="log-day-errors">{failedRuns.size} 次运行失败</span>}
      </button></h2>
      {open && <ol className="log-nodes" aria-label={day.label + '的时间线'}>
        {nodes.map(({ id, row, text, tools, failed, runOnly }, index) => {
          const run = row.run?.id !== nodes[index - 1]?.row.run?.id ? row.run : undefined
          const kind = failed ? 'failed' : tools ? 'tool' : view === 'notification' ? view : row.role
          return (
            <li className="log-entry" key={id}>
              {run && <RunHeading run={run} />}
              {!runOnly && <div className="log-row" data-kind={kind}>
                <span className="log-clock"><Clock at={row.occurred_at} /></span>
                <span className="log-marker" aria-hidden="true" />
                <div className="log-body">
                  {row.summary ? <SummaryNode row={row} /> : tools ? <ToolDetails tools={tools} failed={!!failed} /> : <>
                    <header><strong>{row.source}</strong></header>
                    {text && <MessageText text={text} />}
                    {row.run && row.role === 'event' && !text && !row.files.length && <small>此次运行尚无消息</small>}
                    <Files files={row.files} />
                  </>}
                </div>
              </div>}
            </li>
          )
        })}
      </ol>}
    </section>
  )
}

export function RunTimeline({ days, filtered, view, order, pendingCount, revealNew }: {
  days: Day[]
  filtered: boolean
  view: HistoryView
  order: HistoryOrder
  pendingCount: number
  revealNew: () => void
}) {
  const [openDays, setOpenDays] = useState<Record<string, boolean>>({})
  const [revealed, setRevealed] = useState(0)
  const incomingRef = useRef<HTMLDivElement>(null)
  const jumpToLatest = useRef(false)
  const latest = days.at(-1)
  const ordered = order === 'desc' ? [...days].reverse() : days
  useLayoutEffect(() => {
    if (!jumpToLatest.current || pendingCount) return
    jumpToLatest.current = false
    incomingRef.current?.focus({ preventScroll: true })
    incomingRef.current?.scrollIntoView({ block: 'nearest' })
  }, [pendingCount])
  function showIncoming() {
    if (latest) setOpenDays(previous => ({ ...previous, [latest.key]: true }))
    setRevealed(pendingCount)
    jumpToLatest.current = true
    revealNew()
  }
  const incoming = <div className="log-incoming" ref={incomingRef} tabIndex={-1} aria-live="polite">
    {pendingCount > 0
      ? <button onClick={showIncoming}>查看 {pendingCount} 条新记录</button>
      : revealed > 0 && <span>已显示 {revealed} 条新记录</span>}
  </div>
  return <div className="log-timeline">
    {order === 'desc' && incoming}
    {ordered.map(day => {
      const open = openDays[day.key] ?? (filtered || day === latest)
      return <TimelineDay key={day.key} day={day} view={view} order={order} open={open}
        toggle={() => setOpenDays(previous => ({ ...previous, [day.key]: !open }))} />
    })}
    {order === 'asc' && incoming}
  </div>
}
