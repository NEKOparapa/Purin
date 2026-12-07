import { useEffect, useMemo, useState } from 'react'
import { BookOpen, ChevronRight } from 'lucide-react'
import { runStatuses, type ActivityLayer, type HistoryItem, type HistoryView } from './types'
import { emptyPage, useHistoryPages, type PageState } from './history-pages'
import { Files } from './history-files'
import { outcomes, PerceptionBrowser } from './perception-browser'
import { MergedTimeline } from './merged-timeline'
import { OriginalDisclosure } from './compression-browser'
import { dateFormat, timeFormat, groupTime, runChannels } from './history-format'
import { filterTimeline, RunHeading, RunTimeline } from './run-timeline'
import { HistoryToolbar } from './history-toolbar'
import { useHistoryOrder } from './history-order'

const agentControls = {
  placeholder: '搜索消息、工具或回执',
  label: '记录筛选',
  options: { all: '全部记录', tools: '工具调用', failed: '仅看失败' },
}
const controls: Record<HistoryView, {
  placeholder: string
  label?: string
  options?: Record<string, string>
}> = {
  chat: agentControls,
  perceptionagent: agentControls,
  memoryagent: agentControls,
  conversation: { placeholder: '搜索消息或设备' },
  notification: { placeholder: '搜索通知内容或来源' },
  slice: { placeholder: '搜索切片内容或文件名' },
  perception: {
    placeholder: '搜索活动内容或来源', label: '过滤结果',
    options: { all: '全部记录', ...outcomes },
  },
  timeline: {
    placeholder: '搜索活动内容或来源', label: '记录来源',
    options: { all: '全部来源', perception: '感知层', slice: '切片层', run: '感知 Agent 运行' },
  },
}

function matches(item: HistoryItem, term: string) {
  const run = item.run
  return [
    item.text,
    item.source,
    item.role,
    item.tool_name,
    item.is_error ? '工具执行失败' : undefined,
    item.raw && JSON.stringify(item.raw),
    item.group?.app,
    item.group?.subject,
    run && `运行 #${run.id}`,
    run?.channel,
    run && runChannels[run.channel],
    run && runStatuses[run.status],
    run?.error,
    ...(item.members ?? []).flatMap((member) => [
      member.text, member.id, member.device_id,
      member.layer === 'slice' ? '切片' : '感知',
      member.via === 'tool' ? 'perception_read 回查' : '本批输入',
    ]),
    ...item.files.map((f) => f.name),
  ].some((field) => field?.toLowerCase().includes(term))
}

function PageActions({
  page,
  load,
  moreLabel,
}: {
  page: PageState
  load: (cursor: string | null) => void
  moreLabel: string
}) {
  return (
    <>
      {page.error && (
        <p className="history-error history-status" role="alert">
          {page.error}
        </p>
      )}
      <div className="history-actions">
        {page.loading ? (
          <p role="status">正在读取记录…</p>
        ) : page.error ? (
          <button onClick={() => load(page.requested)}>重试</button>
        ) : (
          page.next && <button onClick={() => load(page.next)}>{moreLabel}</button>
        )}
      </div>
    </>
  )
}

function GroupRecord({
  item,
  pages,
  read,
  term,
}: {
  item: HistoryItem
  term: string
} & Pick<ReturnType<typeof useHistoryPages>, 'pages' | 'read'>) {
  const group = item.group!
  const [expanded, setExpanded] = useState(false)
  const page = pages.get(group.id)
  useEffect(() => {
    if (expanded && !page) void read(group.id, null)
  }, [expanded, page, read, group.id])
  const frames = page?.items ?? []
  const visible =
    term && !matches(item, term) ? frames.filter((frame) => matches(frame, term)) : frames
  const title = [...new Set([group.app, group.subject].filter(Boolean))].join(' · ') || '定时截图'
  return (
    <article className="history-entry history-group">
      <button
        className="history-group-toggle"
        aria-expanded={expanded}
        onClick={() => setExpanded((open) => !open)}
      >
        <ChevronRight size={16} aria-hidden="true" />
        <strong>{title}</strong>
        <span className="history-group-time">{groupTime(group.started_at, group.ended_at)}</span>
      </button>
      <div className="history-group-body">
        {item.text && <p>{item.text}</p>}
        <div className="history-group-meta">
          <span>{group.frame_count} 张截图</span>
          <span>{group.change_count} 次更新</span>
          <span>{item.source}</span>
        </div>
      </div>
      {expanded && (
        <div className="history-group-details">
          <ol className="history-frames" aria-label="截图明细">
            {visible.map((frame) => (
              <li key={frame.id}>
                {frame.occurred_at && (
                  <time dateTime={frame.occurred_at}>
                    {groupTime(frame.occurred_at, frame.occurred_at)}
                  </time>
                )}
                {frame.text && <p>{frame.text}</p>}
                <Files files={frame.files} />
                <OriginalDisclosure id={frame.id} layer="slice" />
              </li>
            ))}
          </ol>
          {page && (
            <PageActions
              page={page}
              load={(cursor) => void read(group.id, cursor)}
              moreLabel="更多截图"
            />
          )}
        </div>
      )}
    </article>
  )
}

function HistoryRecords({
  items,
  pages,
  read,
  term,
  layer,
}: {
  items: HistoryItem[]
  term: string
  layer?: ActivityLayer
} & Pick<ReturnType<typeof useHistoryPages>, 'pages' | 'read'>) {
  const rows = []
  let previousDay: string | null = null
  for (const [index, item] of items.entries()) {
    const stamp = item.occurred_at && new Date(item.occurred_at)
    const date = stamp && Number.isFinite(stamp.getTime()) ? stamp : null
    const groupDate = item.run ? new Date(item.run.started_at) : date
    const day = groupDate && Number.isFinite(+groupDate) ? dateFormat.format(groupDate) : null
    const run = item.run?.id !== items[index - 1]?.run?.id ? item.run : undefined
    rows.push({ item, date, run, heading: day !== previousDay ? day : null })
    if (day) previousDay = day
  }
  return (
    <ol className="history-records">
      {rows.map(({ item, date, run, heading }) => (
        <li key={item.id}>
          {heading && <h2>{heading}</h2>}
          {run && <RunHeading run={run} />}
          {item.group ? (
            <GroupRecord item={item} pages={pages} read={read} term={term} />
          ) : (
            <article className="history-entry">
              <header>
                <strong>{item.source}</strong>
                <span className="history-role" aria-label={'角色 ' + item.role}>
                  {item.role}
                </span>
                {date ? (
                  <time dateTime={item.occurred_at ?? undefined}>{timeFormat.format(date)}</time>
                ) : !item.run && (
                  <span className="history-unknown-time">时间未记录</span>
                )}
              </header>
              {item.text && <p>{item.text}</p>}
              <Files files={item.files} />
              {layer && <OriginalDisclosure id={item.id} layer={layer} />}
            </article>
          )}
        </li>
      ))}
    </ol>
  )
}

function ActivityRecords({ items }: { items: HistoryItem[] }) {
  const [selected, setSelected] = useState<string | null>(null)
  return (
    <div className="perception-timeline">
      <div className="trace-heading">
        <h2>活动时间轴</h2>
      </div>
      <ol className="trace-axis" aria-label="活动记录">
        {items.map((item, index) => {
          const at = new Date(item.occurred_at ?? '')
          const day = isNaN(+at) ? '时间未记录' : dateFormat.format(at)
          const prior = new Date(items[index - 1]?.occurred_at ?? '')
          const dayHeading =
            !index || day !== (isNaN(+prior) ? '时间未记录' : dateFormat.format(prior))
          const material = item.material_type
          const kind =
            material === 'slice.audio'
              ? '录音'
              : material === 'slice.image'
                ? '图片'
                : material
                  ? '文本'
                  : item.layer === 'slice'
                    ? '切片'
                    : '感知'
          const open = selected === item.id
          const preview = item.text.trim() || item.files[0]?.name || kind
          return (
            <li key={item.id}>
              {dayHeading && <h3 className="trace-day">{day}</h3>}
              <button
                className="trace-toggle"
                aria-expanded={open}
                onClick={() => setSelected(open ? null : item.id)}
              >
                <time dateTime={item.occurred_at ?? undefined}>
                  {isNaN(+at) ? '—' : timeFormat.format(at)}
                </time>
                <span className="trace-point" aria-hidden />
                <span className="trace-title">
                  <strong className="activity-preview">{preview}</strong>
                  <small>{item.source}</small>
                </span>
                <span className="trace-status">{kind}</span>
                <ChevronRight size={14} className="trace-chevron" aria-hidden />
              </button>
              {open && (
                <div className="trace-detail activity-detail">
                  {item.text && <p>{item.text}</p>}
                  {item.processing && item.processing !== 'ready' && (
                    <small>{item.processing === 'retrying' ? '等待重试' : '等待处理'}</small>
                  )}
                  <Files files={item.files} />
                  <OriginalDisclosure
                    id={item.id}
                    layer={item.layer === 'perception' ? 'perception' : 'slice'}
                    activity={!material}
                  />
                </div>
              )}
            </li>
          )
        })}
      </ol>
    </div>
  )
}

export function HistoryList({ view, label }: { view: HistoryView; label: string }) {
  const { pages, read, pendingCount, revealNew } = useHistoryPages(view)
  const linear = view !== 'slice' && view !== 'timeline' && view !== 'perception'
  const [order, setOrder] = useHistoryOrder(linear ? 'asc' : 'desc')
  const page = pages.get(null) ?? emptyPage
  const [query, setQuery] = useState('')
  const [filter, setFilter] = useState('all')
  const [revision, setRevision] = useState(0)
  const term = query.trim().toLowerCase()
  const filtered = !!term || filter !== 'all'
  const timeline = useMemo(
    () => linear ? filterTimeline(page.items, filter, term, matches) : null,
    [linear, page.items, filter, term],
  )
  const visible = linear ? [] : page.items.filter(item => {
    if (filter !== 'all' && view === 'perception' && item.filter_result !== filter) return false
    if (filter !== 'all' && view === 'timeline' && (item.run ? 'run' : item.layer) !== filter) return false
    return !term || matches(item, term) ||
      (item.group && pages.get(item.group.id)?.items.some(frame => matches(frame, term)))
  })
  // Perception uses the time of the visit displayed in each row.
  if (order === 'asc' && view !== 'perception') visible.reverse()
  const { placeholder, options, label: filterLabel } = controls[view]
  const pagination = <PageActions
    page={page}
    load={(cursor) => void read(null, cursor)}
    moreLabel="加载更早记录"
  />
  return (
    <section aria-label={label} className="history-list">
      <HistoryToolbar query={query} onQueryChange={setQuery} busy={page.loading} placeholder={placeholder}
        order={order} onOrderChange={setOrder}
        onRefresh={() => {
          setRevision(n => n + 1)
          void read(null, null)
        }}>
        {options && (
          <select aria-label={filterLabel} value={filter} onChange={e => setFilter(e.target.value)}>
            {Object.entries(options).map(([key, text]) => <option key={key} value={key}>{text}</option>)}
          </select>
        )}
      </HistoryToolbar>
      {order === 'asc' && pagination}
      {timeline ? (
        <RunTimeline days={timeline} order={order} filtered={filtered}
          view={view} pendingCount={pendingCount} revealNew={revealNew} />
      ) : view === 'perception' ? (
        visible.length > 0 && <PerceptionBrowser items={visible} revision={revision} order={order} />
      ) : view === 'timeline' ? (
        visible.length > 0 && <MergedTimeline items={visible} />
      ) : view === 'slice' &&
        visible.some((row) => row.material_type || row.layer) ? (
        <ActivityRecords items={visible} />
      ) : (
        <HistoryRecords
          items={visible}
          pages={pages}
          read={read}
          term={term}
          layer={view === 'slice' ? view : undefined}
        />
      )}
      {!page.loading && !page.error && !(timeline ?? visible).length && (
        <div className="history-empty" role="status">
          <BookOpen size={22} aria-hidden="true" />
          {filtered ? '已加载的记录中没有匹配项' : '暂无记录'}
        </div>
      )}
      {order === 'desc' && pagination}
    </section>
  )
}
