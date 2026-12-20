import { useMemo, useState } from 'react'
import { BookOpen } from 'lucide-react'
import { runStatuses, type HistoryItem, type HistoryView } from './types'
import { useHistoryPages, type PageState } from './history-pages'
import { outcomes, PerceptionBrowser } from './perception-browser'
import { batchInputs } from './perception'
import { runChannels } from './history-format'
import { filterTimeline, RunTimeline } from './run-timeline'
import { HistoryToolbar } from './history-toolbar'
import { useHistoryOrder } from './history-order'

const agentControls = {
  placeholder: '搜索消息、工具或回执',
  label: '记录筛选',
  options: { all: '全部记录', tools: '工具调用', failed: '仅看失败' },
}

const controls: Record<
  HistoryView,
  {
    placeholder: string
    label?: string
    options?: Record<string, string>
  }
> = {
  chat: {
    ...agentControls,
    placeholder: '搜索消息、摘要、工具或回执',
    options: { ...agentControls.options, summary: '上下文摘要' },
  },
  perceptionagent: agentControls,
  memoryagent: agentControls,
  supportagent: agentControls,
  conversation: { placeholder: '搜索消息或设备' },
  notification: { placeholder: '搜索通知内容或来源' },
  perception: {
    placeholder: '搜索活动内容、设备或触发运行',
    label: '节点筛选',
    options: {
      all: '全部记录',
      scored: '得分事件与触发',
      triggers: '仅看满桶触发',
      ...outcomes,
    },
  },
}

function matches(item: HistoryItem, term: string) {
  const run = item.run
  const trigger = run?.trigger
  return [
    item.text,
    item.source,
    item.role,
    item.tool_name,
    item.summary?.error,
    item.is_error ? (item.summary ? '摘要生成失败' : '工具执行失败') : undefined,
    item.raw && JSON.stringify(item.raw),
    item.salience && `+${item.salience.points} 分`,
    run && `运行 #${run.id}`,
    run && '积分桶满触发感知 agent',
    trigger && `${trigger.bucket_score} / ${trigger.threshold} 分`,
    run?.channel,
    run && runChannels[run.channel],
    run && runStatuses[run.status],
    run?.error,
    ...batchInputs(item).flatMap((member) => [
      member.text,
      member.id,
      member.device_id,
      '本批输入',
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

export function HistoryList({ view, label }: { view: HistoryView; label: string }) {
  const { page, read, currentSummary, pendingCount, revealNew } = useHistoryPages(view)
  const linear = view !== 'perception'
  const [order, setOrder] = useHistoryOrder(linear ? 'asc' : 'desc')
  const [query, setQuery] = useState('')
  const [filter, setFilter] = useState('all')
  const [revision, setRevision] = useState(0)
  const term = query.trim().toLowerCase()
  const filtered = !!term || filter !== 'all'

  const timeline = useMemo(
    () => (linear ? filterTimeline(page.items, filter, term, matches) : null),
    [linear, page.items, filter, term],
  )

  const visible = linear
    ? []
    : page.items.filter((item) => {
        if (filter === 'triggers') {
          if (!item.run) return false
        } else if (filter === 'scored') {
          if (!item.run && (item.salience?.points ?? 0) <= 0) return false
        } else if (filter !== 'all') {
          if (item.run || item.filter_result !== filter) return false
        }
        return !term || matches(item, term)
      })

  const { placeholder, options, label: filterLabel } = controls[view]
  const pagination = (
    <PageActions page={page} load={(cursor) => void read(cursor)} moreLabel="加载更早记录" />
  )

  return (
    <section aria-label={label} className="history-list">
      <HistoryToolbar
        query={query}
        onQueryChange={setQuery}
        busy={page.loading}
        placeholder={placeholder}
        order={order}
        onOrderChange={setOrder}
        onRefresh={() => {
          setRevision((n) => n + 1)
          void read(null)
        }}
      >
        {options && (
          <select aria-label={filterLabel} value={filter} onChange={(e) => setFilter(e.target.value)}>
            {Object.entries(options).map(([key, text]) => (
              <option key={key} value={key}>
                {text}
              </option>
            ))}
          </select>
        )}
      </HistoryToolbar>
      {view === 'chat' && currentSummary && !filtered && (
        <details className="log-current-summary">
          <summary>当前摘要 <span>已压缩 {currentSummary.compactions} 次 · 覆盖前 {currentSummary.covered} 条消息</span></summary>
          <p className="log-text">{currentSummary.text}</p>
        </details>
      )}
      {order === 'asc' && pagination}
      {timeline ? (
        <RunTimeline
          days={timeline}
          order={order}
          filtered={filtered}
          view={view}
          pendingCount={pendingCount}
          revealNew={revealNew}
        />
      ) : (
        visible.length > 0 && (
          <PerceptionBrowser items={visible} revision={revision} order={order} />
        )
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
