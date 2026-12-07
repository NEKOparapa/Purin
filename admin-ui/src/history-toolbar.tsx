import { useRef, type ReactNode } from 'react'
import { RotateCw, Search, X } from 'lucide-react'
import type { HistoryOrder } from './history-order'

interface HistoryToolbarProps {
  query: string
  onQueryChange: (query: string) => void
  placeholder: string
  busy: boolean
  onRefresh: () => void
  order: HistoryOrder
  onOrderChange: (order: HistoryOrder) => void
  children?: ReactNode
}

export function HistoryToolbar({
  query, onQueryChange, placeholder, busy, onRefresh, order, onOrderChange, children,
}: HistoryToolbarProps) {
  const search = useRef<HTMLInputElement>(null)
  function clearSearch() {
    onQueryChange('')
    search.current?.focus()
  }

  return (
    <div className="history-tools" role="group" aria-label="记录工具栏">
      <div className="history-search">
        <Search size={16} aria-hidden="true" />
        <input ref={search} type="search" aria-label="搜索已加载记录" placeholder={placeholder}
          value={query} onChange={event => onQueryChange(event.target.value)} />
        {query && <button type="button" onClick={clearSearch} aria-label="清除搜索">
          <X size={15} aria-hidden="true" />
        </button>}
      </div>
      <div className="history-options">
        {children}
        <select aria-label="时间排序" title="时间排序" value={order}
          onChange={event => onOrderChange(event.target.value === 'asc' ? 'asc' : 'desc')}>
          <option value="asc">从早到晚</option>
          <option value="desc">从晚到早</option>
        </select>
      </div>
      <button type="button" className="history-refresh" aria-label="刷新" disabled={busy} onClick={onRefresh}>
        <RotateCw size={18} aria-hidden="true" />
      </button>
    </div>
  )
}
