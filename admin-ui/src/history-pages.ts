import { historyPage } from './api'
import { useCallback, useEffect, useRef, useState } from 'react'
import type { HistoryItem, HistoryPage, HistoryView } from './types'

export interface PageState {
  items: HistoryItem[]
  next: string | null
  requested: string | null
  loading: boolean
  error: string
  incoming?: { items: HistoryItem[]; count: number }
}

export const emptyPage: PageState = {
  items: [],
  next: null,
  requested: null,
  loading: false,
  error: '',
}

function refreshRunMetadata(rows: HistoryItem[], page: HistoryItem[]) {
  if (!page.some((item) => item.run)) return rows
  const latest = new Map(page.filter((item) => item.run).map((item) => [item.run!.id, item]))
  const updated: HistoryItem[] = []
  for (const row of rows) {
    const current = row.run ? latest.get(row.run.id) : undefined
    // The event row stands in for an agent transcript run only until its first message is recorded.
    if (row.role === 'event' && !row.id.startsWith('perception-run-') && current && current.role !== 'event') {
      continue
    }
    updated.push(
      current?.run
        ? { ...row, run: current.run, members: current.members ?? row.members }
        : row,
    )
  }
  return updated
}

function appendOlder(current: HistoryItem[], older: HistoryItem[]) {
  const rows = new Map(current.map((row) => [row.id, row]))
  for (const row of older) rows.set(row.id, row)
  return refreshRunMetadata([...rows.values()], older)
}

function stageTimeline(prior: PageState, updated: HistoryPage): PageState {
  const known = prior.incoming?.items ?? prior.items
  const end = updated.items.at(-1)
  const oldestRun = known.at(-1)?.run?.id
  const beyond =
    oldestRun === undefined
      ? -1
      : updated.items.findIndex((row) => row.run !== undefined && row.run.id < oldestRun)
  const overlap = updated.next_cursor && end ? known.findIndex((row) => row.id === end.id) : -1
  const prefix = beyond >= 0 ? updated.items.slice(0, beyond) : updated.items
  const combined = overlap >= 0 ? [...prefix, ...known.slice(overlap + 1)] : prefix
  const items = refreshRunMetadata(combined, prefix)
  const next = beyond >= 0 || overlap >= 0 ? prior.next : updated.next_cursor
  const shown = new Set(prior.items.map((row) => row.id))
  const count = items.reduce((n, row) => n + (shown.has(row.id) ? 0 : 1), 0)
  const base = { ...emptyPage, next }
  if (prior.error && prior.requested) {
    base.error = prior.error
    base.requested = prior.requested
  }
  if (!count) return { ...base, items }

  const byId = new Map(items.map((row) => [row.id, row]))
  const runs = new Map(items.map((row) => [row.run?.id, row.run]))
  const visible = prior.items.flatMap((row) => {
    const current = byId.get(row.id)
    if (current) return [current]
    const run = row.role === 'event' && row.run ? runs.get(row.run.id) : undefined
    return run ? [{ ...row, run }] : []
  })
  return { ...base, items: visible, incoming: { items, count } }
}

export function useHistoryPages(view: HistoryView) {
  const agentHistory = view === 'perceptionagent' || view === 'memoryagent' || view === 'supportagent'
  const deferred =
    agentHistory || view === 'chat' || view === 'conversation' || view === 'notification'
  const [page, setPage] = useState<PageState>({ ...emptyPage, loading: true })
  const pending = useRef<{ background: boolean } | null>(null)
  const initialized = useRef(false)
  const latestTrigger = useRef<number | undefined>(undefined)
  const loaded = useRef<HistoryItem[]>([])
  const [currentSummary, setCurrentSummary] = useState<HistoryPage['current_summary']>(null)

  useEffect(() => {
    loaded.current = page.incoming?.items ?? page.items
  }, [page])

  const fetchPage = useCallback(
    (cursor: string | null, background = false) => {
      const active = pending.current
      if (active && (background || !active.background)) return
      const token = { background }
      pending.current = token
      const peek = deferred && cursor === null && initialized.current
      return historyPage(view, cursor)
        .then(async (fetched) => {
          if (pending.current !== token) return
          if (peek) {
            const known = loaded.current
            const ids = new Set(known.map((row) => row.id))
            const oldestRun = known.at(-1)?.run?.id
            const unfinished = new Set(
              known.flatMap((row) => (row.run?.status === 'running' ? [row.run.id] : [])),
            )
            let chunk = fetched
            const items = [...fetched.items]
            while (chunk.next_cursor && chunk.items.length) {
              for (const row of chunk.items) if (row.run) unfinished.delete(row.run.id)
              const last = chunk.items.at(-1)!
              if (oldestRun !== undefined && last.run && last.run.id < oldestRun) break
              if (!unfinished.size && ids.has(last.id)) break
              chunk = await historyPage(view, chunk.next_cursor)
              if (pending.current !== token) return
              items.push(...chunk.items)
            }
            fetched = { ...fetched, items, next_cursor: chunk.next_cursor }
          } else if (background && view === 'perception') {
            const prior = loaded.current
            const newTrigger = latestTrigger.current !== fetched.latest_trigger_id
            const unfinished = new Set(
              prior
                .filter((item) => item.run?.status === 'running' || item.salience?.status === 'pending')
                .map((item) => item.id),
            )
            // Recognition or debounce can finish after the source scrolls into an older page.
            const oldest = prior.at(-1)
            if (newTrigger && oldest) unfinished.add(oldest.id)
            let chunk = fetched
            while (unfinished.size) {
              for (const item of chunk.items) unfinished.delete(item.id)
              if (!unfinished.size || !chunk.next_cursor) break
              if (!newTrigger && fetched.items.length >= prior.length) break
              chunk = await historyPage(view, chunk.next_cursor)
              if (pending.current !== token) return
              fetched = {
                ...fetched, items: [...fetched.items, ...chunk.items], next_cursor: chunk.next_cursor,
              }
            }
          }
          const items = fetched.items
          if (cursor === null) {
            initialized.current = true
            if (view === 'chat') setCurrentSummary(fetched.current_summary)
            latestTrigger.current = fetched.latest_trigger_id
          }
          setPage((prior) => {
            if (peek) return stageTimeline(prior, fetched)
            if (cursor) {
              return {
                ...emptyPage,
                requested: cursor,
                next: fetched.next_cursor,
                items: appendOlder(prior.items, items),
                incoming: prior.incoming && {
                  ...prior.incoming,
                  items: appendOlder(prior.incoming.items, items),
                },
              }
            }
            if (background && fetched.next_cursor && items.length) {
              const last = items.at(-1)!
              const overlap = prior.items.findIndex(
                (row) =>
                  row.id === last.id &&
                  (view === 'perception' || row.text === last.text) &&
                  row.source === last.source &&
                  row.occurred_at === last.occurred_at,
              )
              if (overlap >= 0) {
                return {
                  ...prior,
                  items: refreshRunMetadata([...items, ...prior.items.slice(overlap + 1)], items),
                  error: '',
                  loading: false,
                }
              }
            }
            return {
              items,
              next: fetched.next_cursor,
              requested: cursor,
              error: '',
              loading: false,
            }
          })
        })
        .catch((error) => {
          if (pending.current !== token) return
          setPage((prior) => {
            if (background && prior.error && prior.requested) return prior
            return {
              ...prior,
              loading: false,
              requested: cursor,
              error:
                error instanceof Error && error.message
                  ? error.message.replace(/^.*?Error: /, '')
                  : '读取历史失败，请重试。',
            }
          })
        })
        .finally(() => {
          if (pending.current === token) pending.current = null
        })
    },
    [view, deferred],
  )

  useEffect(() => {
    initialized.current = false
    latestTrigger.current = undefined
    loaded.current = []
    setPage({ ...emptyPage, loading: true })
    void fetchPage(null)
    function refreshVisible() {
      if (document.visibilityState === 'visible') void fetchPage(null, true)
    }
    if (!deferred && view !== 'perception') {
      return () => {
        pending.current = null
      }
    }
    const timer = window.setInterval(refreshVisible, 5000)
    window.addEventListener('focus', refreshVisible)
    document.addEventListener('visibilitychange', refreshVisible)
    return () => {
      pending.current = null
      window.clearInterval(timer)
      window.removeEventListener('focus', refreshVisible)
      document.removeEventListener('visibilitychange', refreshVisible)
    }
  }, [fetchPage, view, deferred])

  const read = useCallback(
    (cursor: string | null) => {
      if (pending.current?.background === false) return
      setPage((prior) => ({
        ...prior,
        loading: true,
        requested: cursor,
        error: '',
      }))
      void fetchPage(cursor)
    },
    [fetchPage],
  )

  const revealNew = useCallback(() => {
    setPage((prior) =>
      prior.incoming ? { ...prior, items: prior.incoming.items, incoming: undefined } : prior,
    )
  }, [])

  return { page, read, currentSummary, pendingCount: page.incoming?.count ?? 0, revealNew }
}
