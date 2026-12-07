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
  if (!page[0]?.run) return rows
  const latest = new Map(page.map((item) => [item.run?.id, item]))
  const updated: HistoryItem[] = []
  for (const row of rows) {
    const current = latest.get(row.run?.id)
    // The event row stands in for a run only until its first message is recorded.
    if (row.role === 'event' && current && current.role !== 'event') continue
    updated.push(current?.run ? { ...row, run: current.run } : row)
  }
  return updated
}

function appendOlder(current: HistoryItem[], older: HistoryItem[]) {
  const rows = new Map(current.map(row => [row.id, row]))
  for (const row of older) rows.set(row.id, row)
  return refreshRunMetadata([...rows.values()], older)
}

// The fetched prefix ends at a known row or at the end of history. Keep the
// remainder already paged in, including records waiting for the reader to reveal.
function stageTimeline(prior: PageState, updated: HistoryPage): PageState {
  const known = prior.incoming?.items ?? prior.items
  const end = updated.items.at(-1)
  // Replacing the last loaded run's placeholder can carry a fetched page past
  // our cursor. Those lower run IDs belong to the reader's next older page.
  const oldestRun = known.at(-1)?.run?.id
  const beyond = oldestRun === undefined ? -1 : updated.items.findIndex(row =>
    row.run !== undefined && row.run.id < oldestRun,
  )
  const overlap = updated.next_cursor && end ? known.findIndex(row => row.id === end.id) : -1
  const prefix = beyond >= 0 ? updated.items.slice(0, beyond) : updated.items
  const combined = overlap >= 0 ? [...prefix, ...known.slice(overlap + 1)] : prefix
  const items = refreshRunMetadata(combined, prefix)
  const next = beyond >= 0 || overlap >= 0 ? prior.next : updated.next_cursor
  const shown = new Set(prior.items.map(row => row.id))
  const count = items.reduce((n, row) => n + (shown.has(row.id) ? 0 : 1), 0)
  const base = { ...emptyPage, next }
  if (prior.error && prior.requested) {
    base.error = prior.error
    base.requested = prior.requested
  }
  if (!count) return { ...base, items }

  // A run can get its first message while the page still shows its placeholder.
  // Update that placeholder's status until the reader opens the new messages.
  const byId = new Map(items.map(row => [row.id, row]))
  const runs = new Map(items.map(row => [row.run?.id, row.run]))
  const visible = prior.items.flatMap(row => {
    const current = byId.get(row.id)
    if (current) return [current]
    const run = row.role === 'event' && row.run ? runs.get(row.run.id) : undefined
    return run ? [{ ...row, run }] : []
  })
  return { ...base, items: visible, incoming: { items, count } }
}

export function useHistoryPages(view: HistoryView) {
  const agentHistory = view === 'perceptionagent' || view === 'memoryagent'
  const deferred = agentHistory || view === 'chat' || view === 'conversation' || view === 'notification'
  const [pages, setPages] = useState(
    () => new Map<string | null, PageState>([[null, { ...emptyPage, loading: true }]]),
  )
  const pending = useRef(new Map<string | null, { background: boolean }>())
  const initialized = useRef(false)
  const loaded = useRef<HistoryItem[]>([])
  useEffect(() => {
    const root = pages.get(null)
    loaded.current = root?.incoming?.items ?? root?.items ?? []
  }, [pages])
  const fetchPage = useCallback(
    (groupId: string | null, cursor: string | null, background = false) => {
      const active = pending.current.get(groupId)
      if (active && (background || !active.background)) return
      const token = { background }
      pending.current.set(groupId, token)
      const peek = deferred && groupId === null && cursor === null && initialized.current
      return historyPage(view, groupId, cursor)
        .then(async (page) => {
          if (pending.current.get(groupId) !== token) return
          if (peek) {
            const known = loaded.current
            const ids = new Set(known.map(row => row.id))
            const oldestRun = known.at(-1)?.run?.id
            const unfinished = new Set(known.flatMap(row =>
              row.run?.status === 'running' ? [row.run.id] : [],
            ))
            // Never splice disconnected first pages together, even when a burst
            // spans several pages between polls or an older run has new messages.
            let chunk = page
            const items = [...page.items]
            while (chunk.next_cursor && chunk.items.length) {
              for (const row of chunk.items) if (row.run) unfinished.delete(row.run.id)
              const last = chunk.items.at(-1)!
              if (oldestRun !== undefined && last.run && last.run.id < oldestRun) break
              if (!unfinished.size && ids.has(last.id)) break
              chunk = await historyPage(view, null, chunk.next_cursor)
              if (pending.current.get(groupId) !== token) return
              items.push(...chunk.items)
            }
            page = { items, next_cursor: chunk.next_cursor }
          } else if (background && view === 'timeline') {
            // Re-read through the oldest visible activity, including late arrivals and revisions.
            const oldest = loaded.current.at(-1)
            let chunk = page
            while (oldest?.occurred_at && chunk.next_cursor && chunk.items.length) {
              const last = chunk.items.at(-1)!
              if (
                chunk.items.some((item) => item.id === oldest.id) ||
                !last.occurred_at || Date.parse(last.occurred_at) < Date.parse(oldest.occurred_at)
              ) break
              chunk = await historyPage(view, null, chunk.next_cursor)
              if (pending.current.get(groupId) !== token) return
              page = { items: [...page.items, ...chunk.items], next_cursor: chunk.next_cursor }
            }
          } else if (background && (view === 'perception' || view === 'slice')) {
            // Background work can complete on an older page while the user has it open.
            const prior = loaded.current
            const unfinished = new Set(
              prior
                .filter((item) => {
                  const payload = item.raw?.payload as { image_recognition?: string } | undefined
                  if (view === 'slice') return true
                  return payload?.image_recognition && payload.image_recognition !== 'ready'
                })
                .map((item) => item.run?.id ?? item.id),
            )
            let chunk = page
            while (unfinished.size) {
              for (const item of chunk.items) unfinished.delete(item.run?.id ?? item.id)
              if (!unfinished.size || !chunk.next_cursor) break
              if (page.items.length >= prior.length) break
              chunk = await historyPage(view, null, chunk.next_cursor)
              if (pending.current.get(groupId) !== token) return
              page = { items: [...page.items, ...chunk.items], next_cursor: chunk.next_cursor }
            }
          }
          const items = page.items
          const refresh = groupId === null && cursor === null
          if (refresh) {
            pending.current.clear()
            initialized.current = true
          }
          setPages((previous) => {
            const next = refresh ? new Map<string | null, PageState>() : new Map(previous)
            const prior = previous.get(groupId) ?? emptyPage
            if (peek) return next.set(groupId, stageTimeline(prior, page))
            if (cursor) {
              return next.set(groupId, {
                ...emptyPage, requested: cursor, next: page.next_cursor,
                items: appendOlder(prior.items, items),
                incoming: prior.incoming && {
                  ...prior.incoming,
                  items: appendOlder(prior.incoming.items, items),
                },
              })
            }
            if (
              background &&
              view !== 'timeline' &&
              view !== 'slice' &&
              page.next_cursor &&
              items.length
            ) {
              const last = items.at(-1)!
              const overlap = prior.items.findIndex(
                (row) =>
                  row.id === last.id &&
                  (view === 'perception' || row.text === last.text) &&
                  row.source === last.source &&
                  row.occurred_at === last.occurred_at,
              )
              if (overlap >= 0)
                return next.set(groupId, {
                  ...prior,
                  items: refreshRunMetadata([...items, ...prior.items.slice(overlap + 1)], items),
                  error: '',
                  loading: false,
                })
            }
            return next.set(groupId, {
              items,
              next: page.next_cursor,
              requested: cursor,
              error: '',
              loading: false,
            })
          })
        })
        .catch((error) => {
          if (pending.current.get(groupId) !== token) return
          setPages((previous) => {
            const prior = previous.get(groupId) ?? emptyPage
            if (background && prior.error && prior.requested) return previous
            return new Map(previous).set(groupId, {
              ...prior,
              loading: false,
              requested: cursor,
              error:
                error instanceof Error && error.message
                  ? error.message.replace(/^.*?Error: /, '')
                  : '读取历史失败，请重试。',
            })
          })
        })
        .finally(() => {
          if (pending.current.get(groupId) === token) pending.current.delete(groupId)
        })
    },
    [view, deferred],
  )
  useEffect(() => {
    initialized.current = false
    loaded.current = []
    setPages(new Map([[null, { ...emptyPage, loading: true }]]))
    void fetchPage(null, null)
    const requests = pending.current
    function refreshVisible() {
      if (document.visibilityState === 'visible') void fetchPage(null, null, true)
    }
    if (!deferred && !['perception', 'slice', 'timeline'].includes(view))
      return () => requests.clear()
    const timer = window.setInterval(refreshVisible, 5000)
    window.addEventListener('focus', refreshVisible)
    document.addEventListener('visibilitychange', refreshVisible)
    return () => {
      requests.clear()
      window.clearInterval(timer)
      window.removeEventListener('focus', refreshVisible)
      document.removeEventListener('visibilitychange', refreshVisible)
    }
  }, [fetchPage, view, deferred])
  const read = useCallback(
    (groupId: string | null, cursor: string | null) => {
      if (pending.current.get(groupId)?.background === false) return
      setPages((previous) =>
        new Map(previous).set(groupId, {
          ...(previous.get(groupId) ?? emptyPage),
          loading: true,
          requested: cursor,
          error: '',
        }),
      )
      void fetchPage(groupId, cursor)
    },
    [fetchPage],
  )
  const revealNew = useCallback(() => {
    setPages(previous => {
      const root = previous.get(null)
      if (!root?.incoming) return previous
      return new Map(previous).set(null, { ...root, items: root.incoming.items, incoming: undefined })
    })
  }, [])
  return { pages, read, pendingCount: pages.get(null)?.incoming?.count ?? 0, revealNew }
}
