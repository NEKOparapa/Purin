import { historyPage } from './api'
import { useCallback, useEffect, useRef, useState } from 'react'
import type { HistoryItem, HistoryView } from './types'

export interface PageState {
  items: HistoryItem[]
  next: string | null
  requested: string | null
  loading: boolean
  error: string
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

export function useHistoryPages(view: HistoryView) {
  const agentHistory = view === 'perceptionagent' || view === 'memoryagent'
  const [pages, setPages] = useState(
    () => new Map<string | null, PageState>([[null, { ...emptyPage, loading: true }]]),
  )
  const pending = useRef(new Map<string | null, symbol>())
  const loaded = useRef<HistoryItem[]>([])
  useEffect(() => {
    loaded.current = pages.get(null)?.items ?? []
  }, [pages])
  const fetchPage = useCallback(
    (groupId: string | null, cursor: string | null, background = false) => {
      if (pending.current.has(groupId)) return
      const token = Symbol()
      pending.current.set(groupId, token)
      return historyPage(view, groupId, cursor)
        .then(async (page) => {
          if (pending.current.get(groupId) !== token) return
          if (background && view === 'timeline') {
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
          } else if (background && (agentHistory || view === 'perception' || view === 'slice')) {
            // Background work can complete on an older page while the user has it open.
            const prior = loaded.current
            const unfinished = new Set(
              prior
                .filter((item) => {
                  if (agentHistory) return item.run?.status === 'running'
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
              if (page.items.length >= prior.length) {
                // An overlapping page keeps its cached tail. Reach running attempts in that tail.
                const last = chunk.items.at(-1)
                if (!agentHistory || !prior.some((item) => item.id === last?.id)) break
              }
              chunk = await historyPage(view, null, chunk.next_cursor)
              if (pending.current.get(groupId) !== token) return
              page = { items: [...page.items, ...chunk.items], next_cursor: chunk.next_cursor }
            }
          }
          const items = page.items
          const refresh = groupId === null && cursor === null
          if (refresh) pending.current.clear()
          setPages((previous) => {
            const next = refresh ? new Map<string | null, PageState>() : new Map(previous)
            const rows = new Map<string, HistoryItem>()
            if (cursor) for (const row of previous.get(groupId)?.items ?? []) rows.set(row.id, row)
            for (const row of items) rows.set(row.id, row)
            if (
              background &&
              view !== 'timeline' &&
              view !== 'slice' &&
              page.next_cursor &&
              items.length
            ) {
              const prior = previous.get(groupId)
              const last = items.at(-1)!
              const overlap = prior?.items.findIndex(
                (row) =>
                  row.id === last.id &&
                  (view === 'perception' || row.text === last.text) &&
                  row.source === last.source &&
                  row.occurred_at === last.occurred_at,
              )
              if (prior && overlap !== undefined && overlap >= 0)
                return next.set(groupId, {
                  ...prior,
                  items: refreshRunMetadata([...items, ...prior.items.slice(overlap + 1)], items),
                  error: '',
                  loading: false,
                })
            }
            return next.set(groupId, {
              items: agentHistory ? refreshRunMetadata([...rows.values()], items) : [...rows.values()],
              next: page.next_cursor,
              requested: cursor,
              error: '',
              loading: false,
            })
          })
        })
        .catch((error) => {
          if (pending.current.get(groupId) !== token) return
          setPages((previous) =>
            new Map(previous).set(groupId, {
              ...(previous.get(groupId) ?? emptyPage),
              loading: false,
              requested: cursor,
              error:
                error instanceof Error && error.message
                  ? error.message.replace(/^.*?Error: /, '')
                  : '读取历史失败，请重试。',
            }),
          )
        })
        .finally(() => {
          if (pending.current.get(groupId) === token) pending.current.delete(groupId)
        })
    },
    [view, agentHistory],
  )
  useEffect(() => {
    void fetchPage(null, null)
    const requests = pending.current
    function refreshVisible() {
      if (document.visibilityState === 'visible') void fetchPage(null, null, true)
    }
    if (!agentHistory && !['chat', 'perception', 'slice', 'timeline'].includes(view))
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
  }, [fetchPage, view, agentHistory])
  const read = useCallback(
    (groupId: string | null, cursor: string | null) => {
      if (pending.current.has(groupId)) return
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
  return { pages, read }
}
