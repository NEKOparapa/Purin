import type {
  HistoryPage,
  HistoryView,
  ImportedRecord,
  PerceptionRunActivities,
  PerceptionStages,
  RecordContent,
  RecordType,
  ResultsPage,
} from './types'

const browser = document.getElementById('record-browser')
export const currentConversation = browser?.dataset.conversation ?? ''
export const bucketThreshold = browser?.dataset.bucketThreshold
const base = '/admin/records/c-' + encodeURIComponent(currentConversation)

async function read<T>(
  path: string,
  params: Record<string, string> = {},
  signal?: AbortSignal,
): Promise<T> {
  const query = new URLSearchParams(params)
  const response = await fetch(base + path + (query.size ? '?' + query : ''), { signal })
  if (response.redirected && new URL(response.url).pathname === '/admin/login') {
    window.location.assign('/admin/login')
    throw new Error('登录已过期。')
  }
  if (!response.ok)
    throw new Error(response.status === 404 ? '找不到这条记录。' : '读取记录失败，请重试。')
  return response.json()
}

function pageParams(cursor?: string | null): Record<string, string> {
  return cursor ? { cursor, limit: '40' } : { limit: '40' }
}

export function historyPage(view: HistoryView, cursor: string | null) {
  const params = pageParams(cursor)
  params.view = view
  if (browser?.dataset.runId) params.run_id = browser.dataset.runId
  return read<HistoryPage>('/history', params)
}

export function fileUrl(id: string) {
  return base + '/history/files/' + encodeURIComponent(id)
}

export function perceptionStages(id: string) {
  return read<PerceptionStages>('/history/perceptions/' + encodeURIComponent(id) + '/stages')
}

export function perceptionRunActivities(runId: number, signal: AbortSignal) {
  return read<PerceptionRunActivities>(`/history/perception-runs/${runId}/activities`, {}, signal)
}

export async function recordItems(
  cursor?: string,
  type?: RecordType,
): Promise<ResultsPage<ImportedRecord>> {
  const params = pageParams(cursor)
  if (type) params.record_type = type
  const page = await read<ResultsPage<Omit<ImportedRecord, 'id'> & { item_id: string }>>(
    '/items',
    params,
  )
  return { ...page, items: page.items.map(({ item_id, ...item }) => ({ ...item, id: item_id })) }
}

export function recordContent(id: string, offset: number) {
  return read<RecordContent>('/items/' + encodeURIComponent(id), { offset: String(offset) })
}
