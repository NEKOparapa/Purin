import { useState } from 'react'

export type HistoryOrder = 'asc' | 'desc'

const preference = 'purin.admin.historyOrder'

export function useHistoryOrder(defaultOrder: HistoryOrder) {
  const [order, setOrder] = useState<HistoryOrder>(() => {
    try {
      const stored = localStorage.getItem(preference)
      return stored === 'asc' || stored === 'desc' ? stored : defaultOrder
    } catch {
      return defaultOrder
    }
  })

  function changeOrder(value: HistoryOrder) {
    setOrder(value)
    try {
      localStorage.setItem(preference, value)
    } catch {
      // Sorting still works for this page when browser storage is unavailable.
    }
  }

  return [order, changeOrder] as const
}
