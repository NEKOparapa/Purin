export const dateFormat = new Intl.DateTimeFormat('zh-CN', { dateStyle: 'long' })
export const timeFormat = new Intl.DateTimeFormat('zh-CN', {
  timeStyle: 'medium',
  hour12: false,
})

export const runChannels: Record<string, string> = {
  activity: '活动感知',
  conversation: '对话记忆整理',
  maintenance: '定时记忆整理',
  daily_behavior: '每日行为整理',
  'record:sms': '短信整理',
  'record:call_log': '通话记录整理',
  'record:contacts': '通讯录整理',
  'record:notion': 'Notion 笔记整理',
  'record:recording_list': '录音列表整理',
  'record:document': '文档整理',
}

export function groupTime(start: string, end: string) {
  const from = new Date(start), to = new Date(end)
  if (!Number.isFinite(from.getTime()) || !Number.isFinite(to.getTime())) return ''
  const first = timeFormat.format(from), last = timeFormat.format(to)
  if (dateFormat.format(from) !== dateFormat.format(to))
    return dateFormat.format(from) + ' ' + first + ' – ' + dateFormat.format(to) + ' ' + last
  return first === last ? first : first + ' – ' + last
}
