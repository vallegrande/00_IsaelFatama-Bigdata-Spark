const LOCALE = 'es-PE'

export function formatNumber(value, decimals = 0) {
  if (value === null || value === undefined || Number.isNaN(value)) return '—'
  return Number(value).toLocaleString(LOCALE, { minimumFractionDigits: decimals, maximumFractionDigits: decimals })
}

export function formatPercent(value, decimals = 1) {
  if (value === null || value === undefined || Number.isNaN(value)) return '—'
  return `${(value * 100).toFixed(decimals)} %`
}

export function formatDate(value) {
  return value ? new Date(value).toLocaleString(LOCALE, { dateStyle: 'short', timeStyle: 'medium' }) : '—'
}

export function formatRelative(value) {
  if (!value) return '—'
  const minutes = Math.round((Date.now() - new Date(value).getTime()) / 60000)
  if (minutes < 1) return 'hace un momento'
  if (minutes < 60) return `hace ${minutes} min`
  const hours = Math.round(minutes / 60)
  if (hours < 24) return `hace ${hours} h`
  return `hace ${Math.round(hours / 24)} d`
}

export function formatDuration(ms) {
  return ms === null || ms === undefined ? '—' : `${(ms / 1000).toFixed(1)} s`
}

export function average(values) {
  const numbers = values.filter((value) => typeof value === 'number')
  return numbers.length === 0 ? null : numbers.reduce((sum, value) => sum + value, 0) / numbers.length
}

export function countBy(rows, key) {
  const counts = new Map()
  rows.forEach((row) => counts.set(row[key], (counts.get(row[key]) ?? 0) + 1))
  return counts
}

export function groupBy(rows, key) {
  const groups = new Map()
  rows.forEach((row) => groups.set(row[key], [...(groups.get(row[key]) ?? []), row]))
  return groups
}

export function unique(rows, key) {
  return [...new Set(rows.map((row) => row[key]).filter((value) => value !== null && value !== undefined))].sort()
}

export function humanize(code) {
  if (!code) return '—'
  const text = code.replaceAll('_', ' ').toLowerCase()
  return text.charAt(0).toUpperCase() + text.slice(1)
}
