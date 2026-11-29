import { useMemo, useState } from 'react'

const EMPTY = { table: '', rule: '', search: '' }

export function useRejectedFilters(rejected) {
  const [filters, setFilters] = useState(EMPTY)

  const rows = useMemo(() => {
    const text = filters.search.trim().toLowerCase()
    return rejected.filter(
      (row) =>
        (!filters.table || row.tabla === filters.table) &&
        (!filters.rule || row.motivos.includes(filters.rule)) &&
        (!text || `${row.clave} ${JSON.stringify(row.registro)}`.toLowerCase().includes(text)),
    )
  }, [rejected, filters])

  const update = (name, value) => setFilters((previous) => ({ ...previous, [name]: value }))
  const clear = () => setFilters(EMPTY)

  return { filters, rows, update, clear }
}
