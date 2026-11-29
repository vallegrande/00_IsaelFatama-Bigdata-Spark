import {useMemo, useState} from 'react'

const EMPTY = {courseId: '', section: '', condition: '', search: ''}

export function useDashboardFilters(performance) {
    const [filters, setFilters] = useState(EMPTY)

    const rows = useMemo(() => {
        const text = filters.search.trim().toLowerCase()
        return performance.filter(
            (row) =>
                (!filters.courseId || row.curso_id === filters.courseId) &&
                (!filters.section || row.seccion === filters.section) &&
                (!filters.condition || row.condicion === filters.condition) &&
                (!text || `${row.apellidos} ${row.nombres} ${row.estudiante_id}`.toLowerCase().includes(text)),
        )
    }, [performance, filters])

    const update = (name, value) => setFilters((previous) => ({...previous, [name]: value}))
    const clear = () => setFilters(EMPTY)
    const active = Object.values(filters).some(Boolean)

    return {filters, rows, update, clear, active}
}
