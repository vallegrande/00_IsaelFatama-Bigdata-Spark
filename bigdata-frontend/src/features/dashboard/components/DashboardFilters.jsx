import {FilterX} from 'lucide-react'
import Card from '../../../shared/ui/Card'
import SearchInput from '../../../shared/ui/SearchInput'
import Select from '../../../shared/ui/Select'
import {unique} from '../../../shared/lib/format'

export default function DashboardFilters({performance, filters, onChange, onClear, active}) {
    const courses = [...new Map(performance.map((row) => [row.curso_id, row.curso]))]
        .map(([value, label]) => ({value, label}))
        .sort((left, right) => left.label.localeCompare(right.label))

    return (
        <Card>
            <div className="grid items-end gap-3 sm:grid-cols-2 lg:grid-cols-[2fr_1fr_1fr_2fr_auto]">
                <Select label="Curso" value={filters.courseId} onChange={(value) => onChange('courseId', value)}
                        placeholder="Todos los cursos" options={courses}/>
                <Select
                    label="Sección"
                    value={filters.section}
                    onChange={(value) => onChange('section', value)}
                    placeholder="Todas"
                    options={unique(performance, 'seccion').map((value) => ({value, label: value}))}
                />
                <Select
                    label="Condición"
                    value={filters.condition}
                    onChange={(value) => onChange('condition', value)}
                    placeholder="Todas"
                    options={unique(performance, 'condicion').map((value) => ({value, label: value}))}
                />
                <SearchInput label="Estudiante" value={filters.search} onChange={(value) => onChange('search', value)}
                             placeholder="Nombre, apellido o código"/>
                <button
                    onClick={onClear}
                    disabled={!active}
                    className="inline-flex items-center justify-center gap-1.5 rounded-lg border border-line bg-white px-3 py-2 text-sm font-medium text-slate-700 shadow-xs hover:bg-slate-50 disabled:opacity-40"
                >
                    <FilterX size={15}/> Limpiar
                </button>
            </div>
        </Card>
    )
}
