import {useMemo} from 'react'
import {average, countBy, groupBy} from '../../../shared/lib/format'

const GRADE_RANGES = [
    {label: '0-10', from: 0, to: 10},
    {label: '11-12', from: 11, to: 12},
    {label: '13-14', from: 13, to: 14},
    {label: '15-16', from: 15, to: 16},
    {label: '17-20', from: 17, to: 20},
]

const CONDITIONS = ['APROBADO', 'DESAPROBADO', 'INHABILITADO', 'PENDIENTE']

function round(value, decimals = 2) {
    return value === null ? null : Number(value.toFixed(decimals))
}

export function useDashboardMetrics(rows) {
    return useMemo(() => {
        const conditions = countBy(rows, 'condicion')
        const approved = conditions.get('APROBADO') ?? 0

        const summary = {
            students: new Set(rows.map((row) => row.estudiante_id)).size,
            courses: new Set(rows.map((row) => row.curso_id)).size,
            enrollments: rows.length,
            average: round(average(rows.map((row) => row.promedio))),
            attendance: average(rows.map((row) => row.asistencia_pct)),
            approvalRate: rows.length === 0 ? null : approved / rows.length,
        }

        const byCondition = CONDITIONS.filter((name) => conditions.has(name)).map((name) => ({
            name,
            total: conditions.get(name)
        }))

        const byCourse = [...groupBy(rows, 'curso_id')].map(([courseId, group]) => {
            const counts = countBy(group, 'condicion')
            return {
                courseId,
                course: group[0].curso,
                average: round(average(group.map((row) => row.promedio))),
                attendance: round((average(group.map((row) => row.asistencia_pct)) ?? 0) * 100, 1),
                ...Object.fromEntries(CONDITIONS.map((name) => [name, counts.get(name) ?? 0])),
            }
        })

        const bySection = [...groupBy(rows, 'seccion')]
            .map(([section, group]) => ({
                section: section ?? '—',
                average: round(average(group.map((row) => row.promedio))),
                attendance: round((average(group.map((row) => row.asistencia_pct)) ?? 0) * 100, 1),
            }))
            .sort((left, right) => left.section.localeCompare(right.section))

        const grades = GRADE_RANGES.map((range) => ({
            range: range.label,
            total: rows.filter((row) => row.nota_final !== null && row.nota_final >= range.from && row.nota_final <= range.to).length,
        }))

        return {summary, byCondition, byCourse, bySection, grades}
    }, [rows])
}
