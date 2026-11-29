import Card from '../../../shared/ui/Card'
import DataTable from '../../../shared/ui/DataTable'
import { formatNumber, formatPercent } from '../../../shared/lib/format'

const COLUMNS = [
  { key: 'curso', label: 'Curso', render: (row) => <span className="font-semibold">{row.curso}</span> },
  { key: 'docente', label: 'Docente' },
  { key: 'matriculados', label: 'Matriculados', align: 'right' },
  { key: 'aprobados', label: 'Aprobados', align: 'right' },
  { key: 'desaprobados', label: 'Desaprobados', align: 'right' },
  { key: 'promedio', label: 'Promedio', align: 'right', render: (row) => formatNumber(row.promedio, 2) },
  { key: 'asistencia_promedio', label: 'Asistencia', align: 'right', render: (row) => formatPercent(row.asistencia_promedio) },
  { key: 'tasa_aprobacion', label: 'Aprobación', align: 'right', render: (row) => formatPercent(row.tasa_aprobacion) },
]

export default function CourseSummaryTable({ courses }) {
  return (
    <Card flush title="Resumen por curso" subtitle="Tabla CURSOS_RESUMEN, calculada por el job de Spark">
      <DataTable columns={COLUMNS} rows={courses} rowKey={(row) => row.curso_id} empty="Sin cursos cargados." />
    </Card>
  )
}
