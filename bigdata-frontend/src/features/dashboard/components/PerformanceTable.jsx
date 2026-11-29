import { ConditionBadge } from '../../../shared/ui/Badge'
import Card from '../../../shared/ui/Card'
import DataTable from '../../../shared/ui/DataTable'
import Pagination from '../../../shared/ui/Pagination'
import { usePagination } from '../../../shared/hooks/usePagination'
import { formatNumber, formatPercent } from '../../../shared/lib/format'

const COLUMNS = [
  { key: 'estudiante_id', label: 'Código', render: (row) => <span className="font-mono text-xs">{row.estudiante_id}</span> },
  { key: 'estudiante', label: 'Estudiante', render: (row) => `${row.apellidos}, ${row.nombres}` },
  { key: 'seccion', label: 'Sección' },
  { key: 'curso', label: 'Curso' },
  { key: 'promedio', label: 'Promedio', align: 'right', render: (row) => formatNumber(row.promedio, 2) },
  { key: 'nota_final', label: 'Nota final', align: 'right', render: (row) => row.nota_final ?? '—' },
  { key: 'asistencia_pct', label: 'Asistencia', align: 'right', render: (row) => formatPercent(row.asistencia_pct) },
  { key: 'condicion', label: 'Condición', render: (row) => <ConditionBadge condition={row.condicion} /> },
]

export default function PerformanceTable({ rows }) {
  const pagination = usePagination(rows, 10)

  return (
    <Card flush title="Rendimiento por estudiante" subtitle="Tabla RENDIMIENTO, con los filtros de arriba">
      <DataTable
        columns={COLUMNS}
        rows={pagination.pageRows}
        rowKey={(row) => `${row.estudiante_id}-${row.curso_id}`}
        empty="No hay matrículas con esos filtros."
      />
      <Pagination page={pagination.page} totalPages={pagination.totalPages} total={pagination.total} onChange={pagination.setPage} />
    </Card>
  )
}
