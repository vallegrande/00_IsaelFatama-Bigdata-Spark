import Badge from '../../../shared/ui/Badge'
import Card from '../../../shared/ui/Card'
import DataTable from '../../../shared/ui/DataTable'
import { formatNumber, humanize } from '../../../shared/lib/format'

const COLUMNS = [
  { key: 'table', label: 'Tabla', render: (row) => <span className="font-mono text-xs">{row.table}</span> },
  { key: 'rule', label: 'Regla incumplida', render: (row) => <span className="font-semibold">{humanize(row.rule)}</span> },
  { key: 'description', label: 'Qué significa' },
  { key: 'dimension', label: 'Dimensión', render: (row) => <Badge tone="warning">{humanize(row.dimension)}</Badge> },
  { key: 'rows', label: 'Filas', align: 'right', render: (row) => formatNumber(row.rows) },
]

export default function RulesTable({ reasons, selected, onSelect }) {
  const rows = [...reasons].sort((left, right) => right.rows - left.rows)
  const keyOf = (row) => `${row.table}|${row.rule}`

  return (
    <Card flush title="Reglas que no se cumplieron" subtitle="Elija una regla para ver abajo las filas que la incumplieron">
      <DataTable
        columns={COLUMNS}
        rows={rows}
        rowKey={keyOf}
        selectedKey={selected}
        onRowClick={(row) => onSelect(row.table, row.rule)}
        empty="Ninguna fila incumplió reglas: todo el lote es válido."
      />
    </Card>
  )
}
