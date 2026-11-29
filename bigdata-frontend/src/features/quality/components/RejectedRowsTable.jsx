import Badge from '../../../shared/ui/Badge'
import Card from '../../../shared/ui/Card'
import DataTable from '../../../shared/ui/DataTable'
import Pagination from '../../../shared/ui/Pagination'
import SearchInput from '../../../shared/ui/SearchInput'
import Select from '../../../shared/ui/Select'
import { usePagination } from '../../../shared/hooks/usePagination'
import { humanize, unique } from '../../../shared/lib/format'

const COLUMNS = [
  { key: 'tabla', label: 'Tabla', render: (row) => <span className="font-mono text-xs">{row.tabla}</span> },
  { key: 'fila', label: 'Fila del CSV', align: 'right' },
  { key: 'clave', label: 'Clave' },
  {
    key: 'motivos',
    label: 'Motivo del rechazo',
    render: (row) => (
      <span className="flex flex-wrap gap-1">
        {row.motivos.map((rule) => (
          <Badge key={rule} tone="critical">
            {humanize(rule)}
          </Badge>
        ))}
      </span>
    ),
  },
  {
    key: 'registro',
    label: 'Registro original',
    render: (row) => (
      <span className="flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-xs text-muted">
        {Object.entries(row.registro ?? {}).map(([field, value]) => (
          <span key={field}>
            {field}=<span className="text-ink">{value === '' || value === null ? '(vacío)' : String(value)}</span>
          </span>
        ))}
      </span>
    ),
  },
]

export default function RejectedRowsTable({ rejected, filters, rows, onFilter, onClear }) {
  const pagination = usePagination(rows, 10)
  const rules = [...new Set(rejected.flatMap((row) => row.motivos))].sort()

  return (
    <Card
      flush
      title="Filas rechazadas"
      subtitle="Estas filas no pasaron a los datos limpios: quedaron en cuarentena con su motivo"
      action={
        <button onClick={onClear} className="shrink-0 rounded-lg border border-line bg-white px-3 py-1.5 text-[13px] font-medium text-slate-700 shadow-xs hover:bg-slate-50">
          Limpiar filtros
        </button>
      }
    >
      <div className="grid gap-3 px-5 pb-4 sm:grid-cols-3">
        <Select
          label="Tabla"
          value={filters.table}
          onChange={(value) => onFilter('table', value)}
          placeholder="Todas"
          options={unique(rejected, 'tabla').map((table) => ({ value: table, label: table }))}
        />
        <Select
          label="Regla incumplida"
          value={filters.rule}
          onChange={(value) => onFilter('rule', value)}
          placeholder="Todas"
          options={rules.map((rule) => ({ value: rule, label: humanize(rule) }))}
        />
        <SearchInput label="Buscar" value={filters.search} onChange={(value) => onFilter('search', value)} placeholder="Código, curso, valor…" />
      </div>
      <DataTable
        columns={COLUMNS}
        rows={pagination.pageRows}
        rowKey={(row) => `${row.tabla}-${row.fila}`}
        empty="No hay filas rechazadas con esos filtros."
      />
      <Pagination page={pagination.page} totalPages={pagination.totalPages} total={pagination.total} onChange={pagination.setPage} />
    </Card>
  )
}
