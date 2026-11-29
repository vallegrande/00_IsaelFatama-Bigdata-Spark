import Card from '../../../shared/ui/Card'
import { formatDate, formatNumber } from '../../../shared/lib/format'

export default function OracleTables({ tables }) {
  return (
    <Card title="Tablas en Oracle" subtitle="Vuelva a cargar el mismo lote: las filas no se duplican">
      <ul className="divide-y divide-line text-sm">
        {tables.map((table) => (
          <li key={table.tabla} className="flex items-center justify-between gap-3 py-2">
            <span>
              <span className="block font-mono text-xs font-semibold">{table.tabla}</span>
              <span className="block text-xs text-muted">Última carga: {formatDate(table.ultima_carga)}</span>
            </span>
            <span className="tabular-nums font-bold">{formatNumber(table.filas)}</span>
          </li>
        ))}
      </ul>
    </Card>
  )
}
