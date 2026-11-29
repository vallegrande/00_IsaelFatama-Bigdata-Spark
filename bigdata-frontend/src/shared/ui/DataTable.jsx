export default function DataTable({ columns, rows, rowKey, onRowClick, selectedKey, empty = 'Sin datos.' }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-left text-sm">
        <thead>
          <tr className="border-y border-line bg-slate-50/70">
            {columns.map((column) => (
              <th
                key={column.key}
                className={`whitespace-nowrap px-5 py-2.5 text-[11px] font-semibold uppercase tracking-wider text-muted ${
                  column.align === 'right' ? 'text-right' : ''
                }`}
              >
                {column.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="divide-y divide-line">
          {rows.map((row) => {
            const key = rowKey(row)
            return (
              <tr
                key={key}
                onClick={onRowClick ? () => onRowClick(row) : undefined}
                className={`transition-colors ${onRowClick ? 'cursor-pointer hover:bg-slate-50' : ''} ${
                  key === selectedKey ? 'bg-brand-50/60 hover:bg-brand-50/60' : ''
                }`}
              >
                {columns.map((column) => (
                  <td key={column.key} className={`px-5 py-3 align-middle ${column.align === 'right' ? 'text-right tabular-nums' : ''}`}>
                    {column.render ? column.render(row) : row[column.key]}
                  </td>
                ))}
              </tr>
            )
          })}
          {rows.length === 0 && (
            <tr>
              <td colSpan={columns.length} className="px-5 py-12 text-center text-sm text-muted">
                {empty}
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  )
}
