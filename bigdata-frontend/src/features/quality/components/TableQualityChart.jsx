import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import Card from '../../../shared/ui/Card'
import { AXIS_PROPS, CHART_COLORS, TOOLTIP_PROPS } from '../../../shared/lib/chartTheme'
import { formatPercent } from '../../../shared/lib/format'

export default function TableQualityChart({ tables }) {
  const data = tables.map((table) => ({
    tabla: table.table,
    'Se quedaron': table.accepted,
    Rechazadas: table.rejected,
    ratio: table.rejectedRatio,
  }))

  return (
    <Card title="Filas por tabla" subtitle="Cuántas pasaron las reglas y cuántas no">
      <div className="h-64">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} layout="vertical" margin={{ top: 0, right: 16, bottom: 0, left: 16 }}>
            <CartesianGrid horizontal={false} stroke={CHART_COLORS.grid} />
            <XAxis type="number" {...AXIS_PROPS} />
            <YAxis type="category" dataKey="tabla" width={90} {...AXIS_PROPS} />
            <Tooltip {...TOOLTIP_PROPS} cursor={{ fill: CHART_COLORS.hover }} />
            <Legend iconType="circle" wrapperStyle={{ fontSize: 12 }} />
            <Bar dataKey="Se quedaron" stackId="filas" fill={CHART_COLORS.teal} isAnimationActive={false} />
            <Bar dataKey="Rechazadas" stackId="filas" fill={CHART_COLORS.rose} radius={[0, 4, 4, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div>
      <ul className="mt-3 grid grid-cols-2 gap-x-4 gap-y-1 text-xs text-muted sm:grid-cols-3">
        {data.map((row) => (
          <li key={row.tabla} className="flex justify-between">
            <span>{row.tabla}</span>
            <span className="tabular-nums">{formatPercent(row.ratio, 2)} rechazado</span>
          </li>
        ))}
      </ul>
    </Card>
  )
}
