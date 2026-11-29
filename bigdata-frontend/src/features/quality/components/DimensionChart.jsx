import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import Card from '../../../shared/ui/Card'
import { AXIS_PROPS, CHART_COLORS, TOOLTIP_PROPS } from '../../../shared/lib/chartTheme'
import { humanize } from '../../../shared/lib/format'

export default function DimensionChart({ dimensions }) {
  const data = Object.entries(dimensions ?? {}).map(([dimension, rows]) => ({ dimension: humanize(dimension), filas: rows }))

  return (
    <Card title="Rechazos por dimensión de calidad" subtitle="Qué tipo de problema tenían los datos">
      <div className="h-64">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: -16 }}>
            <CartesianGrid vertical={false} stroke={CHART_COLORS.grid} />
            <XAxis dataKey="dimension" {...AXIS_PROPS} />
            <YAxis allowDecimals={false} {...AXIS_PROPS} />
            <Tooltip {...TOOLTIP_PROPS} cursor={{ fill: CHART_COLORS.hover }} formatter={(value) => [value, 'Filas rechazadas']} />
            <Bar dataKey="filas" fill={CHART_COLORS.amber} radius={[4, 4, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div>
    </Card>
  )
}
