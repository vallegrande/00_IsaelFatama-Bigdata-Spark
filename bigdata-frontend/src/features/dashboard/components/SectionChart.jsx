import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import Card from '../../../shared/ui/Card'
import { AXIS_PROPS, CHART_COLORS, TOOLTIP_PROPS } from '../../../shared/lib/chartTheme'

export default function SectionChart({ data }) {
  return (
    <Card title="Promedio y asistencia por sección" subtitle="Promedio de notas (0 a 20) y asistencia (%)">
      <div className="h-64">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} margin={{ top: 8, right: -8, bottom: 0, left: -16 }}>
            <CartesianGrid vertical={false} stroke={CHART_COLORS.grid} />
            <XAxis dataKey="section" {...AXIS_PROPS} />
            <YAxis yAxisId="grade" domain={[0, 20]} {...AXIS_PROPS} />
            <YAxis yAxisId="attendance" orientation="right" domain={[0, 100]} {...AXIS_PROPS} />
            <Tooltip {...TOOLTIP_PROPS} cursor={{ fill: CHART_COLORS.hover }} />
            <Legend iconType="circle" wrapperStyle={{ fontSize: 12 }} />
            <Bar yAxisId="grade" dataKey="average" name="Promedio" fill={CHART_COLORS.brand} radius={[4, 4, 0, 0]} isAnimationActive={false} />
            <Bar yAxisId="attendance" dataKey="attendance" name="Asistencia %" fill={CHART_COLORS.amber} radius={[4, 4, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div>
    </Card>
  )
}
