import {Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis} from 'recharts'
import Card from '../../../shared/ui/Card'
import {AXIS_PROPS, CHART_COLORS, TOOLTIP_PROPS} from '../../../shared/lib/chartTheme'

export default function GradeDistributionChart({data}) {
    return (
        <Card title="Distribución de notas finales" subtitle="Cuántas matrículas hay en cada rango de nota">
            <div className="h-64">
                <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data} margin={{top: 8, right: 8, bottom: 0, left: -16}}>
                        <CartesianGrid vertical={false} stroke={CHART_COLORS.grid}/>
                        <XAxis dataKey="range" {...AXIS_PROPS} />
                        <YAxis allowDecimals={false} {...AXIS_PROPS} />
                        <Tooltip {...TOOLTIP_PROPS} cursor={{fill: CHART_COLORS.hover}}
                                 formatter={(value) => [value, 'Matrículas']}/>
                        <Bar dataKey="total" fill={CHART_COLORS.teal} radius={[4, 4, 0, 0]} isAnimationActive={false}/>
                    </BarChart>
                </ResponsiveContainer>
            </div>
        </Card>
    )
}
