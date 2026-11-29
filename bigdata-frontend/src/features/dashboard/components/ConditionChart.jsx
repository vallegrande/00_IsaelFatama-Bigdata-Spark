import {Cell, Pie, PieChart, ResponsiveContainer, Tooltip} from 'recharts'
import Card from '../../../shared/ui/Card'
import {CONDITION_COLORS, TOOLTIP_PROPS} from '../../../shared/lib/chartTheme'
import {formatNumber, formatPercent} from '../../../shared/lib/format'

export default function ConditionChart({data}) {
    const total = data.reduce((sum, item) => sum + item.total, 0)

    return (
        <Card title="Condición de las matrículas" subtitle="Cómo terminó cada estudiante en cada curso">
            <div className="h-44">
                <ResponsiveContainer width="100%" height="100%">
                    <PieChart>
                        <Pie data={data} dataKey="total" nameKey="name" innerRadius={48} outerRadius={78}
                             paddingAngle={2} isAnimationActive={false}>
                            {data.map((item) => (
                                <Cell key={item.name} fill={CONDITION_COLORS[item.name]}/>
                            ))}
                        </Pie>
                        <Tooltip {...TOOLTIP_PROPS} formatter={(value, name) => [formatNumber(value), name]}/>
                    </PieChart>
                </ResponsiveContainer>
            </div>
            <ul className="mt-2 space-y-1.5 text-sm">
                {data.map((item) => (
                    <li key={item.name} className="flex items-center justify-between gap-2">
            <span className="flex items-center gap-2">
              <span className="h-2.5 w-2.5 rounded-full" style={{background: CONDITION_COLORS[item.name]}}/>
                {item.name}
            </span>
                        <span className="tabular-nums text-muted">
              {formatNumber(item.total)} · {formatPercent(item.total / total)}
            </span>
                    </li>
                ))}
            </ul>
        </Card>
    )
}
