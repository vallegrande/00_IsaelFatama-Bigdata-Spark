import {Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis} from 'recharts'
import Card from '../../../shared/ui/Card'
import {AXIS_PROPS, CHART_COLORS, CONDITION_COLORS, TOOLTIP_PROPS} from '../../../shared/lib/chartTheme'

export default function CourseConditionChart({data}) {
    return (
        <Card title="Condición por curso" subtitle="Cuántos aprobaron, desaprobaron o quedaron inhabilitados">
            <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data} margin={{top: 8, right: 8, bottom: 0, left: -16}}>
                        <CartesianGrid vertical={false} stroke={CHART_COLORS.grid}/>
                        <XAxis dataKey="courseId" {...AXIS_PROPS} />
                        <YAxis allowDecimals={false} {...AXIS_PROPS} />
                        <Tooltip {...TOOLTIP_PROPS} cursor={{fill: CHART_COLORS.hover}}
                                 labelFormatter={(id) => data.find((item) => item.courseId === id)?.course ?? id}/>
                        <Legend iconType="circle" wrapperStyle={{fontSize: 12}}/>
                        {Object.entries(CONDITION_COLORS).map(([condition, color]) => (
                            <Bar key={condition} dataKey={condition} stackId="condicion" fill={color}
                                 isAnimationActive={false}/>
                        ))}
                    </BarChart>
                </ResponsiveContainer>
            </div>
        </Card>
    )
}
