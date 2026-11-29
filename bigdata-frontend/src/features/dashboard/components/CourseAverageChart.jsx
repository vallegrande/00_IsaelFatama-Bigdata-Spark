import {Bar, BarChart, CartesianGrid, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis} from 'recharts'
import Card from '../../../shared/ui/Card'
import {AXIS_PROPS, CHART_COLORS, TOOLTIP_PROPS} from '../../../shared/lib/chartTheme'

const PASSING_GRADE = 13

export default function CourseAverageChart({data}) {
    return (
        <Card title="Promedio por curso" subtitle={`La línea marca la nota aprobatoria (${PASSING_GRADE})`}>
            <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data} margin={{top: 8, right: 8, bottom: 0, left: -16}}>
                        <CartesianGrid vertical={false} stroke={CHART_COLORS.grid}/>
                        <XAxis dataKey="courseId" {...AXIS_PROPS} />
                        <YAxis domain={[0, 20]} {...AXIS_PROPS} />
                        <Tooltip
                            {...TOOLTIP_PROPS}
                            cursor={{fill: CHART_COLORS.hover}}
                            formatter={(value) => [value, 'Promedio']}
                            labelFormatter={(id) => data.find((item) => item.courseId === id)?.course ?? id}
                        />
                        <ReferenceLine y={PASSING_GRADE} stroke={CHART_COLORS.rose} strokeDasharray="4 4"/>
                        <Bar dataKey="average" fill={CHART_COLORS.brand} radius={[4, 4, 0, 0]}
                             isAnimationActive={false}/>
                    </BarChart>
                </ResponsiveContainer>
            </div>
        </Card>
    )
}
