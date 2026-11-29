import AsyncView from '../../../shared/ui/AsyncView'
import Notice from '../../../shared/ui/Notice'
import ConditionChart from '../components/ConditionChart'
import CourseAverageChart from '../components/CourseAverageChart'
import CourseConditionChart from '../components/CourseConditionChart'
import CourseSummaryTable from '../components/CourseSummaryTable'
import DashboardFilters from '../components/DashboardFilters'
import GradeDistributionChart from '../components/GradeDistributionChart'
import KpiGrid from '../components/KpiGrid'
import LoadHistory from '../components/LoadHistory'
import OracleTables from '../components/OracleTables'
import PerformanceTable from '../components/PerformanceTable'
import SectionChart from '../components/SectionChart'
import {useDashboardData} from '../hooks/useDashboardData'
import {useDashboardFilters} from '../hooks/useDashboardFilters'
import {useDashboardMetrics} from '../hooks/useDashboardMetrics'

export default function DashboardPage() {
    const {data, loading, error} = useDashboardData()

    return (
        <AsyncView loading={loading} error={error} loadingText="Consultando Oracle…">
            {data && <DashboardContent {...data} />}
        </AsyncView>
    )
}

function DashboardContent({performance, courses, tables, loads}) {
    const {filters, rows, update, clear, active} = useDashboardFilters(performance)
    const metrics = useDashboardMetrics(rows)

    if (performance.length === 0) {
        return <Notice>Oracle todavía no tiene datos. Lance «Rendimiento académico» y luego «Carga a Oracle».</Notice>
    }

    return (
        <div className="space-y-6">
            <DashboardFilters performance={performance} filters={filters} onChange={update} onClear={clear}
                              active={active}/>
            <KpiGrid summary={metrics.summary}/>
            <div className="grid gap-6 lg:grid-cols-3">
                <div className="lg:col-span-2">
                    <CourseAverageChart data={metrics.byCourse}/>
                </div>
                <ConditionChart data={metrics.byCondition}/>
            </div>
            <div className="grid gap-6 lg:grid-cols-2">
                <CourseConditionChart data={metrics.byCourse}/>
                <GradeDistributionChart data={metrics.grades}/>
            </div>
            <div className="grid gap-6 lg:grid-cols-3">
                <div className="lg:col-span-2">
                    <SectionChart data={metrics.bySection}/>
                </div>
                <OracleTables tables={tables}/>
            </div>
            <LoadHistory loads={loads}/>
            <PerformanceTable rows={rows}/>
            <CourseSummaryTable courses={courses}/>
        </div>
    )
}
