import {BookOpen, CalendarCheck, GraduationCap, Sigma, TrendingUp, Users} from 'lucide-react'
import StatCard from '../../../shared/ui/StatCard'
import {formatNumber, formatPercent} from '../../../shared/lib/format'

export default function KpiGrid({summary}) {
    return (
        <div className="grid grid-cols-2 gap-4 md:grid-cols-3 xl:grid-cols-6">
            <StatCard label="Estudiantes" value={formatNumber(summary.students)} icon={Users}/>
            <StatCard label="Cursos" value={formatNumber(summary.courses)} icon={BookOpen}/>
            <StatCard label="Matrículas" value={formatNumber(summary.enrollments)} icon={GraduationCap}/>
            <StatCard label="Promedio" value={formatNumber(summary.average, 2)} icon={Sigma}/>
            <StatCard label="Asistencia" value={formatPercent(summary.attendance)} icon={CalendarCheck}/>
            <StatCard label="Tasa de aprobación" value={formatPercent(summary.approvalRate)} icon={TrendingUp}
                      tone="good"/>
        </div>
    )
}
