import { CircleCheck, CircleX, Inbox, Percent } from 'lucide-react'
import Notice from '../../../shared/ui/Notice'
import StatCard from '../../../shared/ui/StatCard'
import { formatNumber, formatPercent } from '../../../shared/lib/format'

export default function QualitySummary({ report }) {
  return (
    <div className="space-y-4">
      <Notice tone={report.published ? 'good' : 'warning'}>
        {report.decision} · Reglas versión {report.rulesVersion}
      </Notice>
      <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
        <StatCard label="Filas recibidas" value={formatNumber(report.received)} icon={Inbox} />
        <StatCard label="Filas que se quedaron" value={formatNumber(report.accepted)} icon={CircleCheck} tone="good" />
        <StatCard label="Filas rechazadas" value={formatNumber(report.rejected)} icon={CircleX} tone="critical" />
        <StatCard
          label="Porcentaje rechazado"
          value={formatPercent(report.rejectedRatio, 2)}
          hint={`Máximo permitido ${formatPercent(report.maxRejectedRatio, 0)}`}
          icon={Percent}
          tone={report.published ? 'neutral' : 'warning'}
        />
      </div>
    </div>
  )
}
