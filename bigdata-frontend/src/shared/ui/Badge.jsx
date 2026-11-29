const TONES = {
  neutral: { box: 'border-slate-200 bg-slate-50 text-slate-600', dot: 'bg-slate-400' },
  brand: { box: 'border-brand-200 bg-brand-50 text-brand-700', dot: 'bg-brand-500' },
  good: { box: 'border-green-200 bg-good-soft text-good', dot: 'bg-green-500' },
  warning: { box: 'border-amber-200 bg-warning-soft text-warning', dot: 'bg-amber-500' },
  critical: { box: 'border-red-200 bg-critical-soft text-critical', dot: 'bg-red-500' },
}

const STATUS = {
  RUNNING: { label: 'En ejecución', tone: 'brand' },
  SUCCEEDED: { label: 'Completado', tone: 'good' },
  REJECTED: { label: 'Bloqueado por calidad', tone: 'warning' },
  FAILED: { label: 'Falló', tone: 'critical' },
}

const CONDITION_TONES = { APROBADO: 'good', DESAPROBADO: 'critical', INHABILITADO: 'warning', PENDIENTE: 'neutral' }

export default function Badge({ tone = 'neutral', dot = false, pulse = false, children }) {
  const style = TONES[tone]
  return (
    <span className={`inline-flex items-center gap-1.5 whitespace-nowrap rounded-full border px-2 py-0.5 text-xs font-medium ${style.box}`}>
      {dot && <span className={`h-1.5 w-1.5 rounded-full ${style.dot} ${pulse ? 'animate-pulse' : ''}`} />}
      {children}
    </span>
  )
}

export function StatusBadge({ status }) {
  const { label, tone } = STATUS[status] ?? { label: status, tone: 'neutral' }
  return (
    <Badge tone={tone} dot pulse={status === 'RUNNING'}>
      {label}
    </Badge>
  )
}

export function ConditionBadge({ condition }) {
  const label = condition.charAt(0) + condition.slice(1).toLowerCase()
  return (
    <Badge tone={CONDITION_TONES[condition] ?? 'neutral'} dot>
      {label}
    </Badge>
  )
}
