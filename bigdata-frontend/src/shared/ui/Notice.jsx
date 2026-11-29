import { CircleAlert, CircleCheck, Info, TriangleAlert } from 'lucide-react'

const TONES = {
  info: { box: 'border-brand-200 bg-brand-50 text-brand-700', icon: Info },
  error: { box: 'border-red-200 bg-critical-soft text-critical', icon: CircleAlert },
  good: { box: 'border-green-200 bg-good-soft text-good', icon: CircleCheck },
  warning: { box: 'border-amber-200 bg-warning-soft text-warning', icon: TriangleAlert },
}

export default function Notice({ tone = 'info', children }) {
  const { box, icon: Icon } = TONES[tone]
  return (
    <p className={`flex items-start gap-2.5 rounded-xl border px-4 py-3 text-sm font-medium ${box}`}>
      <Icon size={17} className="mt-0.5 shrink-0" />
      <span>{children}</span>
    </p>
  )
}
