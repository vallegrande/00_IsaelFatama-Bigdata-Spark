import { Check, Sparkles } from 'lucide-react'
import { JOB_META } from '../../../shared/lib/jobMeta'

export default function JobPicker({ jobs, value, onChange }) {
  return (
    <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
      {jobs.map((job) => {
        const meta = JOB_META[job.type]
        const Icon = meta?.icon ?? Sparkles
        const selected = job.type === value
        return (
          <button
            key={job.type}
            type="button"
            onClick={() => onChange(job.type)}
            aria-pressed={selected}
            className={`relative rounded-xl border p-4 text-left transition ${
              selected ? 'border-brand-500 bg-brand-50/40 ring-4 ring-brand-100' : 'border-line bg-white hover:border-slate-300 hover:bg-slate-50'
            }`}
          >
            {selected && (
              <span className="absolute right-3 top-3 flex h-5 w-5 items-center justify-center rounded-full bg-brand-600 text-white">
                <Check size={12} strokeWidth={3} />
              </span>
            )}
            <span className={`flex h-9 w-9 items-center justify-center rounded-lg ${meta?.tint ?? 'bg-slate-100 text-slate-500'}`}>
              <Icon size={18} strokeWidth={1.9} />
            </span>
            <span className="mt-3 block text-sm font-medium">{job.label}</span>
            <span className="mt-1 block text-[13px] leading-snug text-muted">{meta?.help}</span>
          </button>
        )
      })}
    </div>
  )
}
