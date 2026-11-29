import { ChevronDown } from 'lucide-react'

export default function Select({ label, value, onChange, options, placeholder }) {
  return (
    <label className="block text-[13px] font-medium text-slate-600">
      {label}
      <span className="relative mt-1.5 block">
        <select
          value={value}
          onChange={(event) => onChange(event.target.value)}
          className="block w-full appearance-none rounded-lg border border-line bg-white py-2 pl-3 pr-9 text-sm text-ink shadow-xs outline-none transition focus:border-brand-500 focus:ring-4 focus:ring-brand-100"
        >
          {placeholder && <option value="">{placeholder}</option>}
          {options.map((option) => (
            <option key={option.value} value={option.value}>
              {option.label}
            </option>
          ))}
        </select>
        <ChevronDown size={16} className="pointer-events-none absolute right-3 top-1/2 -translate-y-1/2 text-faint" />
      </span>
    </label>
  )
}
