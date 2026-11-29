import { Search } from 'lucide-react'

export default function SearchInput({ label, value, onChange, placeholder }) {
  return (
    <label className="block text-[13px] font-medium text-slate-600">
      {label}
      <span className="relative mt-1.5 block">
        <Search size={15} className="absolute left-3 top-1/2 -translate-y-1/2 text-faint" />
        <input
          value={value}
          onChange={(event) => onChange(event.target.value)}
          placeholder={placeholder}
          className="block w-full rounded-lg border border-line bg-white py-2 pl-9 pr-3 text-sm text-ink shadow-xs outline-none transition placeholder:text-faint focus:border-brand-500 focus:ring-4 focus:ring-brand-100"
        />
      </span>
    </label>
  )
}
