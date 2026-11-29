import { ChevronLeft, ChevronRight } from 'lucide-react'
import { formatNumber } from '../lib/format'

export default function Pagination({ page, totalPages, total, onChange }) {
  const button = 'flex h-8 w-8 items-center justify-center rounded-lg border border-line bg-white text-slate-600 shadow-xs hover:bg-slate-50 disabled:opacity-40'
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line px-5 py-3 text-[13px] text-muted">
      <span>
        <span className="font-medium text-ink">{formatNumber(total)}</span> filas
      </span>
      <span className="flex items-center gap-2">
        Página {page + 1} de {totalPages}
        <button className={button} onClick={() => onChange(page - 1)} disabled={page === 0} aria-label="Página anterior">
          <ChevronLeft size={16} />
        </button>
        <button className={button} onClick={() => onChange(page + 1)} disabled={page + 1 >= totalPages} aria-label="Página siguiente">
          <ChevronRight size={16} />
        </button>
      </span>
    </div>
  )
}
