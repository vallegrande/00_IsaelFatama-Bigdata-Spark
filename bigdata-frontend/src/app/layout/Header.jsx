import { ChevronRight, PanelLeft } from 'lucide-react'
import { useBackendStatus } from '../../shared/hooks/useBackendStatus'

export default function Header({ section, onToggleSidebar }) {
  const online = useBackendStatus()

  return (
    <header className="sticky top-0 z-10 flex h-16 shrink-0 items-center gap-3 border-b border-line bg-white/80 px-5 backdrop-blur sm:px-8">
      <button
        onClick={onToggleSidebar}
        aria-label="Mostrar u ocultar el menú"
        className="-ml-2 rounded-lg p-2 text-muted transition-colors hover:bg-slate-100 hover:text-ink"
      >
        <PanelLeft size={18} strokeWidth={1.9} />
      </button>
      <span className="h-5 w-px bg-line" />
      <nav className="flex min-w-0 flex-1 items-center gap-1.5 text-sm">
        <span className="text-muted">Plataforma</span>
        <ChevronRight size={14} className="text-faint" />
        <span className="truncate font-medium">{section ?? 'Inicio'}</span>
      </nav>
      <span
        className={`flex items-center gap-2 rounded-full border px-3 py-1 text-xs font-medium ${
          online ? 'border-green-200 bg-good-soft text-good' : 'border-red-200 bg-critical-soft text-critical'
        }`}
      >
        <span className="relative flex h-2 w-2">
          {online && <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-green-500 opacity-60" />}
          <span className={`relative inline-flex h-2 w-2 rounded-full ${online ? 'bg-green-500' : 'bg-red-500'}`} />
        </span>
        {online ? 'Backend en línea' : 'Backend sin conexión'}
      </span>
    </header>
  )
}
