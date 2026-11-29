import { ChevronRight, Database, FileSpreadsheet, LayoutDashboard, Sparkles, Upload } from 'lucide-react'
import Card from '../../../shared/ui/Card'

const STEPS = [
  { label: 'Archivos CSV', detail: 'carpeta data/', icon: FileSpreadsheet },
  { label: 'Rendimiento académico', detail: 'valida y calcula', icon: Sparkles },
  { label: 'Carga a Oracle', detail: 'MERGE: inserta o actualiza', icon: Upload },
  { label: 'Oracle', detail: '7 tablas', icon: Database },
  { label: 'Dashboard', detail: 'solo consultas SELECT', icon: LayoutDashboard },
]

export default function PipelineFlow() {
  return (
    <Card title="Flujo completo" subtitle="Cada paso es un proceso de Spark independiente">
      <ol className="flex flex-wrap items-stretch gap-2">
        {STEPS.map(({ label, detail, icon: Icon }, index) => (
          <li key={label} className="flex items-center gap-2">
            <span className="flex items-center gap-3 rounded-xl border border-line bg-slate-50/70 px-3.5 py-2.5">
              <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-white text-brand-600 shadow-xs">
                <Icon size={16} strokeWidth={1.9} />
              </span>
              <span className="leading-tight">
                <span className="block text-[13px] font-medium">{label}</span>
                <span className="block text-xs text-muted">{detail}</span>
              </span>
            </span>
            {index < STEPS.length - 1 && <ChevronRight size={16} className="text-faint" />}
          </li>
        ))}
      </ol>
    </Card>
  )
}
