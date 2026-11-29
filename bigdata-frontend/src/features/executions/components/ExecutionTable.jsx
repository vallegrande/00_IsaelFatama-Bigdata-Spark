import { ChevronRight, Sparkles } from 'lucide-react'
import { StatusBadge } from '../../../shared/ui/Badge'
import DataTable from '../../../shared/ui/DataTable'
import { JOB_META } from '../../../shared/lib/jobMeta'
import { formatDate, formatDuration, formatRelative } from '../../../shared/lib/format'

function inputOf(execution) {
  if (execution.dataset) return { kind: 'Dataset', value: execution.dataset }
  if (execution.sourceExecutionId) return { kind: 'Ejecución', value: execution.sourceExecutionId.slice(0, 8) }
  return { kind: 'Base de datos', value: 'Oracle' }
}

function JobCell({ execution }) {
  const meta = JOB_META[execution.jobType]
  const Icon = meta?.icon ?? Sparkles
  return (
    <span className="flex items-center gap-3">
      <span className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-lg ${meta?.tint ?? 'bg-slate-100 text-slate-500'}`}>
        <Icon size={17} strokeWidth={1.9} />
      </span>
      <span className="min-w-0">
        <span className="block truncate font-medium">{execution.jobLabel}</span>
        <span className="block font-mono text-xs text-faint">{execution.id.slice(0, 8)}</span>
      </span>
    </span>
  )
}

const COLUMNS = [
  { key: 'job', label: 'Job', render: (row) => <JobCell execution={row} /> },
  {
    key: 'input',
    label: 'Entrada',
    render: (row) => {
      const input = inputOf(row)
      return (
        <span>
          <span className="block text-xs text-faint">{input.kind}</span>
          <span className="block font-mono text-[13px]">{input.value}</span>
        </span>
      )
    },
  },
  { key: 'status', label: 'Estado', render: (row) => <StatusBadge status={row.status} /> },
  {
    key: 'startedAt',
    label: 'Inicio',
    render: (row) => (
      <span>
        <span className="block">{formatRelative(row.startedAt)}</span>
        <span className="block text-xs text-faint">{formatDate(row.startedAt)}</span>
      </span>
    ),
  },
  { key: 'durationMs', label: 'Duración', align: 'right', render: (row) => formatDuration(row.durationMs) },
  { key: 'open', label: '', align: 'right', render: () => <ChevronRight size={16} className="ml-auto text-faint" /> },
]

export default function ExecutionTable({ executions, selectedId, onSelect }) {
  return (
    <DataTable
      columns={COLUMNS}
      rows={executions}
      rowKey={(row) => row.id}
      selectedKey={selectedId}
      onRowClick={(row) => onSelect(row.id)}
      empty="Todavía no se ha lanzado ningún job."
    />
  )
}
