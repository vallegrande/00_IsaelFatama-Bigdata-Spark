import { useEffect, useState } from 'react'
import { Play } from 'lucide-react'
import Button from '../../../shared/ui/Button'
import Card from '../../../shared/ui/Card'
import Notice from '../../../shared/ui/Notice'
import Select from '../../../shared/ui/Select'
import { formatDate } from '../../../shared/lib/format'
import JobPicker from './JobPicker'

export default function JobForm({ jobs, datasets, loadable, onSubmit, sending, error }) {
  const [jobType, setJobType] = useState(jobs[0]?.type ?? '')
  const [dataset, setDataset] = useState(datasets[0] ?? '')
  const [sourceExecutionId, setSourceExecutionId] = useState(loadable[0]?.id ?? '')
  const job = jobs.find((item) => item.type === jobType)

  useEffect(() => setSourceExecutionId(loadable[0]?.id ?? ''), [loadable])

  function handleSubmit(event) {
    event.preventDefault()
    onSubmit(job, { dataset, sourceExecutionId })
  }

  return (
    <Card title="Nuevo job" subtitle="Elija el job y su entrada. El backend lo lanza como un proceso aparte.">
      <form onSubmit={handleSubmit} className="space-y-5">
        <div>
          <p className="mb-2 text-[13px] font-medium text-slate-600">1. Job</p>
          <JobPicker jobs={jobs} value={jobType} onChange={setJobType} />
        </div>

        <div className="max-w-md">
          <p className="mb-2 text-[13px] font-medium text-slate-600">2. Entrada</p>
          {job?.input === 'DATASET' && (
            <Select
              label="Dataset (carpeta de data/)"
              value={dataset}
              onChange={setDataset}
              options={datasets.map((name) => ({ value: name, label: name }))}
            />
          )}
          {job?.input === 'EXECUTION' && (
            <Select
              label="Ejecución de Rendimiento académico a cargar"
              value={sourceExecutionId}
              onChange={setSourceExecutionId}
              placeholder={loadable.length === 0 ? 'Primero ejecute Rendimiento académico' : undefined}
              options={loadable.map((item) => ({ value: item.id, label: `${item.dataset} · ${formatDate(item.startedAt)}` }))}
            />
          )}
          {job?.input === 'NONE' && (
            <p className="rounded-lg border border-dashed border-line bg-slate-50 px-3 py-2.5 text-sm text-muted">
              Este job no necesita entrada: lee directamente de Oracle.
            </p>
          )}
        </div>

        {error && <Notice tone="error">{error}</Notice>}

        <div className="flex justify-end border-t border-line pt-4">
          <Button type="submit" icon={Play} disabled={sending || !job}>
            {sending ? 'Lanzando…' : 'Lanzar job'}
          </Button>
        </div>
      </form>
    </Card>
  )
}
