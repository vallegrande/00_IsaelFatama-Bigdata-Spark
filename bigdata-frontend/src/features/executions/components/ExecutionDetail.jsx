import { Link } from 'react-router'
import { ShieldCheck } from 'lucide-react'
import Badge from '../../../shared/ui/Badge'
import Card from '../../../shared/ui/Card'
import Notice from '../../../shared/ui/Notice'
import { formatDuration, formatNumber } from '../../../shared/lib/format'
import { useExecutionDetail } from '../hooks/useExecutionDetail'

const WITH_QUALITY = ['RENDIMIENTO_ACADEMICO', 'ALERTA_ASISTENCIA']

const STAGE_TONES = { COMPLETED: 'good', RUNNING: 'brand', BLOCKED: 'warning', FAILED: 'critical', SKIPPED: 'neutral' }

function lastEventPerStage(events = []) {
  const stages = new Map()
  events.forEach((event) => stages.set(event.stage, event))
  return [...stages.values()]
}

export default function ExecutionDetail({ id }) {
  const { detail, error } = useExecutionDetail(id)

  if (error) return <Notice tone="error">{error}</Notice>
  if (!detail) return null

  const { execution, result, log } = detail
  const stages = lastEventPerStage(detail.stages)

  return (
    <div className="grid gap-6 lg:grid-cols-2">
      <Card
        title="Resultado"
        subtitle={`Ejecución ${id.slice(0, 8)} · ${execution.jobLabel}`}
        action={
          WITH_QUALITY.includes(execution.jobType) && (
            <Link
              to={`/calidad?ejecucion=${id}`}
              className="inline-flex shrink-0 items-center gap-1.5 rounded-lg border border-line bg-white px-3 py-1.5 text-[13px] font-medium text-brand-700 shadow-xs hover:bg-brand-50"
            >
              <ShieldCheck size={15} /> Ver calidad
            </Link>
          )
        }
      >
        {!result && <p className="text-sm text-muted">El job todavía no escribió su resultado.</p>}

        {result?.rowsByTable && (
          <ul className="divide-y divide-line text-sm">
            {Object.entries(result.rowsByTable).map(([table, rows]) => {
              const load = result.loads?.find((item) => item.table === table)
              return (
                <li key={table} className="flex items-center justify-between gap-3 py-2">
                  <span className="font-mono text-[13px]">{table}</span>
                  {load ? (
                    <span className="flex items-center gap-2">
                      <Badge tone={load.inserted > 0 ? 'good' : 'neutral'}>{formatNumber(load.inserted)} insertadas</Badge>
                      <Badge tone={load.updated > 0 ? 'brand' : 'neutral'}>{formatNumber(load.updated)} actualizadas</Badge>
                    </span>
                  ) : (
                    <span className="tabular-nums text-muted">
                      <span className="font-medium text-ink">{formatNumber(rows)}</span> filas
                    </span>
                  )}
                </li>
              )
            })}
          </ul>
        )}

        {result && !result.rowsByTable && (
          <dl className="grid grid-cols-2 gap-3">
            {[
              ['Filas recibidas', result.received],
              ['Filas válidas', result.accepted],
              ['Filas rechazadas', result.rejected],
              ['Filas de resultado', result.goldRows],
            ].map(([label, value]) => (
              <div key={label} className="rounded-xl bg-slate-50 px-4 py-3">
                <dt className="text-xs text-muted">{label}</dt>
                <dd className="mt-1 text-xl font-semibold tabular-nums tracking-tight">{formatNumber(value)}</dd>
              </div>
            ))}
          </dl>
        )}

        {stages.length > 0 && (
          <>
            <p className="mb-1 mt-6 text-[11px] font-semibold uppercase tracking-wider text-faint">Etapas del pipeline</p>
            <ul className="divide-y divide-line text-sm">
              {stages.map((stage) => (
                <li key={stage.stage} className="flex items-center justify-between gap-3 py-2">
                  <span className="font-medium">{stage.stage}</span>
                  <span className="flex items-center gap-3">
                    <span className="text-xs tabular-nums text-muted">{formatDuration(stage.durationMs)}</span>
                    <Badge tone={STAGE_TONES[stage.status] ?? 'neutral'} dot>
                      {stage.status}
                    </Badge>
                  </span>
                </li>
              ))}
            </ul>
          </>
        )}
      </Card>

      <Card title="Salida del proceso" subtitle="Últimas líneas de worker.log">
        <pre className="max-h-[28rem] overflow-auto whitespace-pre-wrap break-words rounded-xl bg-slate-950 p-4 font-mono text-xs leading-relaxed text-slate-300">
          {log || 'Sin salida todavía.'}
        </pre>
      </Card>
    </div>
  )
}
