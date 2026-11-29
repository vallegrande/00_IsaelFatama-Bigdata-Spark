import { useEffect } from 'react'
import { useSearchParams } from 'react-router'
import AsyncView from '../../../shared/ui/AsyncView'
import Card from '../../../shared/ui/Card'
import Notice from '../../../shared/ui/Notice'
import Select from '../../../shared/ui/Select'
import { formatDate } from '../../../shared/lib/format'
import ChecksList from '../components/ChecksList'
import DimensionChart from '../components/DimensionChart'
import QualitySummary from '../components/QualitySummary'
import RejectedRowsTable from '../components/RejectedRowsTable'
import RulesTable from '../components/RulesTable'
import TableQualityChart from '../components/TableQualityChart'
import { useQualityExecutions } from '../hooks/useQualityExecutions'
import { useQualityReport } from '../hooks/useQualityReport'
import { useRejectedFilters } from '../hooks/useRejectedFilters'

export default function QualityPage() {
  const [params, setParams] = useSearchParams()
  const executions = useQualityExecutions()
  const executionId = params.get('ejecucion') ?? ''
  const quality = useQualityReport(executionId)

  useEffect(() => {
    if (!executionId && executions.data?.length) {
      setParams({ ejecucion: executions.data[0].id }, { replace: true })
    }
  }, [executionId, executions.data, setParams])

  return (
    <div className="space-y-6">
      <AsyncView loading={executions.loading} error={executions.error}>
        {executions.data?.length === 0 ? (
          <Notice>Todavía no hay ejecuciones con reporte de calidad. Lance «Rendimiento académico» con el dataset «con-errores».</Notice>
        ) : (
          <Card>
            <div className="max-w-xl">
              <Select
                label="Ejecución a revisar"
                value={executionId}
                onChange={(id) => setParams({ ejecucion: id })}
                options={(executions.data ?? []).map((item) => ({
                  value: item.id,
                  label: `${item.jobLabel} · dataset ${item.dataset} · ${formatDate(item.startedAt)}`,
                }))}
              />
            </div>
          </Card>
        )}
      </AsyncView>

      {executionId && (
        <AsyncView loading={quality.loading} error={quality.error} loadingText="Leyendo el reporte de calidad…">
          {quality.data && <QualityReport report={quality.data.report} rejected={quality.data.rejected} />}
        </AsyncView>
      )}
    </div>
  )
}

function QualityReport({ report, rejected }) {
  const { filters, rows, update, clear } = useRejectedFilters(rejected)
  const selected = filters.table && filters.rule ? `${filters.table}|${filters.rule}` : null

  function selectRule(table, rule) {
    update('table', table)
    update('rule', rule)
  }

  return (
    <div className="space-y-6">
      <QualitySummary report={report} />
      <div className="grid gap-6 lg:grid-cols-2">
        <TableQualityChart tables={report.tables} />
        <DimensionChart dimensions={report.dimensions} />
      </div>
      <div className="grid gap-6 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <RulesTable reasons={report.reasons} selected={selected} onSelect={selectRule} />
        </div>
        <ChecksList checks={report.checks} />
      </div>
      <RejectedRowsTable rejected={rejected} filters={filters} rows={rows} onFilter={update} onClear={clear} />
    </div>
  )
}
