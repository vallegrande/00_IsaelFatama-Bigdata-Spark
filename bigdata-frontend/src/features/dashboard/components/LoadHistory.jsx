import {useMemo, useState} from 'react'
import Badge from '../../../shared/ui/Badge'
import Card from '../../../shared/ui/Card'
import DataTable from '../../../shared/ui/DataTable'
import Select from '../../../shared/ui/Select'
import {formatDate, formatNumber, groupBy} from '../../../shared/lib/format'

const COLUMNS = [
    {key: 'tabla', label: 'Tabla', render: (row) => <span className="font-mono text-[13px]">{row.tabla}</span>},
    {
        key: 'filas_insertadas',
        label: 'Insertadas (nuevas)',
        align: 'right',
        render: (row) =>
            row.filas_insertadas > 0 ? <Badge tone="good">+{formatNumber(row.filas_insertadas)}</Badge> :
                <span className="text-faint">0</span>,
    },
    {
        key: 'filas_actualizadas',
        label: 'Actualizadas (ya existían)',
        align: 'right',
        render: (row) =>
            row.filas_actualizadas > 0 ? <Badge tone="brand">{formatNumber(row.filas_actualizadas)}</Badge> :
                <span className="text-faint">0</span>,
    },
    {
        key: 'total',
        label: 'Total',
        align: 'right',
        render: (row) => formatNumber(row.filas_insertadas + row.filas_actualizadas)
    },
]

export default function LoadHistory({loads}) {
    const executions = useMemo(
        () =>
            [...groupBy(loads, 'ejecucion_id')].map(([id, rows]) => ({
                id,
                rows: [...rows].reverse(),
                date: rows[0].fecha_carga,
                inserted: rows.reduce((sum, row) => sum + row.filas_insertadas, 0),
                updated: rows.reduce((sum, row) => sum + row.filas_actualizadas, 0),
            })),
        [loads],
    )
    const [selectedId, setSelectedId] = useState(executions[0]?.id ?? '')
    const selected = executions.find((execution) => execution.id === selectedId) ?? executions[0]

    if (!selected) {
        return (
            <Card title="Historial de cargas" subtitle="Tabla CARGAS">
                <p className="text-sm text-muted">Todavía no se ha ejecutado ninguna carga a Oracle.</p>
            </Card>
        )
    }

    return (
        <Card
            flush
            title="Historial de cargas"
            subtitle="Tabla CARGAS: qué insertó y qué actualizó cada ejecución del job de carga"
            action={
                <div className="w-72 shrink-0">
                    <Select
                        label="Carga"
                        value={selected.id}
                        onChange={setSelectedId}
                        options={executions.map((execution) => ({
                            value: execution.id,
                            label: `${formatDate(execution.date)} · ${execution.id.slice(0, 8)}`,
                        }))}
                    />
                </div>
            }
        >
            <p className="px-5 pb-4 text-sm text-muted">
                En esta carga se insertaron <span
                className="font-semibold text-good">{formatNumber(selected.inserted)}</span> filas nuevas y se
                actualizaron <span className="font-semibold text-brand-700">{formatNumber(selected.updated)}</span> que
                ya existían.
            </p>
            <DataTable columns={COLUMNS} rows={selected.rows} rowKey={(row) => row.tabla}/>
        </Card>
    )
}
