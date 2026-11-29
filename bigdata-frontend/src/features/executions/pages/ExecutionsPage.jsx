import {useState} from 'react'
import Card from '../../../shared/ui/Card'
import Modal from '../../../shared/ui/Modal'
import Notice from '../../../shared/ui/Notice'
import ExecutionDetail from '../components/ExecutionDetail'
import ExecutionStats from '../components/ExecutionStats'
import ExecutionTable from '../components/ExecutionTable'
import {useExecutions} from '../hooks/useExecutions'

export default function ExecutionsPage() {
    const {executions, error} = useExecutions()
    const [selectedId, setSelectedId] = useState(null)
    const selected = executions.find((item) => item.id === selectedId)

    return (
        <div className="space-y-6">
            {error && <Notice tone="error">{error}</Notice>}
            <ExecutionStats executions={executions}/>
            <Card title="Historial"
                  subtitle="Se actualiza cada 3 segundos. Haga clic en una fila para ver su resultado." flush>
                <ExecutionTable executions={executions} selectedId={selectedId} onSelect={setSelectedId}/>
            </Card>
            {selected && (
                <Modal title={selected.jobLabel} subtitle={`Ejecución ${selected.id}`}
                       onClose={() => setSelectedId(null)}>
                    <ExecutionDetail key={selected.id} id={selected.id}/>
                </Modal>
            )}
        </div>
    )
}
