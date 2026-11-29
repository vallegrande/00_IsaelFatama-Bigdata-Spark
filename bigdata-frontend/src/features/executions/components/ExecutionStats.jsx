import { CircleCheck, CircleX, ListChecks, LoaderCircle } from 'lucide-react'
import StatCard from '../../../shared/ui/StatCard'

export default function ExecutionStats({ executions }) {
  const count = (status) => executions.filter((item) => item.status === status).length
  const blocked = count('FAILED') + count('REJECTED')

  return (
    <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
      <StatCard label="Total de ejecuciones" value={executions.length} icon={ListChecks} />
      <StatCard label="Completadas" value={count('SUCCEEDED')} icon={CircleCheck} tone="good" />
      <StatCard label="En ejecución" value={count('RUNNING')} icon={LoaderCircle} />
      <StatCard label="Fallidas o bloqueadas" value={blocked} icon={CircleX} tone={blocked > 0 ? 'critical' : 'neutral'} />
    </div>
  )
}
