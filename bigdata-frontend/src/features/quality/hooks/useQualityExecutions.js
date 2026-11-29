import { useAsync } from '../../../shared/hooks/useAsync'
import { executionsApi } from '../../executions/api/executionsApi'

const WITH_QUALITY = ['RENDIMIENTO_ACADEMICO', 'ALERTA_ASISTENCIA']
const FINISHED = ['SUCCEEDED', 'REJECTED']

export function useQualityExecutions() {
  return useAsync(async () => {
    const executions = await executionsApi.list()
    return executions.filter((item) => WITH_QUALITY.includes(item.jobType) && FINISHED.includes(item.status))
  })
}
