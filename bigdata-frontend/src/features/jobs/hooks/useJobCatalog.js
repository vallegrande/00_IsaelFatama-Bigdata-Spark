import { useAsync } from '../../../shared/hooks/useAsync'
import { executionsApi } from '../../executions/api/executionsApi'
import { jobsApi } from '../api/jobsApi'

export function useJobCatalog() {
  return useAsync(async () => {
    const [jobs, datasets, executions] = await Promise.all([jobsApi.list(), jobsApi.datasets(), executionsApi.list()])
    const loadable = executions.filter((item) => item.jobType === 'RENDIMIENTO_ACADEMICO' && item.status === 'SUCCEEDED')
    return { jobs, datasets, loadable }
  })
}
