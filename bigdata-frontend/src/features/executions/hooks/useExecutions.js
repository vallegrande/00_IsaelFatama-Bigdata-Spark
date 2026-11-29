import { usePolling } from '../../../shared/hooks/usePolling'
import { executionsApi } from '../api/executionsApi'

const REFRESH_MS = 3000

export function useExecutions() {
  const { data, error, loading } = usePolling(executionsApi.list, REFRESH_MS)
  return { executions: data ?? [], error, loading }
}
