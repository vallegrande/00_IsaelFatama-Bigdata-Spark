import { usePolling } from '../../../shared/hooks/usePolling'
import { executionsApi } from '../api/executionsApi'

const REFRESH_MS = 3000

export function useExecutionDetail(id) {
  const { data, error } = usePolling(
    async () => {
      const [detail, log] = await Promise.all([executionsApi.get(id), executionsApi.log(id)])
      return { ...detail, log }
    },
    REFRESH_MS,
    [id],
  )
  return { detail: data, error }
}
