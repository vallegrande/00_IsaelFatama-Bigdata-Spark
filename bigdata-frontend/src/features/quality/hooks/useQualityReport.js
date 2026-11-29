import { useAsync } from '../../../shared/hooks/useAsync'
import { qualityApi } from '../api/qualityApi'

export function useQualityReport(executionId) {
  return useAsync(async () => {
    if (!executionId) return null
    const [report, rejected] = await Promise.all([qualityApi.report(executionId), qualityApi.rejected(executionId)])
    return { report, rejected }
  }, [executionId])
}
