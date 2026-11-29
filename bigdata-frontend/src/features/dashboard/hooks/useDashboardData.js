import {useAsync} from '../../../shared/hooks/useAsync'
import {dashboardApi} from '../api/dashboardApi'

export function useDashboardData() {
    return useAsync(async () => {
        const [performance, courses, tables, loads] = await Promise.all([
            dashboardApi.performance(),
            dashboardApi.courses(),
            dashboardApi.tables(),
            dashboardApi.loads(),
        ])
        return {performance, courses, tables, loads}
    })
}
