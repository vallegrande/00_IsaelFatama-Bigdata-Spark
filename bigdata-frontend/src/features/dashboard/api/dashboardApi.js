import {request} from '../../../shared/api/http'

export const dashboardApi = {
    performance: () => request('/api/dashboard/performance'),
    courses: () => request('/api/dashboard/courses'),
    tables: () => request('/api/dashboard/tables'),
    loads: () => request('/api/dashboard/loads'),
}
