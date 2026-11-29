import { postJson, request } from '../../../shared/api/http'

export const jobsApi = {
  list: () => request('/api/jobs'),
  datasets: () => request('/api/datasets'),
  launch: (body) => postJson('/api/executions', body),
}
