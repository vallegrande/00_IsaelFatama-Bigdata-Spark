import { request } from '../../../shared/api/http'

export const executionsApi = {
  list: () => request('/api/executions'),
  get: (id) => request(`/api/executions/${id}`),
  log: (id) => request(`/api/executions/${id}/log`),
}
