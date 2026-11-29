import { request } from '../../../shared/api/http'

export const qualityApi = {
  report: (id) => request(`/api/executions/${id}/quality`),
  rejected: (id) => request(`/api/executions/${id}/rejected`),
}
