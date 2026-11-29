import { Navigate, Route, Routes } from 'react-router'
import AppLayout from './layout/AppLayout'
import NotFoundPage from './NotFoundPage'
import DashboardPage from '../features/dashboard/pages/DashboardPage'
import JobsPage from '../features/jobs/pages/JobsPage'
import ExecutionsPage from '../features/executions/pages/ExecutionsPage'
import QualityPage from '../features/quality/pages/QualityPage'

export default function App() {
  return (
    <Routes>
      <Route element={<AppLayout />}>
        <Route index element={<Navigate to="/dashboard" replace />} />
        <Route path="/dashboard" element={<DashboardPage />} />
        <Route path="/jobs" element={<JobsPage />} />
        <Route path="/ejecuciones" element={<ExecutionsPage />} />
        <Route path="/calidad" element={<QualityPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  )
}
