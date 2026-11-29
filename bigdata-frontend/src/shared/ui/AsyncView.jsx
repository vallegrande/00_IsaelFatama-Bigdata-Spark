import { LoaderCircle } from 'lucide-react'
import Notice from './Notice'

export default function AsyncView({ loading, error, children, loadingText = 'Cargando…' }) {
  if (error) return <Notice tone="error">{error}</Notice>
  if (loading) {
    return (
      <p className="flex items-center justify-center gap-2 py-16 text-sm text-muted">
        <LoaderCircle size={18} className="animate-spin" /> {loadingText}
      </p>
    )
  }
  return children
}
