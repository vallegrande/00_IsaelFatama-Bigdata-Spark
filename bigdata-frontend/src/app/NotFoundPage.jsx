import { Link } from 'react-router'

export default function NotFoundPage() {
  return (
    <div className="py-20 text-center">
      <h1 className="text-2xl font-extrabold">Página no encontrada</h1>
      <Link to="/dashboard" className="mt-4 inline-block text-sm font-bold text-brand-600 hover:underline">
        Volver al dashboard
      </Link>
    </div>
  )
}
