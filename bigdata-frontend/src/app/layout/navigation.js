import { ChartColumn, ListChecks, Play, ShieldCheck } from 'lucide-react'

export const NAVIGATION = [
  {
    group: 'Análisis',
    items: [
      { to: '/dashboard', label: 'Dashboard', description: 'Indicadores académicos leídos desde Oracle', icon: ChartColumn },
      { to: '/calidad', label: 'Calidad de datos', description: 'Qué filas se quedaron, cuáles no y por qué', icon: ShieldCheck },
    ],
  },
  {
    group: 'Operación',
    items: [
      { to: '/jobs', label: 'Jobs', description: 'Lanzar un job de Spark', icon: Play },
      { to: '/ejecuciones', label: 'Ejecuciones', description: 'Historial y resultado de cada job', icon: ListChecks },
    ],
  },
]

export const PAGES = NAVIGATION.flatMap((section) => section.items)

export const SWAGGER_URL = 'http://localhost:8080/swagger-ui.html'
