import { CircleCheck, CircleX } from 'lucide-react'
import Card from '../../../shared/ui/Card'

export default function ChecksList({ checks = [] }) {
  return (
    <Card title="Controles de la puerta de calidad" subtitle="Deben cumplirse todos para publicar el lote">
      <ul className="divide-y divide-line text-sm">
        {checks.map((check) => (
          <li key={check.name} className="flex items-start gap-2.5 py-2">
            {check.passed ? (
              <CircleCheck size={17} className="mt-0.5 shrink-0 text-good" />
            ) : (
              <CircleX size={17} className="mt-0.5 shrink-0 text-critical" />
            )}
            <span>
              <span className="block font-semibold">{check.name}</span>
              <span className="block text-xs text-muted">{check.detail}</span>
            </span>
          </li>
        ))}
      </ul>
    </Card>
  )
}
