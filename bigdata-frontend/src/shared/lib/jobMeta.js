import { BellRing, DatabaseZap, FileDown, GraduationCap } from 'lucide-react'

export const JOB_META = {
  RENDIMIENTO_ACADEMICO: {
    icon: GraduationCap,
    tint: 'bg-brand-50 text-brand-600',
    help: 'Lee los 5 CSV del dataset, aplica las reglas de calidad y calcula el rendimiento.',
  },
  ALERTA_ASISTENCIA: {
    icon: BellRing,
    tint: 'bg-amber-50 text-amber-600',
    help: 'Lee los 5 CSV del dataset y calcula las alertas de inasistencia.',
  },
  CARGA_ORACLE: {
    icon: DatabaseZap,
    tint: 'bg-emerald-50 text-emerald-600',
    help: 'Inserta o actualiza en Oracle (MERGE) los archivos de una ejecución de Rendimiento académico.',
  },
  LECTURA_ORACLE: {
    icon: FileDown,
    tint: 'bg-sky-50 text-sky-600',
    help: 'Lee las tablas de Oracle con Spark y las deja como archivos Parquet y CSV.',
  },
}
