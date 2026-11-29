package pe.edu.vallegrande.bigdata.api.constant;

import java.util.List;

public final class SqlQueries {

    public static final List<String> TABLES = List.of("SEMESTRES", "CURSOS", "ESTUDIANTES", "NOTAS", "ASISTENCIA",
            "RENDIMIENTO", "CURSOS_RESUMEN");

    public static final String TABLE_STATUS = "SELECT COUNT(*) AS FILAS, MAX(NVL(FECHA_ACTUALIZACION, FECHA_CREACION)" +
            ") AS ULTIMA_CARGA FROM %s";

    public static final String PERFORMANCE = """
            SELECT ESTUDIANTE_ID, NOMBRES, APELLIDOS, SECCION, CURSO_ID, CURSO, PERIODO, PROMEDIO, NOTA_FINAL, ASISTENCIA_PCT, CONDICION
            FROM RENDIMIENTO
            ORDER BY APELLIDOS, NOMBRES, CURSO_ID
            """;

    public static final String COURSES = """
            SELECT CURSO_ID, CURSO, DOCENTE, PERIODO, MATRICULADOS, APROBADOS, DESAPROBADOS, PROMEDIO, ASISTENCIA_PROMEDIO, TASA_APROBACION
            FROM CURSOS_RESUMEN
            ORDER BY CURSO
            """;

    public static final String LOADS = """
            SELECT EJECUCION_ID, TABLA, FILAS_INSERTADAS, FILAS_ACTUALIZADAS, FECHA_CARGA
            FROM CARGAS
            ORDER BY FECHA_CARGA DESC
            """;

    private SqlQueries() {

    }
}
