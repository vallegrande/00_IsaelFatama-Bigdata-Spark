package pe.edu.vallegrande.bigdata.api.model;

import pe.edu.vallegrande.bigdata.contracts.JobType;

public enum JobInput {

    DATASET,
    EXECUTION,
    NONE;

    public static JobInput of(JobType type) {
        return switch (type) {
            case RENDIMIENTO_ACADEMICO, ALERTA_ASISTENCIA -> DATASET;
            case CARGA_ORACLE -> EXECUTION;
            case LECTURA_ORACLE -> NONE;
        };
    }
}
