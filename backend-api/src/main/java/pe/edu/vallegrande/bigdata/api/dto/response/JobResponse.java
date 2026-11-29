package pe.edu.vallegrande.bigdata.api.dto.response;

import pe.edu.vallegrande.bigdata.api.model.JobInput;
import pe.edu.vallegrande.bigdata.contracts.JobType;

public record JobResponse(JobType type, String label, JobInput input) {

    public static JobResponse of(JobType type) {
        return new JobResponse(type, type.label(), JobInput.of(type));
    }
}
