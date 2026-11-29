package pe.edu.vallegrande.bigdata.api.model;

import lombok.Builder;
import pe.edu.vallegrande.bigdata.contracts.JobType;
import pe.edu.vallegrande.bigdata.contracts.WorkerProtocol;
import java.time.Instant;


@Builder(toBuilder = true)
public record Execution(String id, JobType jobType, ExecutionStatus status, String dataset, String sourceExecutionId,
                        Instant startedAt, Instant finishedAt, Integer exitCode) {

    public Execution finished(int code, Instant when){
        ExecutionStatus result = switch (code){
            case WorkerProtocol.EXIT_SUCCEEDED -> ExecutionStatus.SUCCEEDED;
            case WorkerProtocol.EXIT_QUALITY_FAILED -> ExecutionStatus.REJECTED;
            default -> ExecutionStatus.FAILED;
        };

        return toBuilder().status(result).finishedAt(when).exitCode(code).build();
    }
}
