package pe.edu.vallegrande.bigdata.api.dto.response;

import pe.edu.vallegrande.bigdata.api.model.Execution;
import pe.edu.vallegrande.bigdata.api.model.ExecutionStatus;
import pe.edu.vallegrande.bigdata.contracts.JobType;

import java.time.Duration;
import java.time.Instant;

public record ExecutionResponse(String id, JobType jobType, String jobLabel, ExecutionStatus status, String dataset,
                                String sourceExecutionId, Instant startedAt, Instant finishedAt, Long durationMs,
                                Integer exitCode) {

    public static ExecutionResponse of(Execution execution) {
        Long duration = execution.finishedAt() == null ? null : Duration.between(execution.startedAt(), execution.finishedAt()).toMillis();
        return new ExecutionResponse(execution.id(), execution.jobType(), execution.jobType().label(),
                execution.status(), execution.dataset(), execution.sourceExecutionId(), execution.startedAt(),
                execution.finishedAt(), duration, execution.exitCode());
    }
}
