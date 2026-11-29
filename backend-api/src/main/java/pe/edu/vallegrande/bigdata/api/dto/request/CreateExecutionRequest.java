package pe.edu.vallegrande.bigdata.api.dto.request;

import jakarta.validation.constraints.NotBlank;

public record CreateExecutionRequest(@NotBlank String jobType, String dataset, String sourceExecutionId) {
}
