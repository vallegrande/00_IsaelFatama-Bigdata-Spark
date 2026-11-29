package pe.edu.vallegrande.bigdata.api.rest;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import pe.edu.vallegrande.bigdata.api.constant.ApiPaths;
import pe.edu.vallegrande.bigdata.api.dto.response.JobResponse;
import pe.edu.vallegrande.bigdata.api.service.JobService;
import reactor.core.publisher.Mono;

import java.util.List;

@Tag(name = "Jobs", description = "Catalogo de jobs")
@RestController
@RequiredArgsConstructor
public class JobRest {

    private final JobService jobService;

    @Operation(summary = "Jobs disponibles y datos de entrada")
    @GetMapping(ApiPaths.JOBS)
    public Mono<List<JobResponse>> findAll() {
        return Mono.fromSupplier(jobService::findAll);
    }

    @Operation(summary = "Lista de datasets")
    @GetMapping(ApiPaths.DATASETS)
    public Mono<List<String>> findDatasets() {
        return Mono.fromSupplier(jobService::findDatasets);
    }
}
