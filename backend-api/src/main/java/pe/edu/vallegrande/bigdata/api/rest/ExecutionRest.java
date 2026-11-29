package pe.edu.vallegrande.bigdata.api.rest;

import com.fasterxml.jackson.databind.JsonNode;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import pe.edu.vallegrande.bigdata.api.constant.ApiPaths;
import pe.edu.vallegrande.bigdata.api.dto.request.CreateExecutionRequest;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionDetailResponse;
import pe.edu.vallegrande.bigdata.api.dto.response.ExecutionResponse;
import pe.edu.vallegrande.bigdata.api.model.ExecutionStatus;
import pe.edu.vallegrande.bigdata.api.service.ExecutionService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

@Tag(name = "Ejecuciones", description = "Ejecuta los jobs y sus estados")
@RestController
@RequestMapping(ApiPaths.EXECUTIONS)
@RequiredArgsConstructor
public class ExecutionRest {

    private final ExecutionService executionService;

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Operation(summary = "Lanza un job de spark")
    public Mono<ExecutionResponse> create(@Valid @RequestBody CreateExecutionRequest request) {
        return executionService.create(request);
    }

    @GetMapping
    @Operation(summary = "Historial de ejecuciones")
    public Flux<ExecutionResponse> findAll() {
        return executionService.findAll();
    }

    @GetMapping(ApiPaths.BY_ID)
    @Operation(summary = "Estado, resultado, etapas de una ejecucion")
    public Mono<ExecutionDetailResponse> findById(@PathVariable String id) {
        return executionService.findById(id);
    }

    @GetMapping(ApiPaths.QUALITY)
    @Operation(summary = "Reporte de calidad")
    public Mono<JsonNode> findQuality(@PathVariable String id) {
        return executionService.findQuality(id);
    }


    @GetMapping(ApiPaths.REJECTED)
    @Operation(summary = "Filas rechazadas")
    public Mono<List<Map<String, Object>>> findRejected(@PathVariable String id) {
        return executionService.findRejected(id);
    }

    @GetMapping(value = ApiPaths.LOG, produces = MediaType.TEXT_PLAIN_VALUE)
    @Operation(summary = "Lineas del proceso de ejecucion")
    public Mono<String> findLog(@PathVariable String id) {
        return executionService.findLog(id);
    }
}
